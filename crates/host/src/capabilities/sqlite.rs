//! Short-lived, read-only SQLite connections and create-only snapshots.
use crate::capability::{
    is_path_disabled, req_str, Arguments, CallContext, Capability, CapabilityCatalog,
    CapabilityError, CapabilityMeta,
};
use crate::pool::runtime::{PoolRuntime, Writer};
use async_trait::async_trait;
use rusqlite::{
    backup::{Backup as SqliteBackup, StepResult},
    config::DbConfig,
    hooks::{AuthAction, AuthContext, Authorization},
    limits::Limit::*,
    params_from_iter,
    types::{Value as SqlValue, ValueRef},
    Connection, OpenFlags, PrepFlags,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    fs,
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const MAX_ROWS: usize = 1000;
const MAX_BYTES: usize = 256 * 1024;
const MAX_BACKUP: u64 = 256 * 1024 * 1024;
const SAFE_NUMBER: f64 = (1u64 << 53) as f64;
type Result<T> = std::result::Result<T, CapabilityError>;

fn error(e: impl std::fmt::Display) -> CapabilityError {
    CapabilityError::exec("SqliteError", e.to_string())
}

#[derive(Clone, Copy)]
enum Operation {
    Query,
    Backup,
}

struct Sqlite(CapabilityMeta, Operation);

#[async_trait]
impl Capability for Sqlite {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value> {
        let op = self.1;
        let worker = ctx.clone();
        // Cancellation detaches spawn_blocking. It may finish its private copy,
        // but only the still-awaited caller can publish it.
        let ready = tokio::task::spawn_blocking(move || {
            op.prepare(
                &worker.cwd,
                worker.sessions.store().and_then(|s| s.data_dir()),
                &worker.disabled_namespaces,
                &args,
                worker.sessions.pool(),
                &worker.session_id,
            )
        })
        .await
        .map_err(error)??;
        ready.publish(ctx.sessions.pool(), &ctx.session_id)
    }
}

enum Prepared {
    Rows(Value),
    Snapshot {
        temp: tempfile::NamedTempFile,
        dest: PathBuf,
        bytes: u64,
        writer: Writer,
    },
}

impl Prepared {
    fn publish(self, pool: &PoolRuntime, sid: &str) -> Result<Value> {
        match self {
            Self::Rows(rows) => Ok(rows),
            Self::Snapshot {
                temp,
                dest,
                bytes,
                writer: _writer,
            } => {
                // Recheck lease admission after the copy; keep the original writer
                // through the atomic no-clobber operation.
                let (target, _guard) = pool.file_target(sid, &dest)?;
                if target != dest {
                    return Err(error("Destination changed"));
                }
                temp.persist_noclobber(&dest).map_err(error)?;
                Ok(json!({"path": dest, "bytes": bytes}))
            }
        }
    }
}

fn require(disabled: &[String], permission: &str) -> Result<()> {
    if is_path_disabled(&["files".into(), permission.into()], disabled) {
        return Err(CapabilityError::Disabled(format!("files.{permission}")));
    }
    Ok(())
}

impl Operation {
    fn prepare(
        self,
        cwd: &Path,
        data: Option<&Path>,
        disabled: &[String],
        args: &Value,
        pool: &PoolRuntime,
        sid: &str,
    ) -> Result<Prepared> {
        require(disabled, "read")?;
        let (field, seconds) = match self {
            Self::Query => ("path", 2),
            Self::Backup => {
                require(disabled, "write")?;
                ("source", 5)
            }
        };
        let deadline = Instant::now() + Duration::from_secs(seconds);
        let data = data.map(fs::canonicalize).transpose().map_err(error)?;
        let path = |field| database_path(cwd, data.as_deref(), args, field);
        let destination = match self {
            Self::Backup => Some(pool.file_target(sid, &path("destination")?)?),
            Self::Query => None,
        };
        let source = path(field)?;
        let _reader = Reading::claim(&source)?;
        // Even an OPEN_READ_ONLY connection can write the WAL index. Check
        // the main file and sidecars before SQLite gets a chance to touch them.
        let journal = journal(&source)?;
        let _source_writer = if !matches!(journal, Journal::Rollback) {
            require(disabled, "write")?;
            let (target, writer) = pool.file_target(sid, &source)?;
            if target != source {
                return Err(error("Source changed"));
            }
            Some(writer)
        } else {
            None
        };
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let db = if matches!(journal, Journal::IndexedWal) {
            // Only the host supplies URI options. Keep normal SQLite locking
            // and WAL visibility without rewriting an existing shared index.
            let mut uri =
                url::Url::from_file_path(&source).map_err(|_| error("Invalid file path"))?;
            uri.set_query(Some("mode=ro&readonly_shm=1"));
            Connection::open_with_flags(uri.as_str(), flags | OpenFlags::SQLITE_OPEN_URI)
        } else {
            Connection::open_with_flags(source, flags)
        }
        .map_err(error)?;
        db.busy_timeout(Duration::from_millis(100)).map_err(error)?;
        db.progress_handler(1000, Some(move || Instant::now() >= deadline));
        db.set_db_config(DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA, false)
            .map_err(error)?;
        db.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)
            .map_err(error)?;
        db.set_limit(SQLITE_LIMIT_LENGTH, MAX_BYTES as i32)
            .map_err(error)?;
        // Pin one read snapshot, including the schema, before inspecting columns or sizing a backup.
        db.execute_batch("PRAGMA query_only=ON; BEGIN; SELECT 1 FROM sqlite_schema LIMIT 1")
            .map_err(error)?;
        match destination {
            None => query(&db, args).map(Prepared::Rows),
            Some((dest, writer)) => backup(&db, dest, writer, deadline),
        }
    }
}

// A SQLite filename also addresses its sibling journals. Don't follow links into
// daemon storage or publish a snapshot next to another database's stale WAL.
fn database_path(cwd: &Path, data: Option<&Path>, args: &Value, field: &str) -> Result<PathBuf> {
    let name = args[field].as_str().unwrap_or_default();
    let suffixes = ["-wal", "-shm", "-journal"];
    if name.trim().is_empty()
        || name.starts_with('@')
        || name.contains('\0')
        || name.starts_with("file:")
        || name == ":memory:"
        || name.ends_with('/')
        || name.ends_with("/.")
        || suffixes.iter().any(|suffix| name.ends_with(suffix))
    {
        return Err(error(format!(
            "Expected a regular SQLite file path for {field}"
        )));
    }
    let path = cwd.join(name);
    let file = path
        .file_name()
        .ok_or_else(|| error("Expected a file name"))?;
    let parent = path.parent().unwrap().canonicalize().map_err(error)?;
    if data.is_some_and(|dir| parent.starts_with(dir)) {
        return Err(error("Cant's data directory is private"));
    }
    let path = parent.join(file);
    if path.to_str().is_none() {
        return Err(error("Expected a UTF-8 database path"));
    }
    for suffix in [""].into_iter().chain(suffixes) {
        let mut candidate = path.as_os_str().to_owned();
        candidate.push(suffix);
        match fs::symlink_metadata(candidate) {
            Ok(_) if field == "destination" => {
                return Err(error("Destination or sidecar already exists"))
            }
            Ok(_) if suffix == "-journal" => {
                return Err(error("Unexpected SQLite rollback journal"))
            }
            Ok(meta) if meta.is_file() && meta.nlink() == 1 => {}
            Ok(_) => return Err(error("Expected regular SQLite files without links")),
            Err(e)
                if e.kind() == io::ErrorKind::NotFound
                    && (field == "destination" || !suffix.is_empty()) => {}
            Err(e) => return Err(error(e)),
        }
    }
    Ok(path)
}

// Closing a raw header fd releases this process's POSIX locks on that file.
// Don't overlap these probes with a SQLite reader of the same database.
static READING: Mutex<BTreeSet<(u64, u64)>> = Mutex::new(BTreeSet::new());
struct Reading((u64, u64));
impl Reading {
    fn claim(path: &Path) -> Result<Self> {
        let meta = path.symlink_metadata().map_err(error)?;
        let key = (meta.dev(), meta.ino());
        if !READING.lock().unwrap().insert(key) {
            return Err(error("Database is busy"));
        }
        Ok(Self(key))
    }
}
impl Drop for Reading {
    fn drop(&mut self) {
        READING.lock().unwrap().remove(&self.0);
    }
}

fn prefix<const N: usize>(path: &Path) -> Result<[u8; N]> {
    let mut header = [0; N];
    fs::File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .and_then(|mut f| f.read_exact(&mut header))
        .map_err(error)?;
    Ok(header)
}

enum Journal {
    Rollback,
    ClosedWal,
    IndexedWal,
}

fn journal(source: &Path) -> Result<Journal> {
    let header = prefix::<100>(source)?;
    if !header.starts_with(b"SQLite format 3\0") {
        return Err(error("Expected a SQLite database"));
    }
    let sibling = |suffix: &str| {
        let mut path = source.as_os_str().to_owned();
        path.push(suffix);
        PathBuf::from(path)
    };
    let wal = sibling("-wal");
    let shm = sibling("-shm");
    let pair = (
        wal.try_exists().map_err(error)?,
        shm.try_exists().map_err(error)?,
    );
    match (&header[18..20], pair) {
        ([1, 1], (false, false)) => return Ok(Journal::Rollback),
        ([2, 2], (false, false)) => return Ok(Journal::ClosedWal),
        ([2, 2], (true, true)) => (),
        _ => return Err(error("Inconsistent SQLite journal mode or orphan sidecar")),
    }
    // The index has two native-endian 48-byte WalIndexHdr copies. Check
    // initialization, version and WAL salts before allowing SQLite to reuse it.
    let index = prefix::<96>(&shm)?;
    if !shm.metadata().map_err(error)?.len().is_multiple_of(32768)
        || index[..48] != index[48..]
        || index[12] != 1
        || index[..4] != 3_007_000u32.to_ne_bytes()
    {
        return Err(error("Invalid or changing SQLite WAL index"));
    }
    // Reading a cleanly closed WAL database can leave an initialized index
    // with zero frames and an empty log.
    if wal.metadata().map_err(error)?.len() == 0 && index[16..20] == [0; 4] {
        return Ok(Journal::IndexedWal);
    }
    let log = prefix::<32>(&wal)?;
    if !matches!(&log[..4], [0x37, 0x7f, 0x06, 0x82 | 0x83])
        || log[4..8] != 3_007_000u32.to_be_bytes()
        || log[16..24] != index[32..40]
    {
        return Err(error("Invalid or changing SQLite WAL/index pair"));
    }
    Ok(Journal::IndexedWal)
}

fn parameter(value: &Value) -> Result<SqlValue> {
    match value {
        Value::Null => Ok(SqlValue::Null),
        Value::Bool(b) => Ok(SqlValue::Integer(i64::from(*b))),
        Value::String(s) => Ok(SqlValue::Text(s.clone())),
        Value::Number(n) if n.as_f64().is_some_and(|v| v.abs() < SAFE_NUMBER) => Ok(n
            .as_i64()
            .map(SqlValue::Integer)
            .unwrap_or_else(|| SqlValue::Real(n.as_f64().unwrap()))),
        _ => Err(CapabilityError::invalid_args(
            "sqlite.query",
            "Expected scalar params with numbers below 2^53 in magnitude",
        )),
    }
}

fn cell(value: ValueRef<'_>) -> Result<Value> {
    match value {
        ValueRef::Null => Ok(Value::Null),
        ValueRef::Integer(i) if (i as f64).abs() < SAFE_NUMBER => Ok(i.into()),
        ValueRef::Real(f) if f.abs() < SAFE_NUMBER => Ok(f.into()),
        ValueRef::Text(bytes) => Ok(std::str::from_utf8(bytes).map_err(error)?.into()),
        ValueRef::Blob(_) => Err(error("Use hex() to return BLOBs")),
        _ => Err(error(
            "Use CAST(... AS TEXT) for numbers outside the guest range",
        )),
    }
}

fn query(db: &Connection, args: &Value) -> Result<Value> {
    let invalid = |msg| CapabilityError::invalid_args("sqlite.query", msg);
    let sql = req_str(args, "sql", "sqlite.query")?;
    // rusqlite 0.37 recursively prepares statement tails when checking for multiple statements.
    if sql.len() > 16 * 1024 || sql.contains('\0') || sql.matches(';').count() > 32 {
        return Err(invalid(
            "Expected one short SQL statement without NUL bytes",
        ));
    }
    let limit = args
        .get("limit")
        .map_or(Some(100), Value::as_u64)
        .filter(|&n| (1..=MAX_ROWS as u64).contains(&n))
        .ok_or_else(|| invalid("limit must be 1..=1000"))? as usize;
    let params = match args.get("params") {
        None => vec![],
        Some(Value::Array(v)) if v.len() <= 256 => {
            v.iter().map(parameter).collect::<Result<Vec<_>>>()?
        }
        _ => return Err(invalid("Expected up to 256 positional params")),
    };
    for (kind, max) in [
        (SQLITE_LIMIT_COLUMN, 128),
        (SQLITE_LIMIT_EXPR_DEPTH, 64),
        (SQLITE_LIMIT_VARIABLE_NUMBER, 256),
        (SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 1024),
        (SQLITE_LIMIT_VDBE_OP, 100_000),
    ] {
        db.set_limit(kind, max).map_err(error)?;
    }
    db.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Select | AuthAction::Read { .. } | AuthAction::Recursive => {
            Authorization::Allow
        }
        AuthAction::Function { function_name }
            if !["load_extension", "fts3_tokenizer"]
                .iter()
                .any(|f| function_name.eq_ignore_ascii_case(f)) =>
        {
            Authorization::Allow
        }
        _ => Authorization::Deny,
    }));
    let mut stmt = db
        .prepare_with_flags(sql, PrepFlags::SQLITE_PREPARE_NO_VTAB)
        .map_err(error)?;
    if stmt.column_count() == 0 || !stmt.readonly() {
        return Err(invalid("Expected one read-only query"));
    }
    let columns = stmt
        .column_names()
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let mut bytes = serde_json::to_vec(&columns).map_err(error)?.len() + 64;
    if bytes > MAX_BYTES {
        return Err(error("Column names exceed the result budget"));
    }
    let mut cursor = stmt.query(params_from_iter(params)).map_err(error)?;
    let mut rows = Vec::new();
    let truncated = 'scan: loop {
        let Some(row) = cursor.next().map_err(error)? else {
            break false;
        };
        // Leave room for columns and row containers in the 65,536-value guest budget.
        if rows.len() >= limit || (rows.len() + 1) * columns.len() > 60_000 {
            break true;
        }
        let mut values = Vec::with_capacity(columns.len());
        bytes += 3;
        for i in 0..columns.len() {
            let value = cell(row.get_ref(i).map_err(error)?)?;
            bytes += serde_json::to_vec(&value).map_err(error)?.len() + 1;
            if bytes > MAX_BYTES {
                break 'scan true;
            }
            values.push(value);
        }
        rows.push(values);
    };
    Ok(json!({"columns": columns, "rows": rows, "truncated": truncated}))
}

fn backup(db: &Connection, dest: PathBuf, writer: Writer, deadline: Instant) -> Result<Prepared> {
    let pragma = |sql| {
        db.query_row(sql, [], |row| row.get::<_, u64>(0))
            .map_err(error)
    };
    if pragma("PRAGMA page_count")? * pragma("PRAGMA page_size")? > MAX_BACKUP {
        return Err(error("Snapshot exceeds 256 MiB"));
    }
    let temp = tempfile::NamedTempFile::new_in(dest.parent().unwrap()).map_err(error)?;
    {
        let mut output = Connection::open_with_flags(
            temp.path(),
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(error)?;
        let copy = SqliteBackup::new(db, &mut output).map_err(error)?;
        loop {
            if Instant::now() >= deadline {
                return Err(error("Snapshot timed out"));
            }
            match copy.step(128).map_err(error)? {
                StepResult::Done => break,
                StepResult::More => continue,
                _ => return Err(error("Database is busy")),
            }
        }
        drop(copy);
        // A WAL backup inherits the source header. Publish a standalone
        // rollback-mode database that only needs files.read to query.
        let mode: String = output
            .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
            .map_err(error)?;
        if mode != "delete" {
            return Err(error("Cannot make a standalone snapshot"));
        }
    }
    if Instant::now() >= deadline {
        return Err(error("Snapshot timed out"));
    }
    let bytes = temp.as_file().metadata().map_err(error)?.len();
    Ok(Prepared::Snapshot {
        temp,
        dest,
        bytes,
        writer,
    })
}

pub fn register(catalog: &CapabilityCatalog) {
    catalog.register(Arc::new(Sqlite(CapabilityMeta {
        tool_name: "__cant_sqlite_query".into(),
        api_path: vec!["sqlite".into(), "query".into()],
        description: "Read one SELECT from an existing SQLite database file (files.read; WAL also requires files.write for SQLite sidecar bookkeeping). Bind ? with positional scalars; booleans become 0/1. Rows follow columns, preserving duplicates. Default 100 rows, at most 1000 or 256 KiB. No PRAGMAs or virtual tables; use hex() for blobs and CAST AS TEXT for large numbers.".into(),
        arguments: Arguments::positional(&["path", "sql"]),
        params_schema: json!({"type":"object", "required":["path","sql"], "additionalProperties":false, "properties":{
            "path":{"type":"string"}, "sql":{"type":"string"},
            "params":{"type":"array", "items":{"type":["string","boolean","number","null"]}, "maxItems":256},
            "limit":{"type":"integer", "minimum":1, "maximum":MAX_ROWS}
        }}),
        result_schema: json!({"type":"object", "required":["columns","rows","truncated"], "properties":{
            "columns":{"type":"array", "items":{"type":"string"}},
            "rows":{"type":"array", "items":{"type":"array", "items":{"type":["string","number","null"]}}},
            "truncated":{"type":"boolean"}
        }}),
    }, Operation::Query)));
    catalog.register(Arc::new(Sqlite(CapabilityMeta {
        tool_name: "__cant_sqlite_backup".into(),
        api_path: vec!["sqlite".into(), "backup".into()],
        description: "Create a standalone SQLite database snapshot (up to 256 MiB), including committed WAL changes. SQLite may maintain WAL sidecars. Requires files.read and files.write. Destination must not exist.".into(),
        arguments: Arguments::positional(&["source", "destination"]),
        params_schema: json!({"type":"object", "required":["source","destination"], "additionalProperties":false, "properties":{
            "source":{"type":"string"}, "destination":{"type":"string"}
        }}),
        result_schema: json!({"type":"object", "required":["path","bytes"], "properties":{
            "path":{"type":"string"}, "bytes":{"type":"integer"}
        }}),
    }, Operation::Backup)));
}

#[cfg(test)]
mod tests {
    use super::*;
    use Operation::*;

    impl Operation {
        fn run(
            self,
            cwd: &Path,
            data: Option<&Path>,
            disabled: &[String],
            args: &Value,
        ) -> Result<Value> {
            let pool = PoolRuntime::default();
            self.prepare(cwd, data, disabled, args, &pool, "test")?
                .publish(&pool, "test")
        }
    }

    #[test]
    fn positional_rows_and_query_guards() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        Connection::open(root.join("items.db"))
            .unwrap()
            .execute("CREATE TABLE items(id)", [])
            .unwrap();
        let run = |sql: &str| Query.run(root, None, &[], &json!({"path":"items.db","sql":sql}));
        let page = Query
            .run(
                root,
                None,
                &["files.write".into()],
                &json!({
                    "path":"items.db", "sql":"SELECT ? AS x, ? AS x, ?, ? UNION ALL SELECT 0,0,0,0",
                    "params":[7,"ash",null,false], "limit":1
                }),
            )
            .unwrap();
        assert_eq!(
            page,
            json!({"columns":["x","x","?","?"],"rows":[[7,"ash",null,0]],"truncated":true})
        );
        assert_eq!(
            run("SELECT count(*) FROM items").unwrap()["truncated"],
            false
        );
        for sql in [
            "INSERT INTO items VALUES(1) RETURNING id",
            "CREATE TEMP TABLE t(a)",
            "ATTACH ':memory:' AS extra",
            "PRAGMA query_only=OFF",
            "PRAGMA temp_store_directory='.'",
            "SELECT 1; SELECT 2",
            "SELECT load_extension('example')",
            "SELECT zeroblob(10000000)",
        ] {
            assert!(run(sql).is_err(), "{sql}");
        }
        let result =
            run("SELECT printf('%150000s','a') UNION ALL SELECT printf('%150000s','b')").unwrap();
        assert_eq!(result["truncated"], true);
        assert_eq!(result["rows"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn file_permissions_and_private_paths() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for (op, disabled) in [
            (Query, "files"),
            (Query, "files.read"),
            (Backup, "files/read"),
            (Backup, "files.write"),
        ] {
            assert!(matches!(
                op.run(root, None, &[disabled.into()], &Value::Null),
                Err(CapabilityError::Disabled(_))
            ));
        }
        let state = root.join("state");
        fs::create_dir(&state).unwrap();
        let source = state.join("private.db");
        Connection::open(&source)
            .unwrap()
            .execute("CREATE TABLE items(id)", [])
            .unwrap();
        std::os::unix::fs::symlink(&state, root.join("alias")).unwrap();
        fs::hard_link(source, root.join("link.db")).unwrap();
        for path in [
            "alias/private.db",
            "link.db",
            "file:demo.db",
            ":memory:",
            "state",
            "missing.db",
        ] {
            assert!(
                Query
                    .run(
                        root,
                        Some(&state),
                        &[],
                        &json!({"path":path, "sql":"SELECT 1"})
                    )
                    .is_err(),
                "{path}"
            );
        }
    }

    #[test]
    fn preflight_protects_source_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let path = root.join("items.db");
        let wal = root.join("items.db-wal");
        let shm = root.join("items.db-shm");
        Connection::open(&path)
            .unwrap()
            .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE items(id)")
            .unwrap();
        let run = |disabled: &[String]| {
            Query.run(
                root,
                None,
                disabled,
                &json!({"path":"items.db", "sql":"SELECT 1"}),
            )
        };
        assert!(matches!(
            run(&["files.write".into()]),
            Err(CapabilityError::Disabled(_))
        ));
        assert!(!wal.exists() && !shm.exists());
        run(&[]).unwrap();
        run(&[]).unwrap();
        fs::write(&shm, b"unrelated").unwrap();
        fs::write(&wal, b"sentinel").unwrap();
        assert!(run(&[]).is_err());
        assert_eq!(fs::read(&shm).unwrap(), b"unrelated");
        // An empty main can make SQLite delete an orphan WAL, even on read-only open.
        fs::remove_file(shm).unwrap();
        fs::write(path, []).unwrap();
        assert!(run(&[]).is_err());
        assert_eq!(fs::read(wal).unwrap(), b"sentinel");
    }

    #[test]
    fn snapshot_includes_committed_wal_only_and_never_replaces() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let db = Connection::open(root.join("items?#%.db")).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
            CREATE TABLE items(id); INSERT INTO items VALUES(1); BEGIN; INSERT INTO items VALUES(2)").unwrap();
        assert!(root.join("items?#%.db-wal").metadata().unwrap().len() > 0);
        let pool = PoolRuntime::default();
        let args = json!({"source":"items?#%.db","destination":"snapshot.db"});
        let prepare = || Backup.prepare(root, None, &[], &args, &pool, "test");
        drop(prepare().unwrap()); // cancelled caller never publishes a completed private copy
        assert!(!root.join("snapshot.db").exists());
        let ready = prepare().unwrap();
        db.execute_batch("COMMIT").unwrap();
        let raced = prepare().unwrap();
        let result = ready.publish(&pool, "test").unwrap();
        assert!(raced.publish(&pool, "test").is_err());
        assert!(prepare().is_err());
        let page = Query
            .run(
                root,
                None,
                &["files.write".into()],
                &json!({"path":result["path"],"sql":"SELECT id FROM items"}),
            )
            .unwrap();
        assert_eq!(page["rows"], json!([[1]]));
    }
}
