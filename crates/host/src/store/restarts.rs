//! Durable REPL restart telemetry: a bounded event log plus monotonic totals by reason.
//! Recording is fire-and-forget; telemetry never blocks or fails a REPL reply.
use super::{mpsc, Connection, Sender, StateStore, StoreCmd};
use cant_protocol::daemon::{ReplRestartTotals, RestartReason};
use rusqlite::params;

const MAX_EVENTS: i64 = 500;

#[derive(Debug, Clone)]
pub(crate) struct RestartEvent {
    pub reason: RestartReason,
    pub session_id: String,
    pub cwd: String,
    pub evaluations: u64,
    pub source_bytes: u64,
    pub timestamp_ms: u64,
}

type Reply<T> = Sender<Result<T, String>>;

pub(super) enum Command {
    Record(RestartEvent),
    Totals(Option<String>, Reply<ReplRestartTotals>),
}

impl StateStore {
    pub(crate) fn record_restart(&self, event: RestartEvent) {
        let _ = self.tx.send(StoreCmd::Restarts(Command::Record(event)));
    }

    /// Daemon-wide totals are monotonic. A session's totals count only its
    /// retained events (the most recent restarts across all sessions).
    pub(crate) fn restart_totals(
        &self,
        session_id: Option<&str>,
    ) -> Result<ReplRestartTotals, String> {
        let (reply, rx) = mpsc::channel();
        self.tx
            .send(StoreCmd::Restarts(Command::Totals(
                session_id.map(str::to_owned),
                reply,
            )))
            .map_err(|_| "Store unavailable")?;
        rx.recv().map_err(|_| "Restart totals unavailable")?
    }
}

impl Command {
    pub(super) fn execute(self, conn: &mut Connection) {
        match self {
            Self::Record(event) => {
                if let Err(e) = record(conn, &event) {
                    eprintln!("cant-store restart record error: {e}");
                }
            }
            Self::Totals(session_id, reply) => {
                let _ = reply.send(
                    totals(conn, session_id.as_deref())
                        .map_err(|e| format!("load restart totals: {e}")),
                );
            }
        }
    }
}

fn record(conn: &mut Connection, event: &RestartEvent) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    let reason = event.reason.as_str();
    let at = event.timestamp_ms as i64;
    tx.execute(
        "INSERT INTO local.repl_restarts(reason, session_id, cwd, evaluations, source_bytes, timestamp_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            reason,
            event.session_id,
            event.cwd,
            event.evaluations as i64,
            event.source_bytes as i64,
            at
        ],
    )?;
    tx.execute(
        "INSERT INTO local.repl_restart_totals(reason, count, last_ms) VALUES (?1, 1, ?2)
         ON CONFLICT(reason) DO UPDATE SET count = count + 1, last_ms = max(last_ms, excluded.last_ms)",
        params![reason, at],
    )?;
    tx.execute(
        "DELETE FROM local.repl_restarts WHERE id <= (SELECT max(id) FROM local.repl_restarts) - ?1",
        params![MAX_EVENTS],
    )?;
    tx.commit()
}

pub(super) fn totals(
    conn: &Connection,
    session_id: Option<&str>,
) -> rusqlite::Result<ReplRestartTotals> {
    let (sql, args): (&str, Vec<&dyn rusqlite::ToSql>) = match &session_id {
        None => (
            "SELECT reason, count, last_ms FROM local.repl_restart_totals",
            Vec::new(),
        ),
        Some(id) => (
            "SELECT reason, count(*), max(timestamp_ms) FROM local.repl_restarts
             WHERE session_id = ?1 GROUP BY reason",
            vec![id],
        ),
    };
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(args), |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
        ))
    })?;
    let mut out = ReplRestartTotals::default();
    for row in rows {
        let (reason, count, at) = row?;
        // Rows written by a newer daemon may name reasons this build does not know.
        if let Some(reason) = RestartReason::parse(&reason) {
            out.add(reason, count.max(0) as u64, at.max(0) as u64);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(reason: RestartReason, session_id: &str, at: u64) -> RestartEvent {
        RestartEvent {
            reason,
            session_id: session_id.into(),
            cwd: "/workspace/demo".into(),
            evaluations: 7,
            source_bytes: 1024,
            timestamp_ms: at,
        }
    }

    #[test]
    fn totals_stay_monotonic_while_the_event_log_is_bounded() {
        let mut conn = super::super::schema::open_in_memory().unwrap();
        for at in 0..(MAX_EVENTS as u64 + 20) {
            record(&mut conn, &event(RestartReason::BudgetEvaluations, "a", at)).unwrap();
        }
        record(&mut conn, &event(RestartReason::Reset, "b", 9_000)).unwrap();

        let all = totals(&conn, None).unwrap();
        assert_eq!(all.budget_evaluations, MAX_EVENTS as u64 + 20);
        assert_eq!((all.reset, all.total), (1, MAX_EVENTS as u64 + 21));
        assert_eq!(all.last_restart_at_ms, Some(9_000));

        let retained: i64 = conn
            .query_row("SELECT count(*) FROM repl_restarts", [], |r| r.get(0))
            .unwrap();
        assert_eq!(retained, MAX_EVENTS);
        let a = totals(&conn, Some("a")).unwrap();
        assert_eq!((a.budget_evaluations, a.reset), (MAX_EVENTS as u64 - 1, 0));
        let b = totals(&conn, Some("b")).unwrap();
        assert_eq!(
            (b.reset, b.total, b.last_restart_at_ms),
            (1, 1, Some(9_000))
        );
        assert_eq!(totals(&conn, Some("missing")).unwrap(), Default::default());
    }

    #[test]
    fn unknown_reasons_from_newer_daemons_are_ignored() {
        let conn = super::super::schema::open_in_memory().unwrap();
        conn.execute(
            "INSERT INTO repl_restart_totals(reason, count, last_ms) VALUES ('future', 3, 5)",
            [],
        )
        .unwrap();
        assert_eq!(totals(&conn, None).unwrap(), Default::default());
    }
}
