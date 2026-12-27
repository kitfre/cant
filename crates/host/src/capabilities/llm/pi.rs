//! One isolated Node child per turn. Resolve the installed Pi SDK, never an agent
//! session, a workspace module or a CLI model pattern (which may match fuzzily).
use super::{child_env, path_flag, Reply, StreamReadError, TurnError, Usage};
use serde::Deserialize;
use serde_json::Value;
use std::{
    env,
    path::{Path, PathBuf},
    process::ExitStatus,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};

pub(super) const DEFAULT_MODEL: &str = "openai-codex/gpt-6-luna";
const SDK: &str = "@earendil-works/pi-coding-agent/dist/index.js";

pub(super) fn valid_model(model: &str) -> bool {
    model.contains('/')
        && model.split('/').all(|part| {
            part.starts_with(|c: char| c.is_ascii_alphanumeric())
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
}

// Check the strict object contract once, including for an empty map. Compilation
// and validation of untrusted schemas stay in the time-limited helper.
pub(super) fn validate_schema(model: &str, schema: &Value) -> Result<(), &'static str> {
    if !model.starts_with("openai-codex/") {
        return Err("Pi 'schema' requires an openai-codex model.");
    }
    let closed =
        "Pi 'schema' requires type object, additionalProperties false and all properties required.";
    let (Some(properties), Some(required)) = (
        schema["properties"].as_object(),
        schema["required"].as_array(),
    ) else {
        return Err(closed);
    };
    if schema["type"] != "object"
        || schema["additionalProperties"] != false
        || schema.get("anyOf").is_some()
        || properties.len() != required.len()
        || !properties
            .keys()
            .all(|key| required.iter().any(|name| name == key))
    {
        return Err(closed);
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub(super) struct Launch {
    node: PathBuf,
    modules: PathBuf,
    auth: PathBuf,
}

fn on_path(name: &str) -> Option<PathBuf> {
    env::split_paths(&env::var_os("PATH")?)
        .filter(|p| p.is_absolute())
        .map(|p| p.join(name))
        .find(|p| p.is_file() && rustix::fs::access(p, rustix::fs::Access::EXEC_OK).is_ok())?
        .canonicalize()
        .ok()
}

// Pi's managed launcher selects install/releases/<version> relative to itself,
// independently of HOME. npm instead links directly to the package CLI.
fn sdk_modules(pi: &Path) -> Option<PathBuf> {
    let modules = if pi.ends_with("bin/pi") {
        let install = pi.parent()?.parent()?.join("install");
        let version = std::fs::read_to_string(install.join("current-version")).ok()?;
        let version = version.trim();
        if !version.starts_with(|c: char| c.is_ascii_digit())
            || !version
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b".-+_".contains(&c))
        {
            return None;
        }
        install.join("releases").join(version).join("node_modules")
    } else if pi.ends_with("node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js") {
        pi.ancestors().nth(5)?.to_owned()
    } else {
        return None;
    };
    modules.join(SDK).is_file().then_some(modules)
}

impl Launch {
    pub(super) fn resolve() -> Result<Self, &'static str> {
        let pi = match env::var_os("CANT_PI_BIN") {
            Some(bin) if Path::new(&bin).is_absolute() => std::fs::canonicalize(bin).ok(),
            Some(_) => None,
            None => on_path("pi"),
        };
        let modules = pi.as_deref().and_then(sdk_modules).ok_or(
            "expected a managed or npm Pi installation (absolute CANT_PI_BIN or pi on PATH)",
        )?;
        let node = on_path("node")
            .filter(|p| p.ends_with("node") || p.ends_with("nodejs"))
            .ok_or("Pi requires Node >=22.19 on PATH")?;
        let profile = env::var_os("PI_CODING_AGENT_DIR")
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
            .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join(".pi/agent")))
            .filter(|p| p.is_absolute())
            .ok_or("Pi requires an absolute profile directory")?;
        let auth = profile.join("auth.json");
        if [&modules, &auth]
            .iter()
            .any(|p| p.to_str().is_none_or(|s| s.contains(['*', ','])))
        {
            return Err("unsupported Pi permission path");
        }
        Ok(Self {
            node,
            modules,
            auth,
        })
    }

    pub(super) fn command(&self, root: &Path, model: &str) -> Command {
        let mut cmd = Command::new(&self.node);
        cmd.env_clear()
            .envs(child_env([], root))
            .env("PI_OFFLINE", "1")
            .arg("--permission")
            .arg(path_flag("--allow-fs-read=", &self.modules))
            .arg(path_flag("--allow-fs-read=", &self.auth))
            .args([
                "--input-type=module",
                "--eval",
                include_str!("pi.mjs"),
                "--",
            ])
            .arg(self.modules.join(SDK))
            .arg(&self.auth)
            .arg(model);
        cmd
    }
}

pub(super) async fn read(
    stdout: impl AsyncRead + Unpin,
    limit: usize,
) -> Result<Vec<u8>, StreamReadError> {
    let mut bytes = Vec::new();
    stdout
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(StreamReadError::Io)?;
    if bytes.len() > limit {
        return Err(StreamReadError::Overflow(limit));
    }
    Ok(bytes)
}

// The only diagnostics crossing this boundary are fixed codes. No stderr,
// provider exception, rejected input, SDK debug output or auth details.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cost {
    total: f64,
}

#[derive(Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum Response {
    Ok {
        text: String,
        usage: Option<Usage>,
        #[serde(default)]
        cost: Option<Cost>,
        structured: bool,
    },
    Schema,
    Mismatch {
        usage: Option<Usage>,
        #[serde(default)]
        cost: Option<Cost>,
    },
    Model,
    Auth,
    Length,
    Quota,
    Failed,
}

pub(super) fn finish(
    bytes: &[u8],
    status: ExitStatus,
    structured: bool,
    usage: &mut Option<Usage>,
    cost_usd: &mut Option<f64>,
) -> Result<Reply, TurnError> {
    if !status.success() {
        return Err(TurnError::Protocol(
            "Pi helper exited unsuccessfully; check Node and Pi SDK versions".into(),
        ));
    }
    match serde_json::from_slice(bytes)
        .map_err(|_| TurnError::Protocol("invalid Pi helper response".into()))?
    {
        Response::Ok {
            text,
            usage: tokens,
            cost,
            structured: checked,
        } => {
            *usage = tokens;
            *cost_usd = cost.map(|c| c.total).filter(|v| v.is_finite() && *v >= 0.0);
            if structured != checked {
                return Err(TurnError::Protocol("unexpected Pi output mode".into()));
            }
            let text = text.trim_end().to_owned();
            if structured {
                // Parse the original, validated JSON, not a JS re-serialization.
                let value = serde_json::from_str(&text)
                    .map_err(|_| TurnError::PiSchema("invalid JSON response"))?;
                Ok(Reply::Structured { value, text })
            } else {
                Ok(Reply::Text(text))
            }
        }
        Response::Schema => Err(TurnError::PiSchema(
            "unsupported or invalid response schema",
        )),
        Response::Mismatch {
            usage: tokens,
            cost,
        } => {
            *usage = tokens;
            *cost_usd = cost.map(|c| c.total).filter(|v| v.is_finite() && *v >= 0.0);
            Err(TurnError::PiSchema(
                "response did not match the requested schema",
            ))
        }
        Response::Model => Err(TurnError::PiStatus("unknown built-in provider/model")),
        Response::Auth => Err(TurnError::PiStatus(
            "a current Pi OAuth login is required; refresh it in Pi",
        )),
        Response::Length => Err(TurnError::PiStatus("response was truncated")),
        Response::Quota => Err(TurnError::PiQuota),
        Response::Failed => Err(TurnError::PiStatus("completion failed")),
    }
}

#[cfg(test)]
mod tests {
    use super::super::{ask, map, Backend, LlmConfig, LlmDriver};
    use super::*;
    use serde_json::json;
    use std::{fs, time::Duration};

    #[test]
    fn structured_reply_preserves_validated_numbers() {
        // Rounding either value here can violate bounds already checked by Pi.
        let text = r#"{"fraction":0.9999999999999999,"integer":9007199254740991.0}"#;
        let bytes = json!({"status":"ok", "structured":true, "text":text}).to_string();
        let reply = finish(
            bytes.as_bytes(),
            ExitStatus::default(),
            true,
            &mut None,
            &mut None,
        )
        .unwrap();
        let Reply::Structured { value, .. } = reply else {
            panic!("expected structured output");
        };
        assert_eq!(
            (value["fraction"].as_f64(), value["integer"].as_f64()),
            (Some(0.9999999999999999), Some(9_007_199_254_740_991.0))
        );
    }

    #[test]
    fn resolve_only_known_install_layouts() {
        let dir = tempfile::tempdir().unwrap();
        let install = dir.path().join("install");
        let modules = install.join("releases/1.2.3/node_modules");
        let sdk = modules.join(SDK);
        fs::create_dir_all(sdk.parent().unwrap()).unwrap();
        fs::write(&sdk, "").unwrap();
        let launcher = dir.path().join("bin/pi");
        let npm = sdk.parent().unwrap().join("bundle/cli.js");
        fs::write(install.join("current-version"), "1.2.3\n").unwrap();
        assert_eq!(sdk_modules(&launcher).as_ref(), Some(&modules));
        assert_eq!(sdk_modules(&npm).as_ref(), Some(&modules));
        assert!(sdk_modules(&dir.path().join("shim/pi")).is_none());
        fs::write(install.join("current-version"), "1.2.3/../1.2.3").unwrap();
        assert!(sdk_modules(&launcher).is_none());
    }

    // Exercise the embedded JS against an invented SDK, never the installed Pi or a real login.
    const FAKE: &str = r#"
import { readFileSync } from 'node:fs';
import assert from 'node:assert/strict';
import { dirname, join } from 'node:path';
export function readStoredCredential(provider, path) {
    assert.equal(provider, 'openai-codex');
    assert.equal(path, process.argv[2]);
    const type = readFileSync(path, 'utf8');
    if (type === 'missing') return undefined;
    if (type === 'expired') return {type:'oauth',expires:0};
    return {type, expires:Date.now()+600000};
}
export class ModelRuntime {
    static async create(options) {
        const { credentials, ...settings } = options;
        assert.deepEqual(settings, {modelsPath:null,refreshOnCreate:false,allowModelNetwork:false});
        assert.equal(process.env.CANT_SUB_LLM, '1');
        assert.equal(process.env.PI_OFFLINE, '1');
        assert.equal(process.cwd(), join(dirname(process.env.HOME),'work'));
        for (const k of Object.keys(process.env)) assert.match(k, /^(HOME|XDG_.*|CANT_SUB_LLM|PI_OFFLINE)$/);
        assert(!process.permission.has('child'));
        assert(!process.permission.has('fs.write',process.argv[2]));
        assert(!process.permission.has('fs.read',join(dirname(process.argv[2]),'settings.json')));
        const compat = Object.freeze({retain:true,allowedFallbackModels:[{model:'alternate'}]});
        const wrong = process.argv[3] === 'openai-codex/wrong-api';
        const catalog = Object.freeze({provider:'openai-codex',id:wrong?'wrong-api':'gpt-6-luna',compat,
            api:wrong?'other':'openai-codex-responses'});
        return {
            getModel: () => catalog,
            async completeSimple(model, ctx, options) {
                assert.equal(catalog.compat.allowedFallbackModels.length,1);
                assert(!model.compat.allowedFallbackModels?.length);
                assert(model.compat.retain);
                assert.equal((await credentials.read(model.provider)).type,'oauth');
                assert.equal(ctx.messages.length,1);
                assert.equal(ctx.messages[0].role,'user');
                assert(!ctx.tools);
                let text = ctx.messages[0].content;
                assert(!process.argv.includes(text));
                const item = text.split('\n').at(-2);
                if (text.startsWith('BLUE\n')) {
                    assert.equal(model.api,'openai-codex-responses');
                    assert.equal(text,`BLUE\n\n<input>\n${item}\n</input>`);
                    assert.equal(ctx.systemPrompt,'Answer the request directly and only from the provided input.');
                    assert.equal(options.maxRetries,0);
                    assert.equal(options.transport,'sse');
                    if (item !== 'ignored') {
                        const body = {keep:true,text:{verbosity:'low'}};
                        const payload = await options.onPayload(body,model);
                        const schema = {type:'object',properties:{ticket:{type:'integer',minimum:400}},
                            additionalProperties:false,required:['ticket']};
                        assert.deepEqual(payload,{keep:true,text:{verbosity:'low',format:{
                            type:'json_schema',name:'cant_output',strict:true,schema}}});
                        assert(!process.argv.some(arg => arg.includes('ticket')));
                    }
                    text = item.startsWith('{') ? item : '{ "ticket": 427 }\n';
                } else assert.equal(options,undefined);
                if (item === 'slow') await new Promise(r=>setTimeout(r,100));
                if (item === 'fail') throw new Error('sensitive');
                if (item === 'quota_throw') { const e = new Error('rate limit exceeded'); e.status = 429; throw e; }
                if (item === 'quota_str_throw') throw 'rate limit exceeded';
                if (item === 'error_4290') throw new Error('HTTP 4290 unrelated error');
                if (item === 'refresh') await credentials.modify(model.provider, () => { throw Error('unexpected'); });
                if (item === 'trailing') process.stdout.write('sensitive');
                if (item === 'exit') { console.error('sensitive'); process.exitCode=1; }
                const phase = phase => JSON.stringify({v:1,id:'msg',phase});
                const content = [{type:'thinking',thinking:'sensitive'},
                    {type:'text',text:'sensitive',textSignature:phase('commentary')}];
                if (item !== 'commentary') content.push({type:'text',text,
                    textSignature:item === 'final' ? phase('final_answer') : undefined});
                if (item === 'tool') content.push({type:'toolCall',name:'sensitive'});
                return {role:'assistant', provider:item === 'provider' ? 'other' : model.provider,
                    model:item === 'model' ? 'other' : model.id,
                    responseModel:item === 'fallback' ? 'alternate' : item === 'final' ? model.id : undefined,
                    errorMessage:item === 'error' ? 'sensitive' : item === 'quota' ? 'HTTP 429 Too Many Requests' : undefined,
                    stopReason:item === 'length' ? 'length' : 'stop', content,
                    usage:{input:11, output:7, reasoning:2, cacheRead:3, totalTokens:21}};
            },
        };
    }
}
"#;

    fn fixture() -> Option<(tempfile::TempDir, Backend, PathBuf)> {
        let Some(node) = on_path("node").filter(|node| {
            std::process::Command::new(node)
                .env_clear()
                .args(["--permission", "--version"])
                .output()
                .is_ok_and(|r| r.status.success())
        }) else {
            eprintln!("skipping Pi SDK fixture: requires Node with --permission");
            return None;
        };
        let dir = tempfile::tempdir().unwrap();
        let modules = dir.path().join("node_modules");
        let sdk = modules.join(SDK);
        fs::create_dir_all(sdk.parent().unwrap()).unwrap();
        fs::write(&sdk, FAKE).unwrap();
        fs::write(
            modules.join("@earendil-works/pi-coding-agent/package.json"),
            r#"{"type":"module"}"#,
        )
        .unwrap();
        let auth = dir.path().join("auth.json");
        let backend = Backend::from_config(&LlmConfig {
            default_driver: Some(LlmDriver::Pi),
            binary: Some(dir.path().join("no-agy")),
            ..Default::default()
        });
        backend
            .pi
            .set(Ok(Launch {
                node,
                modules,
                auth: auth.clone(),
            }))
            .unwrap();
        Some((dir, backend, auth))
    }

    #[tokio::test]
    async fn strict_native_schema_and_isolated_item_errors() {
        let Some((dir, mut backend, auth)) = fixture() else {
            return;
        };
        fs::write(&auth, "oauth").unwrap();
        let schema = json!({
            "type":"object", "properties":{"ticket":{"type":"integer","minimum":400}},
            "required":["ticket"], "additionalProperties":false
        });
        let args = json!({"prompt":"BLUE", "input":"final", "schema":schema});
        // Missing validator must fail closed, never degrade to a plain call.
        let result = ask(&backend, &args).await.unwrap();
        assert_eq!(result["error"]["kind"], "schema", "{result}");
        let validator = dir
            .path()
            .join("node_modules/@earendil-works/pi-schema/dist/index.js");
        fs::create_dir_all(validator.parent().unwrap()).unwrap();
        fs::write(
            validator.with_file_name("package.json"),
            r#"{"type":"module"}"#,
        )
        .unwrap();
        fs::write(
            validator,
            r#"
export function compile(shape, options) {
    if (options || shape.properties.ticket.pattern) throw Error('sensitive');
    return {check: value => Object.keys(value).length === 1 && Number.isInteger(value.ticket)
        && value.ticket >= shape.properties.ticket.minimum};
}
"#,
        )
        .unwrap();
        let result = ask(&backend, &args).await.unwrap();
        assert_eq!(result["value"], json!({"ticket":427}), "{result}");
        assert_eq!(result["text"], "{ \"ticket\": 427 }");
        assert_eq!(result["structured"], true);
        assert_eq!(result["usage"]["thinkingTokens"], 2);
        let result = map(&backend, &json!({
            "prompt":"BLUE", "schema":schema,
            "items":["slow", "ignored", "{sensitive", "{}", "{\"ticket\":\"427\"}",
                "{\"ticket\":427,\"extra\":true}", "{\"ticket\":1}", "{\"ticket\":9007199254740993}",
                "{\"ticket\":427.00000000000000001}", "fallback", "tool", "fail", "{\"ticket\":428}"]
        })).await.unwrap();
        assert_eq!(result["succeeded"], 2, "{result}");
        assert!(!result.to_string().contains("sensitive"));
        let rows = &result["results"];
        assert_eq!(rows[0]["value"], json!({"ticket":427}));
        assert_eq!(rows[12]["value"], json!({"ticket":428}));
        for i in 1..12 {
            assert_eq!(
                rows[i]["error"]["kind"],
                if i < 9 { "schema" } else { "status" }
            );
            assert!(rows[i]["value"].is_null() && rows[i]["text"].is_null());
        }
        assert_eq!(rows[2]["usage"]["thinkingTokens"], 2);
        for child in [
            json!({"type":"string","pattern":"["}),
            json!({"type":"invalid"}),
            json!({"type":"integer","enum":42}),
            json!({"$ref":"https://example.com/demo"}),
            json!({"type":"object"}),
            json!({"type":"integer","minimum":9007199254740993_u64}),
        ] {
            let mut invalid = args.clone();
            invalid["schema"]["properties"]["ticket"] = child;
            let result = ask(&backend, &invalid).await.unwrap();
            assert_eq!(result["error"]["kind"], "schema", "{result}");
            assert!(!result.to_string().contains("sensitive"));
        }
        backend.max_reply_bytes_override = Some(1024);
        let mut padded = args.clone();
        padded["input"] = json!(format!("{{{}\"ticket\":427}}", " ".repeat(2048)));
        let compact = ask(&backend, &padded).await.unwrap();
        assert_eq!(compact["value"], json!({"ticket":427}));
        assert!(compact["text"].is_null());

        let mut wrong = args;
        wrong["model"] = json!("openai-codex/wrong-api");
        let result = ask(&backend, &wrong).await.unwrap();
        assert_eq!(result["error"]["kind"], "schema", "{result}");
    }

    #[tokio::test]
    async fn isolated_sdk_exact_literal_prompts_ordered_failures_and_bounds() {
        let Some((_dir, mut backend, auth)) = fixture() else {
            return;
        };
        for kind in ["missing", "expired", "api_key"] {
            fs::write(&auth, kind).unwrap();
            let no_login = ask(&backend, &json!({"prompt":"test"})).await.unwrap();
            assert!(no_login["error"]["message"]
                .as_str()
                .unwrap()
                .contains("login"));
        }
        fs::write(&auth, "oauth").unwrap();
        for prompt in ["/skill:demo @input", "!echo hello", " --help\n  more"] {
            let result = ask(&backend, &json!({"prompt":prompt})).await.unwrap();
            assert_eq!(result["value"], prompt, "{result}");
            assert_eq!(result["model"], DEFAULT_MODEL);
            assert_eq!(result["usage"]["thinkingTokens"], 2);
        }
        let bad = ask(
            &backend,
            &json!({"model":"openai-codex/gpt-6-lu", "prompt":"test"}),
        )
        .await
        .unwrap();
        assert!(bad["error"]["message"]
            .as_str()
            .unwrap()
            .contains("unknown built-in"));
        let args = json!({
            "driver": "pi", "prompt": "do",
            "items": ["slow", "fail", "refresh", "exit", "trailing", "length", "ok"]
        });
        let result = map(&backend, &args).await.unwrap();
        assert!(!result.to_string().contains("sensitive"));
        assert_eq!(result["succeeded"], 2, "{result}");
        let rows = &result["results"];
        assert_eq!(rows[0]["value"], "do\n\n<input>\nslow\n</input>");
        assert_eq!(rows[6]["value"], "do\n\n<input>\nok\n</input>");
        for (index, kind) in [
            (1, "status"),
            (2, "status"),
            (3, "protocol"),
            (4, "protocol"),
            (5, "status"),
        ] {
            assert_eq!(rows[index]["error"]["kind"], kind);
        }
        assert!(rows[2]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("login"));
        let replies = map(
            &backend,
            &json!({
                "prompt":"do",
                "items":["final", "commentary", "fallback", "tool", "error", "model", "provider"]
            }),
        )
        .await
        .unwrap();
        assert!(!replies.to_string().contains("sensitive"));
        assert_eq!(replies["succeeded"], 1);
        assert_eq!(
            replies["results"][0]["value"],
            "do\n\n<input>\nfinal\n</input>"
        );
        for row in &replies["results"].as_array().unwrap()[1..] {
            assert_eq!(row["error"]["kind"], "status");
            assert!(row["value"].is_null());
        }
        let args = json!({"prompt":"x".repeat(4096)});
        backend.max_reply_bytes_override = Some(1024);
        assert_eq!(ask(&backend, &args).await.unwrap()["error"]["kind"], "size");
        backend.max_stdout_override = Some(1024);
        assert_eq!(ask(&backend, &args).await.unwrap()["error"]["kind"], "io");
        backend.timeout_override = Some(Duration::from_millis(5));
        assert_eq!(
            ask(&backend, &json!({"prompt":"do","input":"slow"}))
                .await
                .unwrap()["error"]["kind"],
            "timeout"
        );
    }

    #[tokio::test]
    async fn pi_quota_error_fails_over_once_to_configured_agy_backup() {
        let Some((dir, mut backend, auth)) = fixture() else {
            return;
        };
        fs::write(&auth, "oauth").unwrap();
        let fake_agy = dir.path().join("fake-agy");
        let py = if Path::new("/usr/bin/python3").is_file() {
            "#!/usr/bin/python3"
        } else {
            "#!/usr/bin/env python3"
        };
        fs::write(
            &fake_agy,
            format!(
                "{py}\nimport json, sys\n_ = sys.stdin.readline()\nprint(json.dumps({{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"agy-backup-ok\"}}}}))\n"
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o700)).unwrap();
        }
        backend.agy_binary = fake_agy.into_os_string();
        backend.fallback = Some((LlmDriver::Agy, "backup-agy".into()));

        for trigger in ["quota", "quota_throw", "quota_str_throw"] {
            let reply = ask(&backend, &json!({"prompt": "do", "input": trigger}))
                .await
                .unwrap();
            assert_eq!(reply["ok"], true, "{trigger}: {reply}");
            assert_eq!(reply["driver"], "agy");
            assert_eq!(reply["model"], "backup-agy");
            assert_eq!(reply["failover"], true);
            assert_eq!(
                reply["fallbackFrom"],
                json!({"driver": "pi", "model": DEFAULT_MODEL})
            );
            assert_eq!(reply["value"], "agy-backup-ok");
        }

        // Non-quota Pi errors (including 4290 boundary check) must NOT trigger failover.
        for non_quota_case in ["error", "error_4290"] {
            let non_quota = ask(&backend, &json!({"prompt": "do", "input": non_quota_case}))
                .await
                .unwrap();
            assert_eq!(non_quota["ok"], false, "{non_quota_case}: {non_quota}");
            assert_eq!(non_quota["driver"], "pi");
            assert!(non_quota.get("failover").is_none());
        }
    }
}
