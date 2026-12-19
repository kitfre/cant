//! One isolated Node child per turn. Resolve the installed Pi SDK, never an agent
//! session, a workspace module or a CLI model pattern (which may match fuzzily).
use super::{child_env, path_flag, Reply, StreamReadError, TurnError, Usage};
use serde::Deserialize;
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
#[derive(Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum Response {
    Ok { text: String, usage: Option<Usage> },
    Model,
    Auth,
    Length,
    Failed,
}

pub(super) fn finish(
    bytes: &[u8],
    status: ExitStatus,
    usage: &mut Option<Usage>,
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
        } => {
            *usage = tokens;
            Ok(Reply::Text(text.trim_end().to_owned()))
        }
        Response::Model => Err(TurnError::PiStatus("unknown built-in provider/model")),
        Response::Auth => Err(TurnError::PiStatus(
            "a current Pi OAuth login is required; refresh it in Pi",
        )),
        Response::Length => Err(TurnError::PiStatus("response was truncated")),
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
        const catalog = Object.freeze({provider:'openai-codex',id:'gpt-6-luna',compat});
        return {
            getModel: () => catalog,
            async completeSimple(model, ctx) {
                assert.equal(catalog.compat.allowedFallbackModels.length,1);
                assert(!model.compat.allowedFallbackModels?.length);
                assert(model.compat.retain);
                assert.equal((await credentials.read(model.provider)).type,'oauth');
                assert.equal(ctx.messages.length,1);
                assert.equal(ctx.messages[0].role,'user');
                assert(!ctx.tools);
                const text = ctx.messages[0].content;
                assert(!process.argv.includes(text));
                const item = text.split('\n').at(-2);
                if (item === 'slow') await new Promise(r=>setTimeout(r,100));
                if (item === 'fail') throw new Error('sensitive');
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
                    errorMessage:item === 'error' ? 'sensitive' : undefined,
                    stopReason:item === 'length' ? 'length' : 'stop', content,
                    usage:{input:11, output:7, reasoning:2, cacheRead:3, totalTokens:21}};
            },
        };
    }
}
"#;

    #[tokio::test]
    async fn isolated_sdk_exact_literal_prompts_ordered_failures_and_bounds() {
        let Some(node) = on_path("node").filter(|node| {
            std::process::Command::new(node)
                .env_clear()
                .args(["--permission", "--version"])
                .output()
                .is_ok_and(|r| r.status.success())
        }) else {
            eprintln!("skipping Pi SDK fixture: requires Node with --permission");
            return;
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
        let mut backend = Backend::from_config(&LlmConfig {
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
}
