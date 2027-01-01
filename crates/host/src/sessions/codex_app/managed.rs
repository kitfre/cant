//! Process-local MCP registration for managed guest threads.
use serde_json::{json, Value};
use tokio::process::Command;

const ARGS: &[&str] = &["mcp", "--disable", "agents", "--driver", "codex"];
const ENV_VARS: &[&str] = &[
    "CANT_REPL_LAUNCH",
    "CANT_WORKER_SESSION_ID",
    "CANT_WORKER",
    "CANT_SOCKET",
    "CANT_REPL_GUEST",
    "CANT_MCP_CWD",
    "CANT_STRICT",
    "CANT_CONFIG",
];

pub(super) fn configure(cmd: &mut Command) -> Result<String, String> {
    let command = std::env::current_exe()
        .map_err(|e| format!("resolving managed Cant executable: {e}"))?
        .into_os_string()
        .into_string()
        .map_err(|_| "managed Cant executable path must be UTF-8")?;
    // Shadow only the plugin's server, not its hooks or the user's other MCPs.
    // A disabled server still requires a transport. Never put launch values in argv.
    cmd.args([
        "--strict-config",
        "-c",
        r#"mcp_servers.cant={enabled=false,command="false"}"#,
        "-c",
    ])
    .arg(registration(&command));
    Ok(command)
}

fn registration(command: &str) -> String {
    // JSON strings and arrays here are also TOML basic strings and arrays.
    format!(
        "mcp_servers.cant_managed={{enabled=true,command={},args={},env_vars={},required=true}}",
        json!(command),
        json!(ARGS),
        json!(ENV_VARS),
    )
}

// Codex merges -c tables with config files. In particular, a leftover 'env'
// entry overrides env_vars. Check the effective registration before either
// thread/start or thread/resume; never include the config in an error.
pub(super) fn verify(servers: &Value, command: &str) -> Result<(), String> {
    let managed = &servers["cant_managed"];
    if servers["cant"]["enabled"] != false
        || managed["enabled"] != true
        || managed["required"] != true
        || managed["command"] != command
        || managed["args"] != json!(ARGS)
        || managed["env_vars"] != json!(ENV_VARS)
        || !managed["env"].is_null()
        || !managed["cwd"].is_null()
        || managed
            .get("environment_id")
            .is_some_and(|id| id != "local")
    {
        return Err(
            "Codex managed Cant MCP registration is missing or conflicts with config".into(),
        );
    }
    for (name, server) in servers.as_object().ok_or("Missing Codex MCP servers")? {
        if name != "cant_managed" && server["enabled"] != false && forwards_launch(server) {
            return Err("Another Codex MCP server requests the managed Cant launch".into());
        }
    }
    Ok(())
}

fn forwards_launch(server: &Value) -> bool {
    const LAUNCH: &str = "CANT_REPL_LAUNCH";
    server["env_vars"]
        .as_array()
        .is_some_and(|vars| vars.iter().any(|v| v == LAUNCH || v["name"] == LAUNCH))
        || server["bearer_token_env_var"] == LAUNCH
        || server["env_http_headers"]
            .as_object()
            .is_some_and(|headers| headers.values().any(|v| v == LAUNCH))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verify_effective_registration_before_opening_a_thread() {
        let command = r#"/workspace/demo/a "quoted" path/cant"#;
        let config: Value = toml::from_str(&registration(command)).unwrap();
        let mut servers = config["mcp_servers"].clone();
        servers["cant"] = json!({"enabled": false});
        servers["other"] = json!({"env_vars": ["OTHER"]});
        verify(&servers, command).unwrap();
        for (field, value) in [
            ("command", json!("cant")),
            ("env", json!({"CANT_REPL_LAUNCH": "stale"})),
            ("environment_id", json!("remote")),
        ] {
            let mut conflict = servers.clone();
            conflict["cant_managed"][field] = value;
            assert!(verify(&conflict, command).is_err());
        }
        servers["other"]["env_vars"] = json!([{"name": "CANT_REPL_LAUNCH"}]);
        assert!(verify(&servers, command).is_err());
    }
}
