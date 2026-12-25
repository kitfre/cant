//! Offline reference from the same complete binding plans as built-in discovery.
use crate::guest;
use cant_host::capabilities::register_builtin_capabilities;
use cant_host::capability::CapabilityCatalog;
use cant_host::config::GuestId;
use serde::Serialize;
use std::fmt::Write;

#[derive(Serialize)]
struct Catalog {
    guests: Vec<Guest>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Guest {
    id: &'static str,
    name: &'static str,
    program_format: &'static str,
    bindings: Vec<Binding>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Binding {
    api_path: String,
    tool_name: String,
    binding: String,
    callable: String,
    signature: String,
    description: String,
}

pub(super) fn catalog(language: Option<GuestId>, markdown: bool) -> Result<String, String> {
    let builtins = CapabilityCatalog::new();
    register_builtin_capabilities(&builtins);
    let mut guests = Vec::new();
    for id in GuestId::ALL {
        if language.is_some_and(|selected| id != selected) {
            continue;
        }
        let lang = id.language();
        let plan = guest::project(id, builtins.metas());
        let mut bindings: Vec<_> = plan
            .discovery()
            .into_iter()
            .map(|entry| Binding {
                api_path: entry.meta.public_name(),
                tool_name: entry.meta.tool_name.clone(),
                binding: entry.name.to_owned(),
                callable: id.callable(entry.name),
                signature: entry.signature,
                description: entry.meta.description.clone(),
            })
            .collect();
        bindings.sort_by(|a, b| a.binding.cmp(&b.binding));
        guests.push(Guest {
            id: lang.id,
            name: lang.name,
            program_format: lang.program_format,
            bindings,
        });
    }
    if markdown {
        Ok(reference(&guests))
    } else {
        serde_json::to_string_pretty(&Catalog { guests }).map_err(|e| e.to_string())
    }
}

fn reference(guests: &[Guest]) -> String {
    let mut out = String::from(
        "# Cant built-ins\n\nOffline reference only. Use live discovery for enabled calls and client extensions.\n",
    );
    for guest in guests {
        writeln!(out, "\n## {} (`{}`)\n", guest.name, guest.id).unwrap();
        for call in &guest.bindings {
            writeln!(
                out,
                "### `{}`\n\n`{}`\n\n{}\n\nAPI path: `{}` · Tool: `{}`\n",
                call.callable, call.signature, call.description, call.api_path, call.tool_name
            )
            .unwrap();
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn catalog_lists_every_guest_and_filters_without_changing_its_projection() {
        let json = |id| serde_json::from_str::<Value>(&catalog(id, false).unwrap()).unwrap();
        let all = json(None);
        let guests = all["guests"].as_array().unwrap();
        assert_eq!(guests.len(), GuestId::ALL.len());
        for (guest, id) in guests.iter().zip(GuestId::ALL) {
            assert_eq!(guest["id"], id.as_str());
            assert_eq!(guest["name"], id.language().name);
            assert_eq!(guest["programFormat"], id.language().program_format);
            let selected = json(Some(id));
            assert_eq!(
                selected["guests"].as_array().unwrap(),
                std::slice::from_ref(guest)
            );
            let run = guest["bindings"]
                .as_array()
                .unwrap()
                .iter()
                .find(|b| b["apiPath"] == "system.exec")
                .unwrap();
            if id == GuestId::Monty {
                assert_eq!(run["binding"], "system.run");
            }
            let callable = id.callable(run["binding"].as_str().unwrap());
            assert_eq!(run["callable"], callable);
            let docs = catalog(Some(id), true).unwrap();
            assert!(docs.contains(&format!("### `{callable}`")));
            assert!(docs.contains(run["signature"].as_str().unwrap()));
            assert!(docs.contains(run["description"].as_str().unwrap()));
        }
    }
}
