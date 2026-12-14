pub mod discovery;
pub mod files;
pub mod net;
pub mod output;
pub mod process;
pub mod workspace;
pub(crate) mod workspaces;

use crate::capability::CapabilityCatalog;

pub fn register_builtin_capabilities(catalog: &CapabilityCatalog) {
    files::register(catalog);
    process::register(catalog);
    output::register(catalog);
    workspace::register(catalog);
    workspaces::register(catalog);
    net::register(catalog);
    crate::jobs::register_job_capabilities(catalog);
    crate::comms::register_comms_capabilities(catalog);
    crate::sessions::register_session_capabilities(catalog);
    discovery::register(catalog);
}
