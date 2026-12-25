use cant_host::capabilities::register_builtin_capabilities;
use cant_host::capability::CapabilityCatalog;
use cant_host::config::GuestId;
use cant_host::executor::checkpoint_offers;
use cant_host::store::StateStore;
use cant_protocol::runner::checkpoint::Offer;
use std::path::Path;

async fn offers(guest: GuestId) -> Result<Vec<Offer>, String> {
    let provider = crate::guest::Package::current()?.pinned(guest)?;
    checkpoint_offers(provider.runner_command()?, provider.identity()).await
}

pub(super) async fn run(dir: &Path) -> Result<(), String> {
    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    let report = StateStore::check_checkpoint_snapshot(dir, &catalog, offers).await?;
    println!("{report}");
    Ok(())
}
