//! `org.lux.p115-void` (`apiVersion: 3`, `lux-uds.v1`) official plugin binary.
//!
//! Serves both:
//! - `/v1/*` unified Lux UDS RPC (`plugin.hello`, `plugin.health`, `plugin.config_changed`,
//!   `plugin.shutdown`, `strm.resolve`)
//! - `/ui/*` embedded 4-tab Admin Workbench SPA mounted via Lux's ADR-057 UI proxy

use std::{path::PathBuf, sync::Arc, time::Duration};

use luxd::{
    application::p115_void::{
        P115VoidService, host_client::UdsHostGateway, p115_client::P115Endpoints,
        ui::build_ui_router,
    },
    plugin_sdk::{HostRpcClient, UdsCliArgs, serve_uds_rpc_with_ui},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(uds_args) = UdsCliArgs::from_env()? else {
        return Err(
            "org.lux.p115-void requires Lux apiVersion 3 uds-http transport (--socket)".into(),
        );
    };

    let host_rpc = HostRpcClient::from_args(&uds_args)?;
    let host_gateway = Arc::new(UdsHostGateway::new(host_rpc));
    let service = Arc::new(P115VoidService::new(
        uds_args.state_dir.clone(),
        host_gateway,
        P115Endpoints::default(),
    )?);

    let config_path = std::env::var_os("LUX_PLUGIN_CONFIG_PATH").map(PathBuf::from);
    service
        .store()
        .sync_from_host_config_file(config_path.as_deref())
        .await;

    // Background sweeper for DelayedDelete temp files.
    let sweep_service = Arc::clone(&service);
    let sweeper = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        interval.tick().await;
        loop {
            interval.tick().await;
            let _ = sweep_service.resolver().sweep_expired_temp_files().await;
        }
    });

    let ui_router = build_ui_router(Arc::clone(&service));
    let rpc_service = Arc::clone(&service);
    let serve_result = serve_uds_rpc_with_ui(
        uds_args,
        move |req| {
            let svc = Arc::clone(&rpc_service);
            async move { svc.handle_rpc(req).await }
        },
        ui_router,
    )
    .await;

    sweeper.abort();
    serve_result?;
    Ok(())
}
