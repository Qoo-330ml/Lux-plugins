//! `org.lux.payment-economy` (`apiVersion: 3`, `lux-uds.v1`) official plugin binary.
//!
//! Supports two modes:
//! 1. Runtime (`--socket <path> --state-dir <dir> [--host-socket <path>]`):
//!    - `/v1/*` unified Lux UDS RPC (`plugin.*`, `quota.{reserve,commit,refund,balance}`)
//!    - `/ui/*` 3-domain UI (`/admin`, `/admin/user`, `/portal`, `/public/pay`)
//!    - `/webhook/*` public payment webhooks (`/xorpay`, `/epay`)
//!    - Background reconciliation & grace-period expiry sweeper
//! 2. One-shot migration CLI:
//!    `lux-plugin-payment-economy import-legacy --hexgate-db <path> [--legacy-config <path>] --state-dir <dir>`

use std::{path::PathBuf, sync::Arc, time::Duration};

use luxd::{
    application::payment_economy::{
        PaymentEconomyService,
        host_client::UdsHostGateway,
        legacy_import::import_legacy,
        ui::build_ui_router,
        webhook::build_webhook_router,
    },
    plugin_sdk::{HostRpcClient, UdsCliArgs, serve_uds_rpc_with_ui_and_webhook},
};

fn parse_import_legacy_args(args: &[String]) -> Result<(PathBuf, Option<PathBuf>, PathBuf), String> {
    let mut hexgate_db: Option<PathBuf> = None;
    let mut legacy_config: Option<PathBuf> = None;
    let mut state_dir: Option<PathBuf> = None;
    let mut i = 2;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "--hexgate-db" => {
                i += 1;
                hexgate_db = args.get(i).map(PathBuf::from);
            }
            "--legacy-config" => {
                i += 1;
                legacy_config = args.get(i).map(PathBuf::from);
            }
            "--state-dir" => {
                i += 1;
                state_dir = args.get(i).map(PathBuf::from);
            }
            other if other.starts_with("--hexgate-db=") => {
                hexgate_db = Some(PathBuf::from(other.trim_start_matches("--hexgate-db=")));
            }
            other if other.starts_with("--legacy-config=") => {
                legacy_config = Some(PathBuf::from(other.trim_start_matches("--legacy-config=")));
            }
            other if other.starts_with("--state-dir=") => {
                state_dir = Some(PathBuf::from(other.trim_start_matches("--state-dir=")));
            }
            other => return Err(format!("未知参数: {other}")),
        }
        i += 1;
    }
    let db = hexgate_db.ok_or_else(|| "缺少必填参数 --hexgate-db <path>".to_owned())?;
    let dir = state_dir.ok_or_else(|| "缺少必填参数 --state-dir <dir>".to_owned())?;
    Ok((db, legacy_config, dir))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let raw_args: Vec<String> = std::env::args().collect();
    if raw_args.get(1).map(String::as_str) == Some("import-legacy") {
        let (hexgate_db, legacy_config, state_dir) = parse_import_legacy_args(&raw_args)?;
        let summary = import_legacy(&hexgate_db, legacy_config.as_deref(), &state_dir).await?;
        println!("{}", serde_json::to_string_pretty(&summary)?);
        return Ok(());
    }

    let Some(uds_args) = UdsCliArgs::from_env()? else {
        return Err(
            "org.lux.payment-economy requires Lux apiVersion 3 uds-http transport (--socket) or `import-legacy` subcommand"
                .into(),
        );
    };

    let host_rpc = HostRpcClient::from_args(&uds_args)?;
    let host_gateway = Arc::new(UdsHostGateway::new(host_rpc));
    let service = Arc::new(PaymentEconomyService::new(uds_args.state_dir.clone(), host_gateway).await?);

    let config_path = std::env::var_os("LUX_PLUGIN_CONFIG_PATH").map(PathBuf::from);
    service.sync_from_host_config_file(config_path.as_deref());

    let maint_service = Arc::clone(&service);
    let sweeper = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        interval.tick().await;
        loop {
            interval.tick().await;
            maint_service.run_maintenance_tick().await;
        }
    });

    let ui_router = build_ui_router(Arc::clone(&service));
    let webhook_router = build_webhook_router(Arc::clone(&service));
    let rpc_service = Arc::clone(&service);

    let serve_result = serve_uds_rpc_with_ui_and_webhook(
        uds_args,
        move |req| {
            let svc = Arc::clone(&rpc_service);
            async move { svc.handle_rpc(req).await }
        },
        ui_router,
        webhook_router,
    )
    .await;

    sweeper.abort();
    serve_result?;
    Ok(())
}
