use hexgate_plugin_drivers::{StorageDriverKind, run_driver_main};

#[tokio::main]
async fn main() {
    run_driver_main(StorageDriverKind::OpenList).await;
}
