use hexgate_plugin_sources::{SourceKind, run_source_main};

#[tokio::main]
async fn main() {
    run_source_main(SourceKind::Hdhaven).await;
}
