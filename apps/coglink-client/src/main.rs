use coglink_client::{ClientRuntime, ClientRuntimeConfig, McpServer};
use std::io::{self, BufReader};

#[tokio::main]
async fn main() {
    let config = match ClientRuntimeConfig::from_environment() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("coglink-client configuration error: {error}");
            return;
        }
    };
    let runtime = match ClientRuntime::new(config).await {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("coglink-client startup error: {error}");
            return;
        }
    };
    let mut server = McpServer::new(runtime);
    let stdin = io::stdin();
    let stdout = io::stdout();
    let _ = server
        .serve(BufReader::new(stdin.lock()), stdout.lock())
        .await;
}
