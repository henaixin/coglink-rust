use coglink_client::{ClientRuntime, ClientRuntimeConfig, McpServer};
use std::io::{self, BufReader};

#[tokio::main]
async fn main() {
    let config_path = std::env::args()
        .skip(1)
        .collect::<Vec<_>>()
        .chunks(2)
        .find_map(|args| {
            (args.first().map(String::as_str) == Some("--config"))
                .then(|| args.get(1).cloned())
                .flatten()
        });
    if std::env::args().any(|argument| argument == "--config") && config_path.is_none() {
        eprintln!("coglink-client configuration error: --config requires a path");
        std::process::exit(2);
    }
    let config = match ClientRuntimeConfig::from_path_or_environment(config_path) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("coglink-client configuration error: {error}");
            std::process::exit(2);
        }
    };
    let runtime = match ClientRuntime::new(config).await {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("coglink-client startup error: {error}");
            std::process::exit(1);
        }
    };
    let mut server = McpServer::new(runtime);
    let stdin = io::stdin();
    let stdout = io::stdout();
    let _ = server
        .serve(BufReader::new(stdin.lock()), stdout.lock())
        .await;
}
