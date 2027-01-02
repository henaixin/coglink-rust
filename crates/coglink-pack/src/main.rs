use std::{env, process};

use coglink_config::ConfigError;

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        process::exit(1);
    }
}

fn run() -> Result<(), ConfigError> {
    let mut arguments = env::args().skip(1);
    let command = arguments.next().unwrap_or_default();
    let component = arguments.next().unwrap_or_default();
    if command == "--help" || command == "-h" || command.is_empty() {
        eprintln!("usage: coglink-pack render <center|client|edge> | metadata");
        process::exit(2);
    }
    let config = env::var("CONFIG").map_err(|_| ConfigError::MissingSecret("CONFIG"))?;
    if command == "metadata" {
        let document = coglink_config::ConfigDocument::from_yaml(&config)?;
        println!(
            "{}\t{}\t{}\t{}\t{}",
            document.site.id,
            document.center.knowledge.embedding_model,
            document.center.knowledge.embedding_dim,
            document.center.knowledge.sqlite_vec_version,
            document.center.knowledge.embedding_model_revision
        );
        return Ok(());
    }
    if command != "render" || !matches!(component.as_str(), "center" | "client" | "edge") {
        eprintln!("usage: coglink-pack render <center|client|edge> | metadata");
        process::exit(2);
    }
    let edge_enroll = env::var("EDGE_ENROLL").ok();
    let ca_crt = env::var("CA_CRT").ok();
    let selected = match component.as_str() {
        "center" => coglink_pack::Component::Center,
        "client" => coglink_pack::Component::Client,
        "edge" => coglink_pack::Component::Edge,
        _ => unreachable!(),
    };
    let output =
        coglink_pack::render_config(&config, edge_enroll.as_deref(), ca_crt.as_deref(), selected)?;
    print!("{output}");
    Ok(())
}
