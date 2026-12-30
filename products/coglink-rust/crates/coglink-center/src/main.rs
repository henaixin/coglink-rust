use coglink_config::RuntimeConfig;
use coglink_protocol::ServiceIdentity;

fn main() {
    let config = RuntimeConfig::default();
    let identity = ServiceIdentity::new("coglink-center");
    println!("{} ready for {}", identity.name, config.environment);
}
