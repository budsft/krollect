use krollect::{Settings, run};

mod healthcheck;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut args = std::env::args_os().skip(1);
    if args.next().is_some_and(|arg| arg == "healthcheck") {
        let result = if args.next().is_some() {
            Err("healthcheck does not accept arguments".to_owned())
        } else {
            healthcheck::run().await
        };
        if let Err(error) = result {
            eprintln!("healthcheck failed: {error}");
            std::process::exit(1);
        }
        return Ok(());
    }
    run(Settings::from_env().map_err(std::io::Error::other)?).await
}
