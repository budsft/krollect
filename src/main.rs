use krollect::{Settings, run};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run(Settings::from_env().map_err(std::io::Error::other)?).await
}
