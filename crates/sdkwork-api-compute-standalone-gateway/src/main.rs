use sdkwork_api_compute_assembly::assemble_api_router;
use sdkwork_api_compute_standalone_gateway::{build_router, run_database_migrate_only};
use tokio::signal;

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    init_tracing();
    if matches!(std::env::args().nth(1).as_deref(), Some("db-migrate")) {
        run_database_migrate_only()
            .await
            .map_err(std::io::Error::other)?;
        return Ok(());
    }
    let bind_address = std::env::var("SDKWORK_COMPUTE_APPLICATION_PUBLIC_INGRESS_BIND")
        .unwrap_or_else(|_| "127.0.0.1:3910".to_owned());
    let assembly = assemble_api_router().await.map_err(std::io::Error::other)?;
    let app = build_router(assembly)
        .await
        .map_err(std::io::Error::other)?;
    let listener = tokio::net::TcpListener::bind(&bind_address).await?;
    tracing::info!(%bind_address, "sdkwork-api-compute-standalone-gateway listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async { signal::ctrl_c().await };
    #[cfg(unix)]
    let terminate = async {
        match signal::unix::signal(signal::unix::SignalKind::terminate()) {
            Ok(mut stream) => {
                stream.recv().await;
                Ok(())
            }
            Err(error) => Err(error),
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<Result<(), std::io::Error>>();
    tokio::select! {
        result = ctrl_c => {
            if let Err(error) = result {
                tracing::warn!(%error, "failed to receive Ctrl+C shutdown signal");
            }
        },
        result = terminate => {
            if let Err(error) = result {
                tracing::warn!(%error, "failed to receive SIGTERM shutdown signal");
            }
        },
    }
}
