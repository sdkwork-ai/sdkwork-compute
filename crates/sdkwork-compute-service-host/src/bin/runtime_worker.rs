use sdkwork_compute_service::RuntimeOperationWorkerResult;
use sdkwork_compute_service_host::{
    bootstrap_compute_service_host_from_env, build_vm_runtime_worker,
};
use std::time::Duration;
use tokio::signal;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    init_tracing();
    let poll_interval = poll_interval_from_env()?;
    let host = bootstrap_compute_service_host_from_env().await?;
    let worker = build_vm_runtime_worker(&host).await?;
    tracing::info!("sdkwork-compute-runtime-worker started");

    tokio::select! {
        () = shutdown_signal() => {},
        () = run_worker(worker, poll_interval) => {},
    }
    tracing::info!("sdkwork-compute-runtime-worker stopped");
    Ok(())
}

async fn run_worker(
    worker: sdkwork_compute_service::RuntimeOperationWorker,
    poll_interval: Duration,
) {
    loop {
        match worker.run_once().await {
            Ok(RuntimeOperationWorkerResult::Idle) => tokio::time::sleep(poll_interval).await,
            Ok(result) => tracing::info!(?result, "Compute VM task completed"),
            Err(error) => {
                tracing::error!(%error, "Compute VM task worker iteration failed");
                tokio::time::sleep(poll_interval).await;
            }
        }
    }
}

fn poll_interval_from_env() -> Result<Duration, std::io::Error> {
    let value = std::env::var("SDKWORK_COMPUTE_RUNTIME_WORKER_POLL_INTERVAL_MS")
        .unwrap_or_else(|_| "250".to_owned());
    let millis = value.parse::<u64>().map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "SDKWORK_COMPUTE_RUNTIME_WORKER_POLL_INTERVAL_MS must be an integer",
        )
    })?;
    if !(10..=60_000).contains(&millis) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "SDKWORK_COMPUTE_RUNTIME_WORKER_POLL_INTERVAL_MS is outside the supported range",
        ));
    }
    Ok(Duration::from_millis(millis))
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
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
