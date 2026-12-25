//! Graceful shutdown on SIGTERM and SIGINT, shared by every server binary.
//!
//! A container's PID 1 gets no default signal action, so without a handler
//! `docker stop` waits for its timeout and then sends SIGKILL. The servers
//! hand [`run_until_shutdown`] their serving future: on a signal it stops
//! accepting connections (the server's own graceful shutdown), lets in-flight
//! requests finish for at most the drain timeout, and then returns, so that
//! `main` ends and the runtime drops every background task.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// Default for `--shutdown-drain-secs`.
pub const DEFAULT_DRAIN_SECS: u64 = 5;

#[derive(clap::Args, Debug, Clone)]
pub struct ShutdownArgs {
    /// On SIGTERM or SIGINT, seconds to let in-flight requests finish before
    /// exiting anyway.
    #[arg(long, env = "SHUTDOWN_DRAIN_SECS", default_value_t = DEFAULT_DRAIN_SECS)]
    pub shutdown_drain_secs: u64,
}

impl ShutdownArgs {
    pub fn drain(&self) -> Duration {
        Duration::from_secs(self.shutdown_drain_secs)
    }
}

/// The drain timeout from `SHUTDOWN_DRAIN_SECS`, for binaries without flags.
pub fn drain_from_env() -> Duration {
    let secs = std::env::var("SHUTDOWN_DRAIN_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_DRAIN_SECS);
    Duration::from_secs(secs)
}

/// The future a server passes to its graceful-shutdown hook: it completes
/// once shutdown has begun.
pub type ShutdownFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Completes on SIGTERM or SIGINT.
pub async fn os_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
    let mut int = signal(SignalKind::interrupt()).expect("install SIGINT handler");
    tokio::select! {
        _ = term.recv() => tracing::info!("SIGTERM received, shutting down"),
        _ = int.recv() => tracing::info!("SIGINT received, shutting down"),
    }
}

/// Runs what the process is of no use without, for as long as it runs. Without
/// this a task that panics ends unnoticed, and the process seems healthy; it
/// ends here, so that it is started again.
pub fn spawn_vital<F>(name: &'static str, vital: F)
where
    F: Future + Send + 'static,
    F::Output: std::fmt::Debug + Send + 'static,
{
    let task = tokio::spawn(vital);
    tokio::spawn(async move {
        let ended = task.await;
        // The runtime ends with the process.
        if ended.as_ref().is_err_and(|e| e.is_cancelled()) {
            return;
        }
        tracing::error!("{name} has ended, and so does this process: {ended:?}");
        std::process::exit(1);
    });
}

/// Runs `serve`, which is given the future that completes when a signal
/// arrives and must stop accepting new work when it does.
pub async fn run_until_shutdown<F, Fut, E>(drain: Duration, serve: F) -> Result<(), E>
where
    F: FnOnce(ShutdownFuture) -> Fut,
    Fut: Future<Output = Result<(), E>>,
{
    run_until(os_signal(), drain, serve).await
}

/// [`run_until_shutdown`] with the signal given.
pub async fn run_until<S, F, Fut, E>(signal: S, drain: Duration, serve: F) -> Result<(), E>
where
    S: Future<Output = ()> + Send + 'static,
    F: FnOnce(ShutdownFuture) -> Fut,
    Fut: Future<Output = Result<(), E>>,
{
    let (tx, mut rx_drain) = tokio::sync::watch::channel(false);
    let mut rx_serve = tx.subscribe();
    tokio::spawn(async move {
        signal.await;
        let _ = tx.send(true);
    });
    let begin: ShutdownFuture = Box::pin(async move {
        let _ = rx_serve.wait_for(|v| *v).await;
    });
    let server = serve(begin);
    let deadline = async {
        let _ = rx_drain.wait_for(|v| *v).await;
        tokio::time::sleep(drain).await;
    };
    tokio::select! {
        r = server => r,
        _ = deadline => {
            tracing::warn!("drain timeout of {:?} elapsed, exiting with requests in flight", drain);
            Ok(())
        }
    }
}
