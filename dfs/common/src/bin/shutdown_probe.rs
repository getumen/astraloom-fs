//! Test fixture for `tests/shutdown.rs`: an HTTP server on the shutdown
//! helper, with a `/slow` route that takes 2 s. Prints its port.
//! `shutdown_probe [--no-handler]` ignores signals with the flag, which is how
//! the test shows it fails without the handler. With `--panics` a vital task
//! panics soon.

use axum::{routing::get, Router};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let no_handler = std::env::args().any(|a| a == "--no-handler");
    if std::env::args().any(|a| a == "--panics") {
        dfs_common::shutdown::spawn_vital("The probe", async {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            panic!("as the test wants");
        });
    }
    let app = Router::new().route(
        "/slow",
        get(|| async {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            "done"
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    println!("{}", listener.local_addr()?.port());
    if no_handler {
        axum::serve(listener, app).await?;
        return Ok(());
    }
    dfs_common::shutdown::run_until_shutdown(
        std::time::Duration::from_secs(5),
        |stop| async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(stop)
                .await
        },
    )
    .await?;
    Ok(())
}
