use anyhow::{Context, Result};
use hookrelay::{App, config::Config, server, worker};
use std::path::PathBuf;
use tokio::{net::TcpListener, sync::watch};
use tracing::info;

async fn stop_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("обработчик SIGTERM");
        tokio::select! { _ = ctrl_c => {}, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    let _ = ctrl_c.await;
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_target(false).init();
    let path = std::env::args_os().nth(1).map_or_else(|| PathBuf::from("hookrelay.toml"), PathBuf::from);
    let app = App::new(Config::load(&path)?)?;
    let listener = TcpListener::bind(app.config.listen).await.with_context(|| format!("не удалось занять {}", app.config.listen))?;
    info!("слушаю http://{}", listener.local_addr()?);

    let (stop, stopped) = watch::channel(false);
    let mut delivery = tokio::spawn(worker::run(app.clone(), stopped.clone()));
    let mut until = stopped;
    let server = axum::serve(listener, server::router(app)).with_graceful_shutdown(async move {
        let _ = until.wait_for(|stop| *stop).await;
    });
    let mut server = tokio::spawn(server.into_future());

    // Если одна половина упала, вторая бесполезна: останавливаемся, пусть перезапустит systemd или Docker.
    let early = tokio::select! {
        _ = stop_signal() => None,
        r = &mut delivery => Some(r?.context("доставка остановилась")),
        r = &mut server => Some(r?.context("сервер остановился")),
    };
    info!("останавливаюсь, жду начатые отправки");
    stop.send_replace(true);
    match early {
        Some(result) => result,
        None => {
            delivery.await??;
            Ok(server.await??)
        }
    }
}
