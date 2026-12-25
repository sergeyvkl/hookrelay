use crate::{App, store::Job, store::Status};
use std::time::{Duration, Instant};
use tokio::{sync::watch, task::JoinSet};
use tracing::{error, info, warn};

const HOUR: Duration = Duration::from_secs(3600);

/// Доставляет события, пока `stop` не станет true. Начатые отправки дожидаются конца.
pub async fn run(app: App, mut stop: watch::Receiver<bool>) -> anyhow::Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(app.config.delivery.timeout_ms))
        // Перенаправление превратило бы POST в GET, и событие потерялось бы с ответом 200.
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(concat!("hookrelay/", env!("CARGO_PKG_VERSION")))
        .build()?;
    let mut sending = JoinSet::new();
    let mut purged: Option<Instant> = None;

    while !*stop.borrow() {
        if purged.is_none_or(|at| at.elapsed() > HOUR) {
            purged = Some(Instant::now());
            if let Err(e) = app.store.purge_delivered(HOUR * 24 * app.config.delivery.keep_days).await {
                error!("очистка старых событий: {e:#}");
            }
        }
        while sending.try_join_next().is_some() {}
        let free = app.config.delivery.parallel.saturating_sub(sending.len());
        let jobs = if free == 0 { Ok(Vec::new()) } else { app.store.claim(free).await };
        let pause = match jobs {
            Ok(jobs) if !jobs.is_empty() => {
                for job in jobs {
                    sending.spawn(deliver(app.clone(), client.clone(), job));
                }
                continue;
            }
            Ok(_) if free == 0 => HOUR, // разбудит освободившееся место
            Ok(_) => app.store.next_due().await.ok().flatten().unwrap_or(HOUR).min(HOUR),
            Err(e) => {
                error!("чтение очереди: {e:#}");
                Duration::from_secs(1)
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(pause) => {}
            _ = app.wake.notified() => {}
            Some(_) = sending.join_next(), if !sending.is_empty() => {}
            _ = stop.changed() => {}
        }
    }
    while sending.join_next().await.is_some() {}
    Ok(())
}

async fn deliver(app: App, client: reqwest::Client, job: Job) {
    let settings = &app.config.delivery;
    let (id, attempt) = (job.id, job.attempt);
    let (status, retry_in, error) = match send(&app, client, job).await {
        Ok(()) => {
            info!(id, attempt, "доставлено");
            (Status::Delivered, Duration::ZERO, None)
        }
        Err(e) if attempt >= settings.max_attempts => {
            warn!(id, attempt, "попытки кончились: {e}");
            (Status::Dead, Duration::ZERO, Some(e))
        }
        Err(e) => {
            let pause = settings.backoff(attempt);
            warn!(id, attempt, "не доставлено, повтор через {pause:?}: {e}");
            (Status::Pending, pause, Some(e))
        }
    };
    // Если не записать исход, событие осталось бы «отправляемым» до перезапуска.
    while let Err(e) = app.store.finish(id, status, retry_in, error.clone()).await {
        error!(id, "исход не записан: {e:#}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn send(app: &App, client: reqwest::Client, job: Job) -> Result<(), String> {
    let source = app.config.sources.get(&job.source).ok_or("источник убран из настроек")?;
    let mut request = client
        .post(&source.target)
        // По этому номеру получатель отличает повтор от нового события.
        .header("x-hookrelay-id", job.id)
        .header("x-hookrelay-attempt", job.attempt);
    if let Some(value) = job.content_type {
        request = request.header("content-type", value);
    }
    if let Some(value) = job.signature {
        request = request.header(&source.signature_header, value);
    }
    let response = request.body(job.body).send().await.map_err(|e| {
        let kind = if e.is_timeout() {
            "получатель не ответил вовремя"
        } else if e.is_connect() {
            "нет соединения с получателем"
        } else {
            "ошибка отправки"
        };
        // Адрес может содержать токен, поэтому в журнал он не попадает.
        format!("{kind}: {}", e.without_url())
    })?;
    if response.status().is_success() { Ok(()) } else { Err(format!("получатель ответил {}", response.status())) }
}
