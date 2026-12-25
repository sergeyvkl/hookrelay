use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, Row, params};
use std::{path::Path, sync::Arc, sync::Mutex, time::Duration, time::SystemTime, time::UNIX_EPOCH};

/// Все обращения к базе идут через одно соединение: SQLite всё равно пишет по одному.
#[derive(Clone)]
pub struct Store(Arc<Mutex<Connection>>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Pending,
    Sending,
    Delivered,
    Dead,
}

impl Status {
    pub const ALL: [Status; 4] = [Status::Pending, Status::Sending, Status::Delivered, Status::Dead];
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Pending => "pending",
            Status::Sending => "sending",
            Status::Delivered => "delivered",
            Status::Dead => "dead",
        }
    }
}

pub struct NewEvent {
    pub source: String,
    pub external_id: Option<String>,
    pub content_type: Option<String>,
    pub signature: Option<String>,
    pub body: Vec<u8>,
}

#[derive(Debug)]
pub struct Job {
    pub id: i64,
    pub source: String,
    pub content_type: Option<String>,
    pub signature: Option<String>,
    pub body: Vec<u8>,
    /// Номер текущей попытки, с единицы.
    pub attempt: u32,
}

#[derive(Debug)]
pub struct EventInfo {
    pub id: i64,
    pub source: String,
    pub external_id: Option<String>,
    pub status: String,
    pub attempts: u32,
    pub size: i64,
    pub created_at: i64,
    pub next_at: i64,
    pub last_error: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Accepted {
    New(i64),
    Duplicate(i64),
}

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        // FULL: ответ 202 означает, что событие переживёт и отключение питания.
        db.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA fullfsync = ON; -- macOS: без этого fsync не сбрасывает кэш диска
             CREATE TABLE IF NOT EXISTS events (
                 id           INTEGER PRIMARY KEY AUTOINCREMENT,
                 source       TEXT NOT NULL,
                 external_id  TEXT,
                 content_type TEXT,
                 signature    TEXT,
                 body         BLOB NOT NULL,
                 status       TEXT NOT NULL DEFAULT 'pending',
                 attempts     INTEGER NOT NULL DEFAULT 0,
                 next_at      INTEGER NOT NULL,
                 created_at   INTEGER NOT NULL,
                 last_error   TEXT
             );
             CREATE UNIQUE INDEX IF NOT EXISTS events_external ON events (source, external_id) WHERE external_id IS NOT NULL;
             CREATE INDEX IF NOT EXISTS events_due ON events (status, next_at);
             -- Процесс остановился посреди отправки: исход неизвестен, отправляем ещё раз.
             UPDATE events SET status = 'pending' WHERE status = 'sending';",
        )?;
        Ok(Self(Arc::new(Mutex::new(db))))
    }

    /// Запись на диск не должна занимать потоки, которые обслуживают сеть.
    async fn run<T: Send + 'static>(&self, f: impl FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static) -> Result<T> {
        let db = self.0.clone();
        let result = tokio::task::spawn_blocking(move || f(&mut db.lock().unwrap_or_else(|e| e.into_inner()))).await?;
        Ok(result?)
    }

    pub async fn add(&self, e: NewEvent) -> Result<Accepted> {
        self.run(move |db| {
            let id = db
                .query_row(
                    "INSERT INTO events (source, external_id, content_type, signature, body, next_at, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6) ON CONFLICT DO NOTHING RETURNING id",
                    params![e.source, e.external_id, e.content_type, e.signature, e.body, now_ms()],
                    |r| r.get(0),
                )
                .optional()?;
            match id {
                Some(id) => Ok(Accepted::New(id)),
                None => db
                    .query_row("SELECT id FROM events WHERE source = ?1 AND external_id = ?2", params![e.source, e.external_id], |r| r.get(0))
                    .map(Accepted::Duplicate),
            }
        })
        .await
    }

    /// Берёт события, которым пора, и помечает их отправляемыми.
    pub async fn claim(&self, limit: usize) -> Result<Vec<Job>> {
        self.run(move |db| {
            let mut query = db.prepare_cached(
                "UPDATE events SET status = 'sending', attempts = attempts + 1
                 WHERE id IN (SELECT id FROM events WHERE status = 'pending' AND next_at <= ?1 ORDER BY next_at, id LIMIT ?2)
                 RETURNING id, source, content_type, signature, body, attempts",
            )?;
            let jobs = query.query_map(params![now_ms(), limit as i64], |r| {
                Ok(Job { id: r.get(0)?, source: r.get(1)?, content_type: r.get(2)?, signature: r.get(3)?, body: r.get(4)?, attempt: r.get(5)? })
            })?;
            jobs.collect()
        })
        .await
    }

    pub async fn finish(&self, id: i64, status: Status, retry_in: Duration, error: Option<String>) -> Result<()> {
        self.run(move |db| {
            db.execute(
                "UPDATE events SET status = ?2, next_at = ?3, last_error = ?4 WHERE id = ?1",
                params![id, status.as_str(), now_ms().saturating_add(retry_in.as_millis() as i64), error],
            )
            .map(|_| ())
        })
        .await
    }

    /// Через сколько наступит следующая отправка.
    pub async fn next_due(&self) -> Result<Option<Duration>> {
        let at: Option<i64> = self.run(|db| db.query_row("SELECT min(next_at) FROM events WHERE status = 'pending'", [], |r| r.get(0))).await?;
        Ok(at.map(|at| Duration::from_millis((at - now_ms()).max(0) as u64)))
    }

    /// Отправить заново с нулевым счётчиком. false — события нет или оно отправляется прямо сейчас.
    pub async fn retry(&self, id: i64) -> Result<bool> {
        self.run(move |db| {
            db.execute("UPDATE events SET status = 'pending', attempts = 0, next_at = ?2 WHERE id = ?1 AND status <> 'sending'", params![id, now_ms()])
                .map(|n| n > 0)
        })
        .await
    }

    pub async fn purge_delivered(&self, older_than: Duration) -> Result<usize> {
        let before = now_ms() - older_than.as_millis() as i64;
        self.run(move |db| db.execute("DELETE FROM events WHERE status = 'delivered' AND created_at < ?1", [before])).await
    }

    pub async fn recent(&self, limit: usize) -> Result<Vec<EventInfo>> {
        self.run(move |db| {
            let read = |r: &Row| {
                Ok(EventInfo {
                    id: r.get(0)?,
                    source: r.get(1)?,
                    external_id: r.get(2)?,
                    status: r.get(3)?,
                    attempts: r.get(4)?,
                    size: r.get(5)?,
                    created_at: r.get(6)?,
                    next_at: r.get(7)?,
                    last_error: r.get(8)?,
                })
            };
            db.prepare_cached(
                "SELECT id, source, external_id, status, attempts, length(body), created_at, next_at, last_error
                 FROM events ORDER BY id DESC LIMIT ?1",
            )?
            .query_map([limit as i64], read)?
            .collect()
        })
        .await
    }

    pub async fn counts(&self) -> Result<[(Status, i64); 4]> {
        self.run(|db| {
            let mut counts = Status::ALL.map(|s| (s, 0));
            for (status, n) in &mut counts {
                *n = db.query_row("SELECT count(*) FROM events WHERE status = ?1", [status.as_str()], |r| r.get(0))?;
            }
            Ok(counts)
        })
        .await
    }
}
