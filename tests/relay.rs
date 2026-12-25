//! Настоящий сервер, настоящая база и настоящий получатель на локальных портах.

use axum::{Router, body::Bytes, extract::State, http::HeaderMap, http::StatusCode, routing::post};
use hookrelay::{App, config::Config, server, store::NewEvent, store::Status, worker};
use reqwest::{Client, Response};
use std::{collections::VecDeque, path::Path, sync::Arc, sync::Mutex, time::Duration};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle, time::sleep, time::timeout};

const TOKEN: &str = "test-token-0123456789";

type Request = (HeaderMap, Vec<u8>);

/// Получатель: отвечает кодами из очереди, потом всегда 200.
#[derive(Clone, Default)]
struct Target {
    replies: Arc<Mutex<VecDeque<u16>>>,
    got: Arc<Mutex<Vec<Request>>>,
}

impl Target {
    async fn start(replies: &[u16]) -> (Self, String) {
        let target = Self { replies: Arc::new(Mutex::new(replies.iter().copied().collect())), ..Default::default() };
        let handler = |State(t): State<Target>, headers: HeaderMap, body: Bytes| async move {
            t.got.lock().unwrap().push((headers, body.into()));
            let code = t.replies.lock().unwrap().pop_front().unwrap_or(200);
            if code == 0 {
                sleep(Duration::from_secs(60)).await; // завис
            }
            (StatusCode::from_u16(code).unwrap(), [("location", "/elsewhere")])
        };
        let router = Router::new().route("/hook", post(handler)).with_state(target.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        tokio::spawn(axum::serve(listener, router).into_future());
        (target, url)
    }
    fn count(&self) -> usize {
        self.got.lock().unwrap().len()
    }
}

struct Relay {
    app: App,
    url: String,
    stop: watch::Sender<bool>,
    worker: JoinHandle<anyhow::Result<()>>,
}

impl Relay {
    async fn start(db: &Path, target: &str) -> Self {
        let text = format!(
            "database = '{}'\n[delivery]\ntimeout_ms = 300\nmax_attempts = 3\nretry_ms = 20\nparallel = 4\n\
             [sources.open]\ntarget = '{target}'\nid_header = 'x-event-id'\n\
             [sources.signed]\ntarget = '{target}'\nsecret_env = 'SECRET'",
            db.display()
        );
        let env = |name: &str| Some(if name == "SECRET" { "It's a Secret to Everybody" } else { TOKEN }.to_owned());
        let app = App::new(Config::parse(&text, env).unwrap()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(axum::serve(listener, server::router(app.clone())).into_future());
        let (stop, stopped) = watch::channel(false);
        let worker = tokio::spawn(worker::run(app.clone(), stopped));
        Self { app, url, stop, worker }
    }
    async fn post(&self, source: &str, headers: &[(&str, &str)], body: &'static str) -> Response {
        let mut request = Client::new().post(format!("{}/in/{source}", self.url)).body(body);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        request.send().await.unwrap()
    }
    async fn count(&self, status: Status) -> i64 {
        count(&self.app, status).await
    }
    async fn wait(&self, status: Status, n: i64) {
        let reached = async {
            while self.count(status).await != n {
                sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(Duration::from_secs(10), reached).await.unwrap_or_else(|_| panic!("не дождались {n} × {status:?}"));
    }
}

async fn count(app: &App, status: Status) -> i64 {
    app.store.counts().await.unwrap().into_iter().find(|(s, _)| *s == status).unwrap().1
}

fn db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    (dir, path)
}

#[tokio::test]
async fn delivers_body_and_headers_unchanged() {
    let (target, url) = Target::start(&[]).await;
    let (_dir, db) = db();
    let relay = Relay::start(&db, &url).await;
    let signature = "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17";
    let headers = [("content-type", "application/json"), ("x-hub-signature-256", signature)];
    assert_eq!(relay.post("signed", &headers, "Hello, World!").await.status(), 202);
    relay.wait(Status::Delivered, 1).await;
    let (headers, body) = target.got.lock().unwrap()[0].clone();
    assert_eq!(body, b"Hello, World!");
    assert_eq!((&headers["content-type"], &headers["x-hub-signature-256"]), (&"application/json".parse().unwrap(), &signature.parse().unwrap()));
    assert_eq!((&headers["x-hookrelay-id"], &headers["x-hookrelay-attempt"]), (&"1".parse().unwrap(), &"1".parse().unwrap()));
}

#[tokio::test]
async fn refuses_forged_unknown_and_huge() {
    let (target, url) = Target::start(&[]).await;
    let (_dir, db) = db();
    let relay = Relay::start(&db, &url).await;
    assert_eq!(relay.post("signed", &[], "Hello, World!").await.status(), 401);
    assert_eq!(relay.post("signed", &[("x-hub-signature-256", "sha256=00")], "Hello, World!").await.status(), 401);
    assert_eq!(relay.post("unknown", &[], "{}").await.status(), 404);
    let huge: &'static str = Box::leak("x".repeat(3 * 1024 * 1024).into_boxed_str());
    assert_eq!(relay.post("open", &[], huge).await.status(), 413);
    sleep(Duration::from_millis(50)).await;
    assert_eq!(target.count(), 0);
}

#[tokio::test]
async fn retries_errors_redirects_and_hangs() {
    let (target, url) = Target::start(&[500, 0]).await; // ошибка, зависание, успех
    let (_dir, db) = db();
    let relay = Relay::start(&db, &url).await;
    relay.post("open", &[], "{}").await;
    relay.wait(Status::Delivered, 1).await;
    assert_eq!(target.count(), 3);
    *target.replies.lock().unwrap() = [302, 302].into(); // перенаправление — не доставка
    relay.post("open", &[], "{}").await;
    relay.wait(Status::Delivered, 2).await;
    assert_eq!(target.count(), 6);
}

#[tokio::test]
async fn gives_up_and_can_be_retried_by_hand() {
    let (target, url) = Target::start(&[500, 500, 500]).await;
    let (_dir, db) = db();
    let relay = Relay::start(&db, &url).await;
    relay.post("open", &[("x-event-id", "<script>")], "{}").await;
    relay.wait(Status::Dead, 1).await;
    assert_eq!(target.count(), 3);

    let http = Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let retry = || http.post(format!("{}/events/1/retry", relay.url));
    assert_eq!(retry().send().await.unwrap().status(), 401);
    assert_eq!(retry().basic_auth("a", Some("wrong")).send().await.unwrap().status(), 401);
    assert_eq!(retry().basic_auth("a", Some(TOKEN)).header("sec-fetch-site", "cross-site").send().await.unwrap().status(), 403);
    assert_eq!(target.count(), 3);
    let page = http.get(&relay.url).basic_auth("a", Some(TOKEN)).send().await.unwrap().text().await.unwrap();
    assert!(page.contains("получатель ответил 500") && page.contains("&lt;script&gt;") && !page.contains("<script>"));

    assert_eq!(retry().basic_auth("a", Some(TOKEN)).send().await.unwrap().status(), 303);
    relay.wait(Status::Delivered, 1).await;
    assert_eq!(target.count(), 4);
}

#[tokio::test]
async fn sender_repeats_do_not_create_second_event() {
    let (target, url) = Target::start(&[]).await;
    let (_dir, db) = db();
    let relay = Relay::start(&db, &url).await;
    let mut ids = Vec::new();
    for id in ["a", "a", "b"] {
        let body = relay.post("open", &[("x-event-id", id)], "{}").await.text().await.unwrap();
        ids.push(serde_json::from_str::<serde_json::Value>(&body).unwrap());
    }
    assert_eq!((&ids[0]["id"], &ids[0]["duplicate"], &ids[1]["duplicate"]), (&ids[1]["id"], &0.into(), &1.into()));
    relay.wait(Status::Delivered, 2).await;
    assert_eq!(target.count(), 2);
}

#[tokio::test]
async fn restart_resumes_unfinished_events() {
    let (target, url) = Target::start(&[]).await;
    let (_dir, db) = db();
    {
        // Первый запуск «упал» посреди отправки: событие взято, исход не записан.
        let relay = Relay::start(&db, &url).await;
        relay.stop.send_replace(true);
        relay.worker.await.unwrap().unwrap();
        let event = NewEvent { source: "open".into(), external_id: None, content_type: None, signature: None, body: b"{}".into() };
        relay.app.store.add(event).await.unwrap();
        assert_eq!(relay.app.store.claim(10).await.unwrap().len(), 1);
        assert_eq!(count(&relay.app, Status::Sending).await, 1);
    }
    let relay = Relay::start(&db, &url).await;
    relay.wait(Status::Delivered, 1).await;
    assert_eq!(target.got.lock().unwrap()[0].0["x-hookrelay-attempt"], "2");
}

#[tokio::test]
async fn stop_waits_for_started_deliveries() {
    let (target, url) = Target::start(&[0]).await;
    let (_dir, db) = db();
    let relay = Relay::start(&db, &url).await;
    relay.post("open", &[], "{}").await;
    while target.count() == 0 {
        sleep(Duration::from_millis(5)).await;
    }
    relay.stop.send_replace(true);
    timeout(Duration::from_secs(5), relay.worker).await.unwrap().unwrap().unwrap();
    let counts = relay.app.store.counts().await.unwrap();
    assert_eq!(counts.map(|(_, n)| n), [1, 0, 0, 0]); // исход записан: ждёт повтора, а не «отправляется»
}

#[tokio::test]
async fn hundreds_of_events_arrive_exactly_once() {
    let (target, url) = Target::start(&[]).await;
    let (_dir, db) = db();
    let relay = Relay::start(&db, &url).await;
    for _ in 0..300 {
        assert_eq!(relay.post("open", &[], "{}").await.status(), 202);
    }
    relay.wait(Status::Delivered, 300).await;
    let mut ids: Vec<_> = target.got.lock().unwrap().iter().map(|(h, _)| h["x-hookrelay-id"].clone()).map(|v| v.to_str().unwrap().to_owned()).collect();
    ids.sort();
    ids.dedup();
    assert_eq!((ids.len(), target.count()), (300, 300));
}
