use crate::{App, store::Accepted, store::EventInfo, store::NewEvent, store::Status, store::now_ms};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
};
use base64::{Engine, prelude::BASE64_STANDARD};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::fmt::Write;
use subtle::ConstantTimeEq;
use tracing::error;

const MAX_BODY: usize = 2 * 1024 * 1024;

pub fn router(app: App) -> Router {
    let admin =
        Router::new().route("/", get(page)).route("/events/{id}/retry", post(retry)).route_layer(middleware::from_fn_with_state(app.clone(), admin_only));
    Router::new().route("/in/{source}", post(accept)).route("/health", get(health)).merge(admin).layer(DefaultBodyLimit::max(MAX_BODY)).with_state(app)
}

struct Failure(anyhow::Error);
impl<E: Into<anyhow::Error>> From<E> for Failure {
    fn from(e: E) -> Self {
        Self(e.into())
    }
}
impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        error!("{:#}", self.0);
        StatusCode::INTERNAL_SERVER_ERROR.into_response()
    }
}

fn header_text(headers: &HeaderMap, name: &str) -> Option<String> {
    headers.get(name)?.to_str().ok().map(str::to_owned)
}

/// Подпись вида `sha256=<hex>` (GitHub) или просто `<hex>`.
fn signature_ok(secret: &str, body: &[u8], signature: &str) -> bool {
    let hex = signature.strip_prefix("sha256=").unwrap_or(signature).as_bytes();
    if hex.len() != 64 || !hex.iter().all(u8::is_ascii_hexdigit) {
        return false;
    }
    let digit = |c: u8| (c as char).to_digit(16).unwrap_or(0) as u8;
    let given: Vec<u8> = hex.chunks(2).map(|p| digit(p[0]) << 4 | digit(p[1])).collect();
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC принимает ключ любой длины");
    mac.update(body);
    mac.verify_slice(&given).is_ok() // сравнение за постоянное время
}

async fn accept(State(app): State<App>, Path(name): Path<String>, headers: HeaderMap, body: Bytes) -> Result<Response, Failure> {
    let Some(source) = app.config.sources.get(&name) else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let signature = header_text(&headers, &source.signature_header);
    if let Some(secret) = &source.secret
        && !signature.as_deref().is_some_and(|s| signature_ok(secret, &body, s))
    {
        return Ok((StatusCode::UNAUTHORIZED, "подпись не совпала\n").into_response());
    }
    let external_id = source.id_header.as_ref().and_then(|h| header_text(&headers, h)).filter(|id| !id.is_empty());
    let event = NewEvent { source: name, external_id, content_type: header_text(&headers, "content-type"), signature, body: body.into() };
    let (id, duplicate) = match app.store.add(event).await? {
        Accepted::New(id) => (id, false),
        Accepted::Duplicate(id) => (id, true),
    };
    if !duplicate {
        app.wake.notify_one();
    }
    Ok((StatusCode::ACCEPTED, Json(std::collections::BTreeMap::from([("id", id), ("duplicate", duplicate.into())]))).into_response())
}

async fn health(State(app): State<App>) -> Result<&'static str, Failure> {
    app.store.next_due().await?;
    Ok("ok\n")
}

/// Вход по HTTP Basic: имя любое, пароль — HOOKRELAY_ADMIN_TOKEN.
async fn admin_only(State(app): State<App>, request: Request, next: Next) -> Response {
    let password = header_text(request.headers(), "authorization")
        .and_then(|h| BASE64_STANDARD.decode(h.strip_prefix("Basic ")?).ok())
        .and_then(|raw| Some(String::from_utf8(raw).ok()?.split_once(':')?.1.to_owned()));
    if !password.is_some_and(|p| p.as_bytes().ct_eq(app.config.admin_token.as_bytes()).into()) {
        return (StatusCode::UNAUTHORIZED, [(header::WWW_AUTHENTICATE, "Basic realm=\"hookrelay\"")]).into_response();
    }
    // Браузер прикладывает пароль и к формам с чужих сайтов.
    let site = header_text(request.headers(), "sec-fetch-site");
    if request.method() != "GET" && site.is_some_and(|s| s != "same-origin") {
        return StatusCode::FORBIDDEN.into_response();
    }
    next.run(request).await
}

async fn retry(State(app): State<App>, Path(id): Path<i64>) -> Result<Response, Failure> {
    if !app.store.retry(id).await? {
        return Ok((StatusCode::CONFLICT, "события нет или оно отправляется прямо сейчас\n").into_response());
    }
    app.wake.notify_one();
    Ok(Redirect::to("/").into_response())
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

fn span(ms: i64) -> String {
    match ms.max(0) / 1000 {
        s @ 0..60 => format!("{s} с"),
        s @ 60..3600 => format!("{} мин", s / 60),
        s @ 3600..86400 => format!("{} ч", s / 3600),
        s => format!("{} дн", s / 86400),
    }
}

fn label(status: &str) -> &'static str {
    match status {
        "pending" => "ждёт отправки",
        "sending" => "отправляется",
        "delivered" => "доставлено",
        _ => "не доставлено",
    }
}

fn row(e: &EventInfo, now: i64) -> String {
    let note = match (&e.last_error, e.status.as_str()) {
        (Some(error), "pending") => format!("{}. Повтор через {}", escape(error), span(e.next_at - now)),
        (Some(error), _) => escape(error),
        _ => String::new(),
    };
    let button = if e.status == "sending" {
        String::new()
    } else {
        format!("<form method=post action=\"/events/{}/retry\"><button>Отправить снова</button></form>", e.id)
    };
    format!(
        "<tr><td>{}</td><td>{}<small>{}</small></td><td><mark class={}>{}</mark><small>{}</small></td><td>{}</td><td>{} назад</td><td>{} Б</td><td>{button}</td></tr>",
        e.id,
        escape(&e.source),
        escape(e.external_id.as_deref().unwrap_or("")),
        e.status,
        label(&e.status),
        note,
        e.attempts,
        span(now - e.created_at),
        e.size,
    )
}

async fn page(State(app): State<App>) -> Result<Html<String>, Failure> {
    let (counts, events) = (app.store.counts().await?, app.store.recent(100).await?);
    let mut html = String::from(include_str!("page.html"));
    html.push_str("<div class=cards>");
    for (status, n) in counts {
        let class = if status == Status::Dead && n > 0 { "bad" } else { "" };
        write!(html, "<div class=\"{class}\"><b>{n}</b>{}</div>", label(status.as_str()))?;
    }
    html.push_str("</div><div class=scroll><table><tr><th>№<th>Источник<th>Состояние<th>Попыток<th>Принято<th>Размер<th></tr>");
    let now = now_ms();
    events.iter().for_each(|e| html.push_str(&row(e, now)));
    html.push_str("</table></div>");
    if events.is_empty() {
        html.push_str("<p>Событий пока нет. Первое появится после запроса POST /in/имя-источника.</p>");
    }
    Ok(Html(html + "</main></html>"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_the_github_example() {
        // Пример из документации GitHub.
        let good = "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17";
        let check = |signature| signature_ok("It's a Secret to Everybody", b"Hello, World!", signature);
        assert!(check(good) && check(&good[7..]));
        for bad in ["", "sha256=", &good[..70], "sha256=00", &good.replace("757", "758"), "яяяяяяяяяяяяяяяяяяяяяяяяяяяяяяяя"] {
            assert!(!check(bad), "{bad}");
        }
    }
}
