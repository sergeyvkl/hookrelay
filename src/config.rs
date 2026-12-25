use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{collections::BTreeMap, net::SocketAddr, path::Path, path::PathBuf, time::Duration};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    #[serde(default = "default_database")]
    pub database: PathBuf,
    #[serde(default)]
    pub delivery: Delivery,
    pub sources: BTreeMap<String, Source>,
    #[serde(skip)]
    pub admin_token: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Delivery {
    pub timeout_ms: u64,
    pub max_attempts: u32,
    /// Пауза после первой неудачи, дальше удваивается.
    pub retry_ms: u64,
    pub max_retry_ms: u64,
    pub parallel: usize,
    /// Сколько дней хранить доставленные события.
    pub keep_days: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub target: String,
    /// Имя переменной окружения с секретом подписи. Без него подпись не проверяется.
    pub secret_env: Option<String>,
    #[serde(default = "default_signature_header")]
    pub signature_header: String,
    /// Заголовок с номером события у отправителя: повтор с тем же номером не создаёт второе событие.
    pub id_header: Option<String>,
    #[serde(skip)]
    pub secret: Option<String>,
}

impl Default for Delivery {
    fn default() -> Self {
        Self { timeout_ms: 10_000, max_attempts: 10, retry_ms: 5_000, max_retry_ms: 3_600_000, parallel: 8, keep_days: 7 }
    }
}

fn default_listen() -> SocketAddr {
    ([127, 0, 0, 1], 8080).into()
}
fn default_database() -> PathBuf {
    "hookrelay.db".into()
}
fn default_signature_header() -> String {
    "x-hub-signature-256".into()
}

impl Delivery {
    pub fn backoff(&self, failed_attempts: u32) -> Duration {
        let factor = 1u64 << failed_attempts.saturating_sub(1).min(32);
        Duration::from_millis(self.retry_ms.saturating_mul(factor).min(self.max_retry_ms))
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("не читается {}", path.display()))?;
        Self::parse(&text, |name| std::env::var(name).ok())
    }

    /// Секреты берутся только из окружения, чтобы не попасть в репозиторий вместе с настройками.
    pub fn parse(text: &str, env: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let mut config: Config = toml::from_str(text)?;
        config.admin_token = env("HOOKRELAY_ADMIN_TOKEN").context("не задана переменная HOOKRELAY_ADMIN_TOKEN")?;
        ensure!(config.admin_token.len() >= 16, "HOOKRELAY_ADMIN_TOKEN: нужно не меньше 16 символов");
        ensure!(!config.sources.is_empty(), "не описан ни один источник [sources.имя]");
        let d = &config.delivery;
        ensure!(d.max_attempts > 0 && d.parallel > 0 && d.timeout_ms > 0, "delivery: значения должны быть больше нуля");
        for (name, source) in &mut config.sources {
            let url = reqwest::Url::parse(&source.target).with_context(|| format!("{name}: неверный адрес target"))?;
            ensure!(matches!(url.scheme(), "http" | "https"), "{name}: target должен начинаться с http:// или https://");
            if let Some(var) = &source.secret_env {
                let secret = env(var).filter(|s| !s.is_empty());
                source.secret = Some(secret.with_context(|| format!("{name}: не задана переменная {var}"))?);
            }
        }
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<Config> {
        Config::parse(text, |name| (name == "HOOKRELAY_ADMIN_TOKEN").then(|| "0123456789abcdef".into()))
    }

    #[test]
    fn rejects_unsafe_or_mistyped_settings() {
        assert!(parse("[sources.a]\ntarget = 'http://localhost/x'").is_ok());
        for bad in [
            "",
            "[sources]",
            "[sources.a]\ntarget = 'ftp://x/'",
            "[sources.a]\ntarget = 'http://x/'\nsecret = 'в файле'",
            "[sources.a]\ntarget = 'http://x/'\nsecret_env = 'NOT_SET'", // иначе подпись молча не проверялась бы
            "[delivery]\nmax_attempts = 0\n[sources.a]\ntarget = 'http://x/'",
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
        assert!(Config::parse("[sources.a]\ntarget = 'http://x/'", |_| None).is_err());
    }

    #[test]
    fn backoff_doubles_up_to_the_limit() {
        let d = Delivery { retry_ms: 100, max_retry_ms: 1000, ..Default::default() };
        let ms: Vec<_> = [1, 2, 3, 4, 5, u32::MAX].map(|n| d.backoff(n).as_millis()).into();
        assert_eq!(ms, [100, 200, 400, 800, 1000, 1000]);
    }
}
