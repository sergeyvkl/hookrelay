//! Приём вебхуков с гарантированной доставкой: событие сначала сохраняется, потом передаётся получателю.

pub mod config;
pub mod server;
pub mod store;
pub mod worker;

use config::Config;
use std::sync::Arc;
use store::Store;
use tokio::sync::Notify;

#[derive(Clone)]
pub struct App {
    pub config: Arc<Config>,
    pub store: Store,
    /// Будит доставку, когда появилось новое событие.
    pub wake: Arc<Notify>,
}

impl App {
    pub fn new(config: Config) -> anyhow::Result<Self> {
        let store = Store::open(&config.database)?;
        Ok(Self { config: Arc::new(config), store, wake: Arc::new(Notify::new()) })
    }
}
