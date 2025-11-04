// src/lib.rs
pub mod config;
pub mod message;
pub mod producer;
pub mod consumer;
pub mod manager;

pub use config::QueueConfig;
pub use message::Message;
pub use producer::Producer;
pub use consumer::Consumer;
pub use manager::QueueManager;

use anyhow::Result;
use redis::Client;

/// 创建 Redis 客户端
pub fn create_client(redis_url: &str) -> Result<Client> {
    let client = Client::open(redis_url)?;
    Ok(client)
}