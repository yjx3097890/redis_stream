// src/lib.rs
pub mod config;
pub mod message;
pub mod producer;
pub mod consumer;
pub mod manager;
pub mod retry_scheduler;
pub mod dead_letter_queue;
pub mod statistics;

pub use config::QueueConfig;
pub use message::{Message, RetryConfig, RetryHistory, RetryAttempt};
pub use producer::Producer;
pub use consumer::Consumer;
pub use manager::QueueManager;
pub use retry_scheduler::RetryScheduler;
pub use dead_letter_queue::DeadLetterQueue;
pub use statistics::{StatisticsManager, SystemStatistics};

use anyhow::Result;
use redis::Client;

/// 创建 Redis 客户端
pub fn create_client(redis_url: &str) -> Result<Client> {
    let client = Client::open(redis_url)?;
    Ok(client)
}

/// 从 QueueConfig 创建 Redis 客户端
/// 自动处理用户名、密码和数据库配置
pub fn create_client_from_config(config: &QueueConfig) -> Result<Client> {
    let url = build_redis_url(config);
    create_client(&url)
}

/// 根据 QueueConfig 构建完整的 Redis 连接 URL
/// 格式：redis://[username:password@]host:port[/db]
fn build_redis_url(config: &QueueConfig) -> String {
    // 解析原始 URL
    let base_url = &config.redis_url;
    
    // 如果没有额外配置，直接返回原始 URL
    if config.username.is_none() && config.password.is_none() && config.db.is_none() {
        return base_url.clone();
    }
    
    // 解析 URL 组件
    if let Ok(mut url) = url::Url::parse(base_url) {
        // 设置用户名和密码
        if let Some(username) = &config.username {
            let _ = url.set_username(username);
            if let Some(password) = &config.password {
                let _ = url.set_password(Some(password));
            }
        } else if let Some(password) = &config.password {
            // 只有密码没有用户名的情况
            let _ = url.set_password(Some(password));
        }
        
        // 设置数据库编号
        if let Some(db) = config.db {
            url.set_path(&format!("/{}", db));
        }
        
        url.to_string()
    } else {
        // 如果解析失败，返回原始 URL
        base_url.clone()
    }
}