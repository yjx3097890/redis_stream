// src/config.rs
use serde::{Deserialize, Serialize};

/// 队列核心配置结构体
/// 用于定义 Redis Stream 和消费者组的基本参数
/// #[derive] 派生宏自动实现常见 trait：
/// - Debug: 调试打印
/// - Clone: 克隆能力
/// - Serialize/Deserialize: 序列化支持
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueConfig {
    /// Stream 名称（Redis key）
    /// 示例："order_events"
    pub stream_name: String,

    /// 消费者组名称（同一 Stream 可多个组独立消费）
    /// 示例："payment_processor_group"
    pub group_name: String,

    /// 消费者名称（同一组内唯一标识）
    /// 示例："consumer_worker_1"
    pub consumer_name: String,

    /// Redis 连接地址（默认本地）
    /// 格式："redis://<host>:<port>/<db>"
    /// 示例："redis://redis.prod:6379/0"
    /// 如果反序列化的数据中没有 redis_url 字段，Serde 会调用 default_redis_url 函数生成默认值
    #[serde(default = "default_redis_url")]
    pub redis_url: String,

    /// Redis 用户名（可选）
    /// 用于 Redis 6.0+ 的 ACL 认证
    #[serde(default)]
    pub username: Option<String>,

    /// Redis 密码（可选）
    /// 用于 Redis 认证
    #[serde(default)]
    pub password: Option<String>,

    /// Redis 数据库编号（默认 0）
    /// 范围：0-15（默认配置）
    #[serde(default)]
    pub db: Option<u8>,
}

/// 为 Redis URL 提供默认值
fn default_redis_url() -> String {
    "redis://127.0.0.1:6379/0".to_string()
}

impl QueueConfig {
    /// 构造函数（推荐使用）
    /// # 参数
    /// - stream_name: Stream 名称
    /// - group_name: 消费者组名称
    /// - consumer_name: 消费者实例名称
    pub fn new(
        stream_name: impl Into<String>,
        group_name: impl Into<String>,
        consumer_name: impl Into<String>,
    ) -> Self {
        Self {
            stream_name: stream_name.into(),
            group_name: group_name.into(),
            consumer_name: consumer_name.into(),
            redis_url: default_redis_url(), // 使用默认 Redis 地址
            username: None,
            password: None,
            db: None,
        }
    }

    /// 链式方法：设置自定义 Redis 地址
    /// # 示例
    /// QueueConfig::new(...).with_redis_url("redis://...")
    pub fn with_redis_url(mut self, url: impl Into<String>) -> Self {
        self.redis_url = url.into();
        self
    }

    /// 链式方法：设置 Redis 用户名
    pub fn with_username(mut self, username: impl Into<String>) -> Self {
        self.username = Some(username.into());
        self
    }

    /// 链式方法：设置 Redis 密码
    pub fn with_password(mut self, password: impl Into<String>) -> Self {
        self.password = Some(password.into());
        self
    }

    /// 链式方法：设置 Redis 数据库编号
    pub fn with_db(mut self, db: u8) -> Self {
        self.db = Some(db);
        self
    }
}

/// 消费者选项配置
/// 控制消息消费行为的参数
#[derive(Debug, Clone)]
pub struct ConsumerOptions {
    /// 阻塞等待时间（毫秒）
    /// - 0 表示非阻塞模式
    /// - >0 表示阻塞等待新消息的最长时间
    pub block_ms: usize,

    /// 单次读取消息数量上限
    /// 影响每次 XREADGROUP 命令获取的消息数
    pub count: usize,

    /// 是否自动确认消息
    /// true: 读取后立即发送 ACK
    /// false: 需要手动调用 acknowledge 方法
    pub auto_ack: bool,
}

impl Default for ConsumerOptions {
    /// 默认配置：
    /// - 阻塞 5 秒
    /// - 每次读取 10 条
    /// - 不自动确认
    fn default() -> Self {
        Self {
            block_ms: 5000,
            count: 10,
            auto_ack: false,
        }
    }
}

impl ConsumerOptions {
    /// 创建阻塞读取配置
    /// # 参数
    /// - block_ms: 阻塞时间（毫秒）
    pub fn blocking(block_ms: usize) -> Self {
        Self {
            block_ms,        // 设置阻塞时间
            ..Self::default() // 其他参数保持默认
        }
    }

    /// 创建非阻塞读取配置
    /// # 参数
    /// - count: 单次读取数量
    pub fn non_blocking(count: usize) -> Self {
        Self {
            block_ms: 0,     // 非阻塞模式
            count,           // 设置读取数量
            ..Self::default()
        }
    }

    /// 设置自动确认模式
    /// # 参数
    /// - auto_ack: 是否自动确认
    pub fn with_auto_ack(mut self, auto_ack: bool) -> Self {
        self.auto_ack = auto_ack;
        self
    }

    /// 设置读取数量
    /// # 参数
    /// - count: 单次读取数量
    pub fn with_count(mut self, count: usize) -> Self {
        self.count = count;
        self
    }

    ///  设置阻塞时间
    /// # 参数
    /// - block_ms: 阻塞时间（毫秒）
    pub fn with_block_ms(mut self, block_ms: usize) -> Self {
        self.block_ms = block_ms;
        self
    }
}