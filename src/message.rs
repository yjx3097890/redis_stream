// src/message.rs
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use redis::FromRedisValue;

/// 消息结构体（实现序列化/反序列化）
/// #[derive] 自动派生宏：自动实现 Debug（调试打印）、Clone（克隆）、
/// Serialize（序列化）、Deserialize（反序列化）等 trait
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    /// 消息唯一标识符（建议使用 UUID 或时间戳+序号）
    pub id: String,
    /// 消息内容主体
    pub content: String,
    /// 消息创建时间戳（UTC 秒级时间戳）
    pub timestamp: i64,
    /// 扩展字段（使用 #[serde(flatten)] 实现平铺式序列化）
    #[serde(flatten)]
    pub extra: HashMap<String, String>,
}

impl Message {
    /// 构造函数：创建新消息
    /// # 参数
    /// - id: 消息标识符（实现 Into<String> 的类型均可传入）
    /// - content: 消息内容（实现 Into<String> 的类型均可传入）
    pub fn new(id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            content: content.into(),
            timestamp: chrono::Utc::now().timestamp(), // 获取当前时间戳
            extra: HashMap::new(), // 初始化空扩展字段
        }
    }

    /// 添加扩展字段（链式调用）
    /// # 示例
    /// Message::new("1", "hello")
    ///     .with_field("priority", "high")
    pub fn with_field(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra.insert(key.into(), value.into());
        self
    }

    /// 转换为 Redis Stream 格式的 HashMap
    /// Redis 的 XADD 命令需要键值对形式的数据
    pub fn to_redis_map(&self) -> HashMap<String, String> {
        let mut map = HashMap::new();
        // 插入基础字段
        map.insert("id".to_string(), self.id.clone());
        map.insert("content".to_string(), self.content.clone());
        map.insert("timestamp".to_string(), self.timestamp.to_string());
        
        // 插入扩展字段
        for (k, v) in &self.extra {
            map.insert(k.clone(), v.clone());
        }
        
        map
    }

    /// 从 Redis Stream 数据解析消息
    /// # 参数
    /// - map: Redis 返回的键值对（Value 类型需要转换）
    /// # 返回值
    /// Option<Self>：解析成功返回 Some，失败返回 None
    pub fn from_redis_map(map: &HashMap<String, redis::Value>) -> Option<Self> {
        // 使用 ? 运算符进行链式解析
        let id = Self::get_string_value(map, "id")?;
        let content = Self::get_string_value(map, "content")?;
        let timestamp = Self::get_string_value(map, "timestamp")?
            .parse::<i64>()  // 转换为 i64
            .ok()?;  // 转换失败返回 None

        // 处理扩展字段
        let mut extra = HashMap::new();
        for (key, value) in map {
            // 排除基础字段
            if !["id", "content", "timestamp"].contains(&key.as_str()) {
                if let Some(val_str) = Self::value_to_string(value) {
                    extra.insert(key.clone(), val_str);
                }
            }
        }

        Some(Self {
            id,
            content,
            timestamp,
            extra,
        })
    }

    /// 辅助方法：从 Redis Value 获取字符串
    fn get_string_value(map: &HashMap<String, redis::Value>, key: &str) -> Option<String> {
        map.get(key).and_then(Self::value_to_string)
    }

    /// 将 Redis Value 转换为 String
    /// 处理多种可能的 Redis 值类型：
    /// - Data: 字节数组形式的数据
    /// - Status: 简单字符串状态
    /// - Int: 整数类型
    fn value_to_string(value: &redis::Value) -> Option<String> {
        use redis::FromRedisValue;
        match String::from_redis_value(value) {
            Ok(s) => Some(s),
            Err(_) => {
                // 如果直接转换失败，尝试其他方式
                match value {
                    redis::Value::Int(i) => Some(i.to_string()),
                    _ => None,
                }
            }
        }
    }
}

/// 接收消息结构体（包含 Stream ID）
#[derive(Debug, Clone)]
pub struct ReceivedMessage {
    /// Redis Stream 中的消息 ID（格式：<毫秒时间戳>-<序号>）
    pub stream_id: String,
    /// 实际的消息内容
    pub message: Message,
}

impl ReceivedMessage {
    /// 构造函数
    pub fn new(stream_id: String, message: Message) -> Self {
        Self { stream_id, message }
    }
}