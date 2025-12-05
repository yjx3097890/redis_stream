// src/message.rs
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// 重试配置结构体
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RetryConfig {
    /// 最大重试次数（默认 3）
    pub max_retries: u32,
    /// 初始重试延迟（秒，默认 1）
    pub initial_delay: u64,
    /// 延迟增长因子（默认 2.0，指数退避）
    pub backoff_multiplier: f64,
    /// 消息处理超时时间（秒，None 表示无限制）
    pub timeout: Option<u64>,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            initial_delay: 1,
            backoff_multiplier: 2.0,
            timeout: None,
        }
    }
}

impl RetryConfig {
    /// 计算第 n 次重试的延迟时间
    /// 公式：initial_delay * (backoff_multiplier ^ retry_count)
    pub fn calculate_delay(&self, retry_count: u32) -> u64 {
        let delay = self.initial_delay as f64 * self.backoff_multiplier.powi(retry_count as i32);
        delay as u64
    }
}

/// 重试记录结构体
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RetryAttempt {
    /// 重试时间戳
    pub timestamp: i64,
    /// 失败原因
    pub error: String,
    /// 重试次数（第几次重试）
    pub attempt: u32,
}

/// 重试历史结构体
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RetryHistory {
    /// 重试记录列表
    pub attempts: Vec<RetryAttempt>,
}

impl Default for RetryHistory {
    fn default() -> Self {
        Self {
            attempts: Vec::new(),
        }
    }
}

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
    /// 延迟执行时间（Unix 时间戳，None 表示立即执行）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execute_at: Option<i64>,
    /// 重试配置
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_config: Option<RetryConfig>,
    /// 当前重试次数
    #[serde(default)]
    pub retry_count: u32,
    /// 重试历史
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_history: Option<RetryHistory>,
    /// 处理开始时间（用于超时检测）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub processing_started_at: Option<i64>,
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
            execute_at: None,
            retry_config: None,
            retry_count: 0,
            retry_history: None,
            processing_started_at: None,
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

    /// 设置延迟执行时间（秒）
    /// # 参数
    /// - delay_seconds: 延迟秒数
    pub fn with_delay(mut self, delay_seconds: u64) -> Self {
        let current_time = chrono::Utc::now().timestamp();
        self.execute_at = Some(current_time + delay_seconds as i64);
        self
    }

    /// 设置重试配置
    /// # 参数
    /// - config: 重试配置
    pub fn with_retry_config(mut self, config: RetryConfig) -> Self {
        self.retry_config = Some(config);
        self
    }

    /// 检查消息是否已到达执行时间
    pub fn is_ready_to_execute(&self) -> bool {
        match self.execute_at {
            None => true, // 没有设置延迟，立即可执行
            Some(execute_time) => {
                let current_time = chrono::Utc::now().timestamp();
                current_time >= execute_time
            }
        }
    }

    /// 检查消息是否超时
    pub fn is_timeout(&self) -> bool {
        // 如果没有设置超时配置或没有开始处理时间，返回 false
        let timeout = match &self.retry_config {
            Some(config) => match config.timeout {
                Some(t) => t,
                None => return false,
            },
            None => return false,
        };

        let started_at = match self.processing_started_at {
            Some(t) => t,
            None => return false,
        };

        let current_time = chrono::Utc::now().timestamp();
        (current_time - started_at) as u64 > timeout
    }

    /// 记录重试失败
    /// # 参数
    /// - error: 失败原因
    pub fn record_retry_failure(&mut self, error: String) {
        self.retry_count += 1;
        
        let attempt = RetryAttempt {
            timestamp: chrono::Utc::now().timestamp(),
            error,
            attempt: self.retry_count,
        };

        match &mut self.retry_history {
            Some(history) => {
                history.attempts.push(attempt);
            }
            None => {
                self.retry_history = Some(RetryHistory {
                    attempts: vec![attempt],
                });
            }
        }
    }

    /// 检查是否可以重试
    pub fn can_retry(&self) -> bool {
        match &self.retry_config {
            Some(config) => self.retry_count < config.max_retries,
            None => false, // 没有配置重试策略，不能重试
        }
    }

    /// 计算下次重试的延迟时间
    pub fn next_retry_delay(&self) -> Option<u64> {
        if !self.can_retry() {
            return None;
        }

        self.retry_config
            .as_ref()
            .map(|config| config.calculate_delay(self.retry_count))
    }

    /// 转换为 Redis Stream 格式的 HashMap
    /// Redis 的 XADD 命令需要键值对形式的数据
    pub fn to_redis_map(&self) -> HashMap<String, String> {
        let mut map = HashMap::new();
        // 插入基础字段
        map.insert("id".to_string(), self.id.clone());
        map.insert("content".to_string(), self.content.clone());
        map.insert("timestamp".to_string(), self.timestamp.to_string());
        
        // 插入延迟和重试相关字段
        if let Some(execute_at) = self.execute_at {
            map.insert("execute_at".to_string(), execute_at.to_string());
        }
        
        if let Some(ref retry_config) = self.retry_config {
            if let Ok(json) = serde_json::to_string(retry_config) {
                map.insert("retry_config".to_string(), json);
            }
        }
        
        map.insert("retry_count".to_string(), self.retry_count.to_string());
        
        if let Some(ref retry_history) = self.retry_history {
            if let Ok(json) = serde_json::to_string(retry_history) {
                map.insert("retry_history".to_string(), json);
            }
        }
        
        if let Some(processing_started_at) = self.processing_started_at {
            map.insert("processing_started_at".to_string(), processing_started_at.to_string());
        }
        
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

        // 解析延迟和重试相关字段
        let execute_at = Self::get_string_value(map, "execute_at")
            .and_then(|s| s.parse::<i64>().ok());
        
        let retry_config = Self::get_string_value(map, "retry_config")
            .and_then(|s| serde_json::from_str::<RetryConfig>(&s).ok());
        
        let retry_count = Self::get_string_value(map, "retry_count")
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        
        let retry_history = Self::get_string_value(map, "retry_history")
            .and_then(|s| serde_json::from_str::<RetryHistory>(&s).ok());
        
        let processing_started_at = Self::get_string_value(map, "processing_started_at")
            .and_then(|s| s.parse::<i64>().ok());

        // 处理扩展字段
        let reserved_fields = [
            "id", "content", "timestamp", "execute_at", "retry_config",
            "retry_count", "retry_history", "processing_started_at"
        ];
        let mut extra = HashMap::new();
        for (key, value) in map {
            // 排除基础字段和新增字段
            if !reserved_fields.contains(&key.as_str()) {
                if let Some(val_str) = Self::value_to_string(value) {
                    extra.insert(key.clone(), val_str);
                }
            }
        }

        Some(Self {
            id,
            content,
            timestamp,
            execute_at,
            retry_config,
            retry_count,
            retry_history,
            processing_started_at,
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


#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    // 生成 RetryConfig 的策略
    fn retry_config_strategy() -> impl Strategy<Value = RetryConfig> {
        (
            0u32..10,           // max_retries
            1u64..60,           // initial_delay
            1.0f64..5.0,        // backoff_multiplier
            prop::option::of(1u64..3600), // timeout
        )
            .prop_map(|(max_retries, initial_delay, backoff_multiplier, timeout)| {
                RetryConfig {
                    max_retries,
                    initial_delay,
                    backoff_multiplier,
                    timeout,
                }
            })
    }

    // 生成消息的策略（保留供未来使用）
    #[allow(dead_code)]
    fn message_strategy() -> impl Strategy<Value = Message> {
        ("[a-z]{5,10}", ".*")
            .prop_map(|(id, content)| Message::new(id, content))
    }

    // 属性 1：延迟时间计算正确性
    // Feature: delayed-retry-mechanism, Property 1: 延迟时间计算正确性
    // Validates: Requirements 1.2
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_delay_time_calculation(
            delay_seconds in 0u64..86400,
        ) {
            let before_time = chrono::Utc::now().timestamp();
            let msg = Message::new("test-id", "test-content")
                .with_delay(delay_seconds);
            let after_time = chrono::Utc::now().timestamp();
            
            // execute_at 应该在 [before_time + delay, after_time + delay] 范围内
            // 允许一些时间误差（测试执行时间）
            if let Some(execute_at) = msg.execute_at {
                prop_assert!(execute_at >= before_time + delay_seconds as i64);
                prop_assert!(execute_at <= after_time + delay_seconds as i64);
            } else {
                return Err(TestCaseError::fail("execute_at should be set"));
            }
        }
    }

    // 属性 3：重试配置往返一致性
    // Feature: delayed-retry-mechanism, Property 3: 重试配置往返一致性
    // Validates: Requirements 2.4
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_retry_config_roundtrip(
            config in retry_config_strategy(),
        ) {
            let msg = Message::new("test-id", "test-content")
                .with_retry_config(config.clone());
            
            // 序列化到 Redis map
            let redis_map = msg.to_redis_map();
            
            // 转换为 Redis Value 格式
            let mut value_map = HashMap::new();
            for (k, v) in redis_map {
                value_map.insert(k, redis::Value::BulkString(v.into_bytes()));
            }
            
            // 反序列化
            let deserialized = Message::from_redis_map(&value_map)
                .expect("Failed to deserialize message");
            
            // 验证重试配置一致（考虑浮点数精度）
            if let Some(deserialized_config) = deserialized.retry_config {
                prop_assert_eq!(deserialized_config.max_retries, config.max_retries);
                prop_assert_eq!(deserialized_config.initial_delay, config.initial_delay);
                // 浮点数比较使用相对误差
                let diff = (deserialized_config.backoff_multiplier - config.backoff_multiplier).abs();
                prop_assert!(diff < 1e-10, "backoff_multiplier mismatch: {} vs {}", 
                           deserialized_config.backoff_multiplier, config.backoff_multiplier);
                prop_assert_eq!(deserialized_config.timeout, config.timeout);
            } else {
                return Err(TestCaseError::fail("retry_config should be set"));
            }
        }
    }

    // 属性 5：重试计数器递增
    // Feature: delayed-retry-mechanism, Property 5: 重试计数器递增
    // Validates: Requirements 3.1, 4.2
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_retry_counter_increment(
            error_messages in prop::collection::vec(".*", 1..10),
        ) {
            let mut msg = Message::new("test-id", "test-content");
            
            for (i, error) in error_messages.iter().enumerate() {
                msg.record_retry_failure(error.clone());
                prop_assert_eq!(msg.retry_count, (i + 1) as u32);
            }
        }
    }

    // 属性 6：重试历史完整性
    // Feature: delayed-retry-mechanism, Property 6: 重试历史完整性
    // Validates: Requirements 4.3, 4.4, 4.5
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_retry_history_completeness(
            error_messages in prop::collection::vec(".*", 1..10),
        ) {
            let mut msg = Message::new("test-id", "test-content");
            
            for error in &error_messages {
                msg.record_retry_failure(error.clone());
            }
            
            // 验证历史记录长度等于重试次数
            if let Some(history) = &msg.retry_history {
                prop_assert_eq!(history.attempts.len(), msg.retry_count as usize);
                prop_assert_eq!(history.attempts.len(), error_messages.len());
                
                // 验证每个记录都包含正确的信息
                for (i, attempt) in history.attempts.iter().enumerate() {
                    prop_assert_eq!(&attempt.error, &error_messages[i]);
                    prop_assert_eq!(attempt.attempt, (i + 1) as u32);
                    prop_assert!(attempt.timestamp > 0);
                }
            } else {
                return Err(TestCaseError::fail("retry_history should be set"));
            }
        }
    }

    // 属性 9：超时检测正确性
    // Feature: delayed-retry-mechanism, Property 9: 超时检测正确性
    // Validates: Requirements 6.3
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_timeout_detection(
            timeout_seconds in 1u64..100,
            elapsed_seconds in 0i64..200,
        ) {
            let config = RetryConfig {
                max_retries: 3,
                initial_delay: 1,
                backoff_multiplier: 2.0,
                timeout: Some(timeout_seconds),
            };
            
            let current_time = chrono::Utc::now().timestamp();
            let mut msg = Message::new("test-id", "test-content")
                .with_retry_config(config);
            
            msg.processing_started_at = Some(current_time - elapsed_seconds);
            
            let is_timeout = msg.is_timeout();
            let expected_timeout = elapsed_seconds as u64 > timeout_seconds;
            
            prop_assert_eq!(is_timeout, expected_timeout);
        }
    }

    // 属性 4：重试延迟计算正确性
    // Feature: delayed-retry-mechanism, Property 4: 重试延迟计算正确性
    // Validates: Requirements 3.3
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_retry_delay_calculation(
            config in retry_config_strategy(),
            retry_count in 0u32..10,
        ) {
            let calculated_delay = config.calculate_delay(retry_count);
            
            // 手动计算期望的延迟时间
            // 公式：initial_delay * (backoff_multiplier ^ retry_count)
            let expected_delay = config.initial_delay as f64 
                * config.backoff_multiplier.powi(retry_count as i32);
            let expected_delay_u64 = expected_delay as u64;
            
            // 验证计算结果
            prop_assert_eq!(calculated_delay, expected_delay_u64,
                "Delay calculation mismatch for retry_count={}, initial_delay={}, backoff_multiplier={}",
                retry_count, config.initial_delay, config.backoff_multiplier);
        }
    }

    // 属性 11：初始状态正确性
    // Feature: delayed-retry-mechanism, Property 11: 初始状态正确性
    // Validates: Requirements 4.1
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_initial_state_correctness(
            id in "[a-z]{5,10}",
            content in ".*",
        ) {
            let msg = Message::new(id, content);
            
            // 验证初始状态
            prop_assert_eq!(msg.retry_count, 0);
            prop_assert!(msg.retry_history.is_none() || 
                        msg.retry_history.as_ref().unwrap().attempts.is_empty());
        }
    }

    // 属性 7：最大重试次数限制
    // Feature: delayed-retry-mechanism, Property 7: 最大重试次数限制
    // Validates: Requirements 3.5, 5.1
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_max_retry_limit(
            config in retry_config_strategy(),
            extra_failures in 0u32..5,
        ) {
            let mut msg = Message::new("test-id", "test-content")
                .with_retry_config(config.clone());
            
            // 模拟失败直到达到最大重试次数
            for i in 0..config.max_retries {
                prop_assert!(msg.can_retry(),
                    "Message should be retryable when retry_count ({}) < max_retries ({})",
                    msg.retry_count, config.max_retries);
                msg.record_retry_failure(format!("error-{}", i));
            }
            
            // 达到最大重试次数后，should not be retryable
            prop_assert!(!msg.can_retry(),
                "Message should not be retryable when retry_count ({}) >= max_retries ({})",
                msg.retry_count, config.max_retries);
            prop_assert_eq!(msg.retry_count, config.max_retries);
            
            // 即使继续记录失败，can_retry() 仍应返回 false
            for i in 0..extra_failures {
                prop_assert!(!msg.can_retry(),
                    "Message should remain non-retryable after exceeding max_retries");
                msg.record_retry_failure(format!("extra-error-{}", i));
            }
            
            // 验证 retry_count 继续递增（记录失败历史）
            prop_assert_eq!(msg.retry_count, config.max_retries + extra_failures);
            
            // 但 can_retry() 仍然返回 false
            prop_assert!(!msg.can_retry(),
                "Message should still not be retryable after extra failures");
        }
    }
}
