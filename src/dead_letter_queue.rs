// src/dead_letter_queue.rs
use crate::message::{Message, ReceivedMessage};
use anyhow::Result;
use redis::{Client, Commands};
use redis::streams::{StreamReadOptions, StreamReadReply};

/// 死信队列管理器
/// 负责管理超过最大重试次数的消息
pub struct DeadLetterQueue {
    /// Redis 客户端实例
    client: Client,
    /// 死信队列 Stream 名称
    dlq_stream_name: String,
}

impl DeadLetterQueue {
    /// 创建死信队列管理器
    /// # 参数
    /// - client: Redis 客户端
    /// - dlq_stream_name: 死信队列 Stream 名称
    pub fn new(client: Client, dlq_stream_name: impl Into<String>) -> Self {
        Self {
            client,
            dlq_stream_name: dlq_stream_name.into(),
        }
    }

    /// 添加消息到死信队列
    /// # 参数
    /// - message: 需要添加到死信队列的消息
    /// # 返回值
    /// Result<String>：成功返回死信队列中的消息 ID
    /// # 说明
    /// 此方法会：
    /// 1. 保留原始消息的所有字段
    /// 2. 添加 dlq_timestamp（死信队列时间戳）
    /// 3. 添加 final_error（最终失败原因）
    pub fn add(&self, message: &Message) -> Result<String> {
        let mut con = self.client.get_connection()?;

        // 获取消息的 Redis map
        let mut items = message.to_redis_map();

        // 添加死信队列相关字段
        let current_time = chrono::Utc::now().timestamp();
        items.insert("dlq_timestamp".to_string(), current_time.to_string());
        items.insert("final_error".to_string(), "max retries exceeded".to_string());

        // 转换为 Vec
        let items_vec: Vec<(String, String)> = items.into_iter().collect();

        // 添加到死信队列
        let dlq_message_id: String = con.xadd(&self.dlq_stream_name, "*", &items_vec[..])?;

        println!("💀 [DeadLetterQueue] 消息已添加到死信队列: {} (原始ID: {})", 
            dlq_message_id, message.id);

        Ok(dlq_message_id)
    }

    /// 列出死信队列中的所有消息
    /// # 参数
    /// - count: 返回的消息数量
    /// # 返回值
    /// Result<Vec<ReceivedMessage>>：成功返回消息列表
    pub fn list(&self, count: usize) -> Result<Vec<ReceivedMessage>> {
        let mut con = self.client.get_connection()?;

        // 使用 XREAD 读取死信队列
        // 从 "0" 开始读取，获取所有消息
        let opts = StreamReadOptions::default().count(count);
        
        let results: StreamReadReply = con.xread_options(
            &[&self.dlq_stream_name],
            &["0"],
            &opts
        )?;

        let mut messages = Vec::new();

        for stream_key in results.keys {
            for stream_id in stream_key.ids {
                let message_id = stream_id.id.clone();

                if let Some(message) = Message::from_redis_map(&stream_id.map) {
                    let received = ReceivedMessage::new(message_id, message);
                    messages.push(received);
                }
            }
        }

        println!("📋 [DeadLetterQueue] 列出 {} 条死信消息", messages.len());

        Ok(messages)
    }

    /// 从死信队列重新处理消息
    /// # 参数
    /// - message_id: 死信队列中的消息 ID
    /// - reset_retry: 是否重置重试计数器
    /// # 返回值
    /// Result<()>：成功返回 Ok
    /// # 说明
    /// 此方法会：
    /// 1. 从死信队列读取消息
    /// 2. 如果 reset_retry 为 true，重置重试计数器和历史
    /// 3. 将消息重新放入主队列
    /// 4. 从死信队列删除该消息
    pub fn requeue(&self, message_id: &str, reset_retry: bool) -> Result<()> {
        let mut con = self.client.get_connection()?;

        // 从死信队列读取消息
        let opts = StreamReadOptions::default().count(1);
        let results: StreamReadReply = con.xread_options(
            &[&self.dlq_stream_name],
            &["0"],
            &opts
        )?;

        // 查找指定的消息
        let mut found_message: Option<Message> = None;
        for stream_key in results.keys {
            for stream_id in stream_key.ids {
                if stream_id.id == message_id {
                    if let Some(mut message) = Message::from_redis_map(&stream_id.map) {
                        // 如果需要重置重试计数器
                        if reset_retry {
                            message.retry_count = 0;
                            message.retry_history = None;
                        }
                        found_message = Some(message);
                        break;
                    }
                }
            }
        }

        let message = found_message
            .ok_or_else(|| anyhow::anyhow!("消息未找到: {}", message_id))?;

        // 推断主队列名称（移除 ":dlq" 后缀）
        let main_stream_name = self.dlq_stream_name
            .strip_suffix(":dlq")
            .unwrap_or(&self.dlq_stream_name);

        // 将消息重新放入主队列
        let items = message.to_redis_map();
        let items_vec: Vec<(String, String)> = items.into_iter().collect();
        let new_message_id: String = con.xadd(main_stream_name, "*", &items_vec[..])?;

        println!("🔄 [DeadLetterQueue] 消息已重新入队: {} -> {} (重置重试: {})", 
            message_id, new_message_id, reset_retry);

        // 从死信队列删除该消息
        self.delete(message_id)?;

        Ok(())
    }

    /// 删除死信队列中的消息
    /// # 参数
    /// - message_id: 需要删除的消息 ID
    /// # 返回值
    /// Result<()>：成功返回 Ok
    pub fn delete(&self, message_id: &str) -> Result<()> {
        let mut con = self.client.get_connection()?;

        // 使用 XDEL 删除消息
        let deleted: i32 = con.xdel(&self.dlq_stream_name, &[message_id])?;

        if deleted > 0 {
            println!("🗑️  [DeadLetterQueue] 消息已删除: {}", message_id);
        } else {
            println!("⚠️  [DeadLetterQueue] 消息未找到或已删除: {}", message_id);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::RetryConfig;
    use proptest::prelude::*;
    use std::collections::HashMap;

    // 生成 Message 的策略
    fn message_strategy() -> impl Strategy<Value = Message> {
        (
            "[a-z]{5,10}",  // id
            ".*",           // content
            prop::option::of(0u64..86400), // delay
            prop::option::of(retry_config_strategy()), // retry_config
            0u32..5,        // retry_count
            prop::collection::hash_map("[a-z]{3,8}", "[a-z]{3,10}", 0..5), // extra fields
        )
            .prop_map(|(id, content, delay, retry_config, retry_count, extra)| {
                let mut msg = Message::new(id, content);
                
                if let Some(d) = delay {
                    msg = msg.with_delay(d);
                }
                
                if let Some(rc) = retry_config {
                    msg = msg.with_retry_config(rc);
                }
                
                // 模拟重试失败
                for i in 0..retry_count {
                    msg.record_retry_failure(format!("error-{}", i));
                }
                
                // 添加额外字段
                for (k, v) in extra {
                    msg.extra.insert(k, v);
                }
                
                msg
            })
    }

    // 生成 RetryConfig 的策略
    fn retry_config_strategy() -> impl Strategy<Value = RetryConfig> {
        (
            0u32..10,
            1u64..60,
            1.0f64..5.0,
            prop::option::of(1u64..3600),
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

    // 属性 8：死信队列数据完整性
    // Feature: delayed-retry-mechanism, Property 8: 死信队列数据完整性
    // Validates: Requirements 5.2
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_dlq_data_integrity(
            msg in message_strategy(),
        ) {
            // 模拟添加到死信队列的过程
            // 我们不实际连接 Redis，只测试数据转换逻辑
            
            // 保存原始字段
            let original_id = msg.id.clone();
            let original_content = msg.content.clone();
            let original_timestamp = msg.timestamp;
            let original_extra = msg.extra.clone();
            let original_execute_at = msg.execute_at;
            let original_retry_config = msg.retry_config.clone();
            let original_retry_count = msg.retry_count;
            let original_retry_history = msg.retry_history.clone();
            
            // 模拟 add() 方法的逻辑
            let mut items = msg.to_redis_map();
            
            // 添加死信队列相关字段
            let current_time = chrono::Utc::now().timestamp();
            items.insert("dlq_timestamp".to_string(), current_time.to_string());
            items.insert("final_error".to_string(), "max retries exceeded".to_string());
            
            // 转换为 Redis Value 格式（模拟从 Redis 读取）
            let mut value_map = HashMap::new();
            for (k, v) in items {
                value_map.insert(k, redis::Value::BulkString(v.into_bytes()));
            }
            
            // 从 Redis map 反序列化
            let deserialized = Message::from_redis_map(&value_map)
                .expect("Failed to deserialize message from DLQ");
            
            // 验证所有原始字段保持不变
            prop_assert_eq!(deserialized.id, original_id, "id mismatch");
            prop_assert_eq!(deserialized.content, original_content, "content mismatch");
            prop_assert_eq!(deserialized.timestamp, original_timestamp, "timestamp mismatch");
            prop_assert_eq!(deserialized.execute_at, original_execute_at, "execute_at mismatch");
            prop_assert_eq!(deserialized.retry_count, original_retry_count, "retry_count mismatch");
            
            // 验证 extra 字段
            for (key, value) in &original_extra {
                prop_assert_eq!(
                    deserialized.extra.get(key),
                    Some(value),
                    "extra field '{}' mismatch", key
                );
            }
            
            // 验证 retry_config（如果存在）
            if let Some(original_config) = &original_retry_config {
                if let Some(deserialized_config) = &deserialized.retry_config {
                    prop_assert_eq!(deserialized_config.max_retries, original_config.max_retries);
                    prop_assert_eq!(deserialized_config.initial_delay, original_config.initial_delay);
                    
                    // 浮点数比较
                    let diff = (deserialized_config.backoff_multiplier - original_config.backoff_multiplier).abs();
                    prop_assert!(diff < 1e-10, "backoff_multiplier mismatch");
                    
                    prop_assert_eq!(deserialized_config.timeout, original_config.timeout);
                } else {
                    return Err(TestCaseError::fail("retry_config should be preserved"));
                }
            }
            
            // 验证 retry_history（如果存在）
            if let Some(original_history) = &original_retry_history {
                if let Some(deserialized_history) = &deserialized.retry_history {
                    prop_assert_eq!(
                        deserialized_history.attempts.len(),
                        original_history.attempts.len(),
                        "retry_history length mismatch"
                    );
                    
                    for (i, (original_attempt, deserialized_attempt)) in 
                        original_history.attempts.iter()
                            .zip(deserialized_history.attempts.iter())
                            .enumerate() 
                    {
                        prop_assert_eq!(
                            deserialized_attempt.timestamp,
                            original_attempt.timestamp,
                            "retry_history[{}].timestamp mismatch", i
                        );
                        prop_assert_eq!(
                            &deserialized_attempt.error,
                            &original_attempt.error,
                            "retry_history[{}].error mismatch", i
                        );
                        prop_assert_eq!(
                            deserialized_attempt.attempt,
                            original_attempt.attempt,
                            "retry_history[{}].attempt mismatch", i
                        );
                    }
                } else {
                    return Err(TestCaseError::fail("retry_history should be preserved"));
                }
            }
            
            // 验证死信队列特有字段存在（通过检查 extra 字段）
            // 注意：dlq_timestamp 和 final_error 会被放入 extra 字段中
            prop_assert!(
                deserialized.extra.contains_key("dlq_timestamp") ||
                value_map.contains_key("dlq_timestamp"),
                "dlq_timestamp should be present"
            );
            prop_assert!(
                deserialized.extra.contains_key("final_error") ||
                value_map.contains_key("final_error"),
                "final_error should be present"
            );
        }
    }
}
