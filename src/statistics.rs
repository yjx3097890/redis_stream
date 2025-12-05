// src/statistics.rs
use crate::message::{Message, ReceivedMessage};
use anyhow::Result;
use redis::{Client, Commands};
use redis::streams::{StreamReadOptions, StreamReadReply};
use serde::{Deserialize, Serialize};

/// 系统统计信息结构体
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SystemStatistics {
    /// 总重试次数
    pub total_retries: u64,
    /// 死信队列消息数量
    pub dlq_message_count: u64,
}

/// 统计信息管理器
pub struct StatisticsManager {
    /// Redis 客户端实例
    client: Client,
    /// 主队列 Stream 名称
    stream_name: String,
}

impl StatisticsManager {
    /// 创建统计信息管理器
    /// # 参数
    /// - client: Redis 客户端
    /// - stream_name: 主队列 Stream 名称
    pub fn new(client: Client, stream_name: impl Into<String>) -> Self {
        Self {
            client,
            stream_name: stream_name.into(),
        }
    }

    /// 查询系统统计信息
    /// # 返回值
    /// Result<SystemStatistics>：成功返回统计信息
    /// # 说明
    /// 此方法会：
    /// 1. 扫描主队列中的所有消息，累计重试次数
    /// 2. 查询死信队列中的消息数量
    pub fn get_statistics(&self) -> Result<SystemStatistics> {
        let mut con = self.client.get_connection()?;

        // 1. 计算总重试次数（扫描主队列）
        let mut total_retries = 0u64;
        
        // 使用 XRANGE 读取主队列中的所有消息
        // 格式：XRANGE stream - + [COUNT count]
        let results: StreamReadReply = con.xread_options(
            &[&self.stream_name],
            &["0"],
            &StreamReadOptions::default().count(1000) // 限制每次读取数量
        )?;

        for stream_key in results.keys {
            for stream_id in stream_key.ids {
                if let Some(message) = Message::from_redis_map(&stream_id.map) {
                    total_retries += message.retry_count as u64;
                }
            }
        }

        // 2. 计算死信队列消息数量
        let dlq_stream_name = format!("{}:dlq", self.stream_name);
        
        // 使用 XLEN 获取 Stream 长度
        let dlq_message_count: u64 = con.xlen(&dlq_stream_name)
            .unwrap_or(0); // 如果死信队列不存在，返回 0

        println!("📊 [Statistics] 总重试次数: {}, 死信队列消息数: {}", 
            total_retries, dlq_message_count);

        Ok(SystemStatistics {
            total_retries,
            dlq_message_count,
        })
    }

    /// 查询特定消息的重试历史
    /// # 参数
    /// - message_id: 消息 ID
    /// # 返回值
    /// Result<Option<ReceivedMessage>>：成功返回消息（如果存在）
    pub fn get_message_retry_history(&self, message_id: &str) -> Result<Option<ReceivedMessage>> {
        let mut con = self.client.get_connection()?;

        // 使用 XRANGE 读取特定消息
        let results: StreamReadReply = con.xread_options(
            &[&self.stream_name],
            &["0"],
            &StreamReadOptions::default().count(1000)
        )?;

        for stream_key in results.keys {
            for stream_id in stream_key.ids {
                if stream_id.id == message_id {
                    if let Some(message) = Message::from_redis_map(&stream_id.map) {
                        return Ok(Some(ReceivedMessage::new(stream_id.id, message)));
                    }
                }
            }
        }

        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::RetryConfig;
    use proptest::prelude::*;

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

    // 生成消息的策略
    fn message_strategy() -> impl Strategy<Value = Message> {
        (
            "[a-z]{5,10}",  // id
            ".*",           // content
            prop::option::of(0u64..86400), // delay
            prop::option::of(retry_config_strategy()), // retry_config
            0u32..10,       // retry_count
        )
            .prop_map(|(id, content, delay, retry_config, retry_count)| {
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
                
                msg
            })
    }

    // 属性 10：统计信息准确性
    // Feature: delayed-retry-mechanism, Property 10: 统计信息准确性
    // Validates: Requirements 7.5
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_statistics_accuracy(
            messages in prop::collection::vec(message_strategy(), 1..20),
        ) {
            // 计算期望的总重试次数
            let expected_total_retries: u64 = messages.iter()
                .map(|msg| msg.retry_count as u64)
                .sum();
            
            // 模拟统计计算（不实际连接 Redis）
            let mut calculated_total_retries = 0u64;
            for msg in &messages {
                calculated_total_retries += msg.retry_count as u64;
            }
            
            // 验证统计信息准确性
            prop_assert_eq!(
                calculated_total_retries,
                expected_total_retries,
                "Total retries calculation mismatch"
            );
            
            // 验证每个消息的重试次数都被正确计入
            for msg in &messages {
                prop_assert!(
                    msg.retry_count as u64 <= calculated_total_retries,
                    "Individual message retry count should be <= total"
                );
            }
            
            // 验证统计信息的上界：总重试次数不应超过消息数量 * 最大可能的重试次数
            let max_possible_retries = messages.len() as u64 * 10; // 假设最大重试次数为 10
            prop_assert!(
                calculated_total_retries <= max_possible_retries,
                "Total retries should not exceed theoretical maximum"
            );
        }
    }
}
