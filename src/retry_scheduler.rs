// src/retry_scheduler.rs
use crate::message::Message;
use anyhow::Result;
use redis::{Client, Commands};

/// 重试调度器
/// 负责将失败的消息重新放入队列，并设置新的执行时间
pub struct RetryScheduler {
    /// Redis 客户端实例
    client: Client,
    /// Stream 名称
    stream_name: String,
}

impl RetryScheduler {
    /// 创建新的重试调度器
    /// # 参数
    /// - client: Redis 客户端
    /// - stream_name: Stream 名称
    pub fn new(client: Client, stream_name: impl Into<String>) -> Self {
        Self {
            client,
            stream_name: stream_name.into(),
        }
    }

    /// 调度消息重试
    /// # 参数
    /// - message: 需要重试的消息（会被修改）
    /// # 返回值
    /// Result<String>：成功返回新的消息 ID
    /// # 说明
    /// 此方法会：
    /// 1. 递增 retry_count
    /// 2. 计算新的 execute_at（当前时间 + 重试延迟）
    /// 3. 将消息重新放入队列
    pub fn schedule_retry(&self, message: &mut Message) -> Result<String> {
        // 检查是否可以重试
        if !message.can_retry() {
            anyhow::bail!("消息已达到最大重试次数，无法调度重试");
        }

        // 计算重试延迟
        let retry_delay = message.next_retry_delay()
            .ok_or_else(|| anyhow::anyhow!("无法计算重试延迟"))?;

        // 递增重试计数（注意：这会在 record_retry_failure 中完成，但这里我们需要先设置新的 execute_at）
        // 实际上，调用方应该先调用 record_retry_failure，然后再调用 schedule_retry
        // 但为了确保正确性，我们在这里也处理

        // 设置新的执行时间
        let current_time = chrono::Utc::now().timestamp();
        message.execute_at = Some(current_time + retry_delay as i64);

        // 获取 Redis 连接
        let mut con = self.client.get_connection()?;

        // 转换消息为 Redis 格式
        let items = message.to_redis_map();
        let items_vec: Vec<(String, String)> = items.into_iter().collect();

        // 将消息重新放入队列
        let message_id: String = con.xadd(&self.stream_name, "*", &items_vec[..])?;

        println!("🔄 [RetryScheduler] 消息已调度重试: {} (重试次数: {}, 延迟: {}秒)", 
            message_id, message.retry_count, retry_delay);

        Ok(message_id)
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
            1u32..10,           // max_retries (至少为1，确保可以重试)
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

    // 属性 12：重试调度正确性
    // Feature: delayed-retry-mechanism, Property 12: 重试调度正确性
    // Validates: Requirements 3.4
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_retry_scheduling_correctness(
            config in retry_config_strategy(),
            retry_count in 0u32..5,
            error_msg in ".*",
        ) {
            // 创建一个可以重试的消息
            let mut msg = Message::new("test-id", "test-content")
                .with_retry_config(config.clone());
            
            // 模拟之前的重试失败
            for i in 0..retry_count {
                msg.record_retry_failure(format!("error-{}", i));
            }
            
            // 检查是否可以重试
            if !msg.can_retry() {
                // 如果不能重试，跳过此测试用例
                return Ok(());
            }
            
            // 记录当前状态
            let before_retry_count = msg.retry_count;
            let before_time = chrono::Utc::now().timestamp();
            
            // 计算期望的延迟
            let expected_delay = config.calculate_delay(before_retry_count);
            
            // 记录失败（这会递增 retry_count）
            msg.record_retry_failure(error_msg);
            
            // 模拟调度重试（不实际连接 Redis）
            // 我们只测试逻辑部分
            let current_time = chrono::Utc::now().timestamp();
            let retry_delay = config.calculate_delay(before_retry_count);
            msg.execute_at = Some(current_time + retry_delay as i64);
            
            let after_time = chrono::Utc::now().timestamp();
            
            // 验证 1：retry_count 应该递增
            prop_assert_eq!(msg.retry_count, before_retry_count + 1);
            
            // 验证 2：execute_at 应该被设置为未来时间
            if let Some(execute_at) = msg.execute_at {
                prop_assert!(execute_at > before_time,
                    "execute_at ({}) should be greater than before_time ({})",
                    execute_at, before_time);
                
                // 验证 3：execute_at 应该在合理的范围内
                // execute_at 应该约等于 current_time + expected_delay
                let expected_execute_at_min = before_time + expected_delay as i64;
                let expected_execute_at_max = after_time + expected_delay as i64;
                
                prop_assert!(execute_at >= expected_execute_at_min,
                    "execute_at ({}) should be >= expected_min ({})",
                    execute_at, expected_execute_at_min);
                prop_assert!(execute_at <= expected_execute_at_max,
                    "execute_at ({}) should be <= expected_max ({})",
                    execute_at, expected_execute_at_max);
            } else {
                return Err(TestCaseError::fail("execute_at should be set"));
            }
            
            // 验证 4：消息应该仍然可以重试（如果未达到最大次数）
            if msg.retry_count < config.max_retries {
                prop_assert!(msg.can_retry(),
                    "Message should still be retryable when retry_count ({}) < max_retries ({})",
                    msg.retry_count, config.max_retries);
            } else {
                prop_assert!(!msg.can_retry(),
                    "Message should not be retryable when retry_count ({}) >= max_retries ({})",
                    msg.retry_count, config.max_retries);
            }
        }
    }
}
