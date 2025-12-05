// examples/delayed_message.rs
// 演示延迟消息和重试配置的使用

use redis_stream::{Message, RetryConfig};

fn main() {
    println!("=== 延迟消息和重试配置示例 ===\n");

    // 示例 1：仅延迟执行
    let msg1 = Message::new("task-1", "process order")
        .with_delay(300); // 5 分钟后执行
    
    println!("示例 1 - 仅延迟执行:");
    println!("  消息 ID: {}", msg1.id);
    println!("  延迟执行时间: {:?}", msg1.execute_at);
    println!("  是否准备执行: {}", msg1.is_ready_to_execute());
    println!();

    // 示例 2：仅重试配置
    let msg2 = Message::new("task-2", "send email")
        .with_retry_config(RetryConfig {
            max_retries: 5,
            initial_delay: 2,
            backoff_multiplier: 2.0,
            timeout: Some(30),
        });
    
    println!("示例 2 - 仅重试配置:");
    println!("  消息 ID: {}", msg2.id);
    println!("  重试配置: {:?}", msg2.retry_config);
    println!("  可以重试: {}", msg2.can_retry());
    println!("  下次重试延迟: {:?} 秒", msg2.next_retry_delay());
    println!();

    // 示例 3：既延迟又重试（链式调用）
    let msg3 = Message::new("task-3", "generate report")
        .with_delay(600) // 10 分钟后执行
        .with_retry_config(RetryConfig::default()); // 使用默认重试策略
    
    println!("示例 3 - 延迟 + 重试:");
    println!("  消息 ID: {}", msg3.id);
    println!("  延迟执行时间: {:?}", msg3.execute_at);
    println!("  重试配置: {:?}", msg3.retry_config);
    println!();

    // 示例 4：记录重试失败
    let mut msg4 = Message::new("task-4", "backup database")
        .with_retry_config(RetryConfig {
            max_retries: 3,
            initial_delay: 5,
            backoff_multiplier: 3.0,
            timeout: Some(300),
        });
    
    println!("示例 4 - 重试失败记录:");
    println!("  初始重试次数: {}", msg4.retry_count);
    
    // 模拟三次失败
    msg4.record_retry_failure("Connection timeout".to_string());
    println!("  第 1 次失败后 - 重试次数: {}, 可以重试: {}, 下次延迟: {:?} 秒", 
             msg4.retry_count, msg4.can_retry(), msg4.next_retry_delay());
    
    msg4.record_retry_failure("Database locked".to_string());
    println!("  第 2 次失败后 - 重试次数: {}, 可以重试: {}, 下次延迟: {:?} 秒", 
             msg4.retry_count, msg4.can_retry(), msg4.next_retry_delay());
    
    msg4.record_retry_failure("Out of memory".to_string());
    println!("  第 3 次失败后 - 重试次数: {}, 可以重试: {}, 下次延迟: {:?}", 
             msg4.retry_count, msg4.can_retry(), msg4.next_retry_delay());
    
    if let Some(history) = &msg4.retry_history {
        println!("\n  重试历史:");
        for attempt in &history.attempts {
            println!("    - 第 {} 次: {} (时间戳: {})", 
                     attempt.attempt, attempt.error, attempt.timestamp);
        }
    }
    println!();

    // 示例 5：序列化和反序列化
    let msg5 = Message::new("task-5", "test serialization")
        .with_delay(100)
        .with_retry_config(RetryConfig::default());
    
    println!("示例 5 - 序列化/反序列化:");
    let redis_map = msg5.to_redis_map();
    println!("  序列化后的字段数: {}", redis_map.len());
    println!("  包含 execute_at: {}", redis_map.contains_key("execute_at"));
    println!("  包含 retry_config: {}", redis_map.contains_key("retry_config"));
    println!();

    println!("=== 示例完成 ===");
}
