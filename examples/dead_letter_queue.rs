// examples/dead_letter_queue.rs
use redis_stream::{create_client, DeadLetterQueue, Message, RetryConfig};
use anyhow::Result;

fn main() -> Result<()> {
    println!("=== 死信队列示例 ===\n");

    // 创建 Redis 客户端
    let client = create_client("redis://127.0.0.1:6379")?;

    // 创建死信队列管理器
    let dlq = DeadLetterQueue::new(client, "task_queue:dlq");

    // 示例 1：添加消息到死信队列
    println!("1. 添加消息到死信队列");
    let mut msg = Message::new("failed-task-1", "process order")
        .with_retry_config(RetryConfig {
            max_retries: 3,
            initial_delay: 1,
            backoff_multiplier: 2.0,
            timeout: Some(30),
        });

    // 模拟多次重试失败
    msg.record_retry_failure("Connection timeout".to_string());
    msg.record_retry_failure("Service unavailable".to_string());
    msg.record_retry_failure("Internal server error".to_string());

    let dlq_id = dlq.add(&msg)?;
    println!("   消息已添加到死信队列，ID: {}\n", dlq_id);

    // 示例 2：列出死信队列中的消息
    println!("2. 列出死信队列中的消息");
    let messages = dlq.list(10)?;
    println!("   死信队列中有 {} 条消息:", messages.len());
    for msg in &messages {
        println!("   - ID: {}, 内容: {}, 重试次数: {}", 
            msg.stream_id, msg.message.content, msg.message.retry_count);
        
        if let Some(history) = &msg.message.retry_history {
            println!("     重试历史:");
            for attempt in &history.attempts {
                println!("       尝试 {}: {}", attempt.attempt, attempt.error);
            }
        }
    }
    println!();

    // 示例 3：重新处理死信消息（重置重试计数器）
    if !messages.is_empty() {
        let first_msg_id = &messages[0].stream_id;
        println!("3. 重新处理死信消息（重置重试）");
        println!("   重新入队消息: {}", first_msg_id);
        dlq.requeue(first_msg_id, true)?;
        println!("   消息已重新入队\n");
    }

    // 示例 4：删除死信消息
    println!("4. 删除死信消息");
    let messages = dlq.list(10)?;
    for msg in &messages {
        println!("   删除消息: {}", msg.stream_id);
        dlq.delete(&msg.stream_id)?;
    }
    println!();

    println!("=== 示例完成 ===");
    Ok(())
}
