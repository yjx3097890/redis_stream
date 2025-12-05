// examples/failure_handling.rs
// 演示消息失败处理和重试机制

use redis_stream::{create_client, QueueConfig, QueueManager, Producer, Consumer, Message, RetryConfig};
use redis_stream::config::ConsumerOptions;
use anyhow::Result;

fn main() -> Result<()> {
    println!("=== 消息失败处理和重试示例 ===\n");

    // 连接 Redis
    let client = create_client("redis://127.0.0.1:6379/")?;
    
    // 配置队列
    let queue_config = QueueConfig::new(
        "test_failure_queue",
        "test_group",
        "consumer_1"
    );

    // 创建生产者、消费者和管理器
    let producer = Producer::new(client.clone(), &queue_config.stream_name);
    let consumer = Consumer::new(client.clone(), queue_config.clone());
    let manager = QueueManager::new(client.clone());

    // 创建消费者组（如果不存在）
    manager.create_group(&queue_config.stream_name, &queue_config.group_name)?;

    // 发送一条带重试配置的消息
    let retry_config = RetryConfig {
        max_retries: 3,
        initial_delay: 2,
        backoff_multiplier: 2.0,
        timeout: Some(10),
    };

    let message = Message::new("task-001", "处理订单")
        .with_retry_config(retry_config);

    let message_id = producer.send(&message)?;
    println!("✅ 已发送消息: {} (ID: {})\n", message.content, message_id);

    // 读取消息
    let options = ConsumerOptions {
        count: 1,
        block_ms: 1000,
        auto_ack: false,
    };

    let messages = consumer.read_messages(&options)?;
    
    if let Some(received_msg) = messages.first() {
        println!("📨 收到消息: {}\n", received_msg.message.content);

        // 检查超时
        if consumer.check_timeout(received_msg)? {
            println!("⏰ 消息处理超时！\n");
        }

        // 模拟处理失败
        println!("❌ 模拟处理失败...\n");
        consumer.handle_failure(received_msg, "数据库连接失败".to_string())?;

        println!("\n✅ 失败处理完成！");
        println!("   - 消息已记录失败原因");
        println!("   - 如果未达到最大重试次数，消息将被重新调度");
        println!("   - 如果达到最大重试次数，消息将移至死信队列");
    } else {
        println!("⚠️  未读取到消息");
    }

    Ok(())
}
