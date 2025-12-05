// examples/consume_with_retry.rs
// 演示使用 consume_with_retry() 方法进行自动重试处理

use redis_stream::{create_client, QueueConfig, QueueManager, Producer, Consumer, Message, RetryConfig};
use redis_stream::config::ConsumerOptions;
use anyhow::Result;
use std::sync::{Arc, Mutex};

fn main() -> Result<()> {
    println!("=== consume_with_retry() 自动重试示例 ===\n");

    // 连接 Redis
    let client = create_client("redis://127.0.0.1:6379/")?;
    
    // 配置队列
    let queue_config = QueueConfig::new(
        "test_retry_queue",
        "test_group",
        "consumer_retry"
    );

    // 创建生产者、消费者和管理器
    let producer = Producer::new(client.clone(), &queue_config.stream_name);
    let consumer = Consumer::new(client.clone(), queue_config.clone());
    let manager = QueueManager::new(client.clone());

    // 创建消费者组（如果不存在）
    manager.create_group(&queue_config.stream_name, &queue_config.group_name)?;

    // 发送测试消息
    println!("📤 发送测试消息...\n");
    
    // 消息1：带延迟和重试配置
    let retry_config = RetryConfig {
        max_retries: 3,
        initial_delay: 2,
        backoff_multiplier: 2.0,
        timeout: Some(5),
    };

    let message1 = Message::new("task-001", "处理订单-会失败2次")
        .with_delay(1)  // 1秒后执行
        .with_retry_config(retry_config.clone());
    producer.send(&message1)?;
    println!("✅ 已发送消息1: {} (延迟1秒)", message1.content);

    // 消息2：仅重试配置
    let message2 = Message::new("task-002", "发送邮件-会成功")
        .with_retry_config(retry_config.clone());
    producer.send(&message2)?;
    println!("✅ 已发送消息2: {}", message2.content);

    // 消息3：会超时的消息
    let timeout_config = RetryConfig {
        max_retries: 2,
        initial_delay: 1,
        backoff_multiplier: 2.0,
        timeout: Some(1),  // 1秒超时
    };
    let message3 = Message::new("task-003", "长时间任务-会超时")
        .with_retry_config(timeout_config);
    producer.send(&message3)?;
    println!("✅ 已发送消息3: {}\n", message3.content);

    // 使用计数器跟踪处理次数
    let attempt_counter = Arc::new(Mutex::new(std::collections::HashMap::new()));
    let counter_clone = attempt_counter.clone();

    // 配置消费选项
    let options = ConsumerOptions {
        count: 10,
        block_ms: 2000,
        auto_ack: false,
    };

    println!("🔄 开始使用 consume_with_retry() 监听消息...\n");
    println!("提示：按 Ctrl+C 停止\n");

    // 使用 consume_with_retry() 方法
    // 此方法会自动处理：
    // 1. 延迟消息过滤
    // 2. 超时检测
    // 3. 失败自动重试
    // 4. 达到最大重试次数后移至死信队列
    consumer.consume_with_retry(options, move |msg| {
        let message_id = msg.message.id.clone();
        let content = msg.message.content.clone();
        
        // 记录处理次数
        let mut counter = counter_clone.lock().unwrap();
        let count = counter.entry(message_id.clone()).or_insert(0);
        *count += 1;
        let attempt = *count;
        drop(counter);

        println!("📨 处理消息: {} (第{}次尝试)", content, attempt);

        // 模拟不同的处理场景
        if content.contains("会失败2次") {
            if attempt <= 2 {
                println!("   ❌ 模拟失败 (尝试 {}/3)", attempt);
                return Err(anyhow::anyhow!("模拟失败"));
            } else {
                println!("   ✅ 第3次尝试成功！");
                return Ok(());
            }
        } else if content.contains("会成功") {
            println!("   ✅ 处理成功");
            return Ok(());
        } else if content.contains("会超时") {
            println!("   ⏱️  模拟长时间处理（会触发超时）...");
            std::thread::sleep(std::time::Duration::from_secs(2));
            println!("   ✅ 处理完成（但可能已超时）");
            return Ok(());
        }

        Ok(())
    })?;

    Ok(())
}
