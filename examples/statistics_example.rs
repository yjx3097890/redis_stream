// examples/statistics_example.rs
use redis_stream::{create_client, QueueConfig, Producer, Consumer, StatisticsManager, Message, RetryConfig};
use redis_stream::config::ConsumerOptions;
use anyhow::Result;

fn main() -> Result<()> {
    println!("=== 统计信息示例 ===\n");

    // 1. 创建 Redis 客户端
    let client = create_client("redis://127.0.0.1:6379")?;
    
    // 2. 配置队列
    let config = QueueConfig {
        redis_url: "redis://127.0.0.1:6379".to_string(),
        stream_name: "stats_test_queue".to_string(),
        group_name: "stats_test_group".to_string(),
        consumer_name: "stats_consumer".to_string(),
        username: None,
        password: None,
        db: None,
    };

    // 3. 创建生产者和消费者
    let producer = Producer::new(client.clone(), &config.stream_name);
    let consumer = Consumer::new(client.clone(), config.clone());
    
    // 4. 创建统计信息管理器
    let stats_manager = StatisticsManager::new(client.clone(), &config.stream_name);

    println!("📤 发送测试消息...\n");

    // 5. 发送一些带重试配置的消息
    for i in 1..=5 {
        let msg = Message::new(
            format!("msg-{}", i),
            format!("测试消息 {}", i)
        )
        .with_retry_config(RetryConfig {
            max_retries: 3,
            initial_delay: 1,
            backoff_multiplier: 2.0,
            timeout: Some(30),
        });
        
        producer.send(&msg)?;
        println!("✅ 已发送消息: msg-{}", i);
    }

    println!("\n📊 查询初始统计信息...\n");

    // 6. 查询统计信息
    let stats = stats_manager.get_statistics()?;
    println!("总重试次数: {}", stats.total_retries);
    println!("死信队列消息数: {}", stats.dlq_message_count);

    println!("\n📥 消费消息并模拟失败...\n");

    // 7. 消费消息并模拟一些失败
    let options = ConsumerOptions {
        count: 5,
        block_ms: 1000,
        auto_ack: false,
    };

    let messages = consumer.read_messages(&options)?;
    
    for (i, msg) in messages.iter().enumerate() {
        if i % 2 == 0 {
            // 模拟失败
            println!("❌ 模拟消息失败: {}", msg.stream_id);
            consumer.handle_failure(msg, format!("模拟错误 {}", i))?;
        } else {
            // 成功处理
            println!("✅ 成功处理消息: {}", msg.stream_id);
            consumer.acknowledge(&msg.stream_id)?;
        }
    }

    println!("\n📊 查询更新后的统计信息...\n");

    // 8. 再次查询统计信息
    let stats = stats_manager.get_statistics()?;
    println!("总重试次数: {}", stats.total_retries);
    println!("死信队列消息数: {}", stats.dlq_message_count);

    println!("\n✅ 统计信息示例完成！");

    Ok(())
}
