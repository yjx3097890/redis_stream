// examples/simple_blocking.rs
// 最简单的阻塞消费示例

use redis_stream::{
    create_client_from_config, Consumer, Message, Producer, QueueConfig, QueueManager,
    config::ConsumerOptions,
};
use anyhow::Result;

fn main() -> Result<()> {
    println!("🚀 简单阻塞消费示例\n");

    let stream_name = "simple_blocking_stream";
    let group_name = "simple_group";
    
    let config = QueueConfig::new(stream_name, group_name, "consumer_1")
        .with_redis_url("redis://127.0.0.1:6379")
        .with_db(0);
    
    let client = create_client_from_config(&config)?;
    let manager = QueueManager::new(client.clone());
    
    // 清理并初始化
    println!("=== 初始化 ===");
    let _ = manager.delete_stream(stream_name);
    manager.create_group(stream_name, group_name)?;
    
    // 发送 3 条消息
    println!("\n=== 发送消息 ===");
    let producer = Producer::new(client.clone(), stream_name);
    
    for i in 1..=3 {
        let msg = Message::new(format!("msg_{}", i), format!("消息 {}", i));
        producer.send(&msg)?;
    }
    
    println!("✅ 已发送 3 条消息\n");
    
    // 创建消费者并读取
    println!("=== 消费消息 ===");
    let consumer = Consumer::new(client, config);
    let options = ConsumerOptions::non_blocking(10);
    
    let messages = consumer.read_messages(&options)?;
    println!("📥 读取到 {} 条消息\n", messages.len());
    
    for msg in &messages {
        println!("  - {}: {}", msg.stream_id, msg.message.content);
        consumer.acknowledge(&msg.stream_id)?;
    }
    
    println!("\n✅ 完成");
    
    Ok(())
}
