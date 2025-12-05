// examples/test_blocking.rs
// 简单测试阻塞消费

use redis_stream::{
    create_client_from_config, Consumer, Message, Producer, QueueConfig, QueueManager,
    config::ConsumerOptions,
};
use anyhow::Result;
use std::thread;
use std::time::Duration;

fn main() -> Result<()> {
    println!("🚀 测试阻塞消费\n");

    let stream_name = "test_blocking_stream";
    let group_name = "test_group";
    
    let config = QueueConfig::new(stream_name, group_name, "test_consumer")
        .with_redis_url("redis://127.0.0.1:6379")
        .with_db(0);
    
    let client = create_client_from_config(&config)?;
    let manager = QueueManager::new(client.clone());
    
    // 清理并初始化
    println!("=== 清理旧数据 ===");
    let _ = manager.delete_stream(stream_name);
    
    println!("\n=== 创建消费者组 ===");
    manager.create_group(stream_name, group_name)?;
    
    // 先发送几条消息
    println!("\n=== 发送测试消息 ===");
    let producer = Producer::new(client.clone(), stream_name);
    
    for i in 1..=3 {
        let message = Message::new(format!("msg_{}", i), format!("测试消息 {}", i));
        producer.send(&message)?;
    }
    
    println!("✅ 已发送 3 条消息\n");
    
    // 创建消费者
    println!("=== 测试非阻塞读取 ===");
    let consumer = Consumer::new(client.clone(), config.clone());
    let options = ConsumerOptions::non_blocking(10);
    
    let messages = consumer.read_messages(&options)?;
    println!("非阻塞读取到 {} 条消息", messages.len());
    
    for msg in &messages {
        println!("  - {}: {}", msg.stream_id, msg.message.content);
        consumer.acknowledge(&msg.stream_id)?;
    }
    
    // 测试阻塞读取
    println!("\n=== 测试阻塞读取（等待 5 秒） ===");
    println!("💡 5 秒内不会有新消息，应该超时返回空数组\n");
    
    let blocking_options = ConsumerOptions::blocking(5000);
    let start = std::time::Instant::now();
    let messages = consumer.read_messages(&blocking_options)?;
    let elapsed = start.elapsed();
    
    println!("阻塞读取返回 {} 条消息，耗时 {:?}", messages.len(), elapsed);
    
    // 启动生产者线程
    println!("\n=== 启动生产者线程（2 秒后发送消息） ===");
    let producer_client = client.clone();
    let producer_stream = stream_name.to_string();
    
    thread::spawn(move || {
        thread::sleep(Duration::from_secs(2));
        let producer = Producer::new(producer_client, producer_stream);
        let message = Message::new("delayed_msg", "延迟发送的消息");
        let _ = producer.send(&message);
    });
    
    // 阻塞等待新消息
    println!("=== 阻塞等待新消息（最多 10 秒） ===");
    let blocking_options = ConsumerOptions::blocking(10000);
    let start = std::time::Instant::now();
    let messages = consumer.read_messages(&blocking_options)?;
    let elapsed = start.elapsed();
    
    println!("收到 {} 条消息，耗时 {:?}", messages.len(), elapsed);
    
    for msg in &messages {
        println!("  - {}: {}", msg.stream_id, msg.message.content);
        consumer.acknowledge(&msg.stream_id)?;
    }
    
    println!("\n✅ 测试完成");
    
    Ok(())
}
