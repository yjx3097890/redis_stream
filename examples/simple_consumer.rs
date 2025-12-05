// examples/simple_consumer.rs
// 演示：简单的消息消费者（配合 simple_producer 使用）
// 运行方式：cargo run --example simple_consumer

use redis_stream::{
    create_client_from_config, Consumer, QueueConfig, QueueManager,
    config::ConsumerOptions,
};
use anyhow::Result;

fn main() -> Result<()> {
    println!("🚀 Redis Stream 简单消费者\n");

    let stream_name = "interactive_stream";
    let group_name = "interactive_group";
    let consumer_name = "consumer_1";
    
    // 创建配置
    let config = QueueConfig::new(stream_name, group_name, consumer_name)
        .with_redis_url("redis://127.0.0.1:6379")
        .with_db(0);
    
    let client = create_client_from_config(&config)?;
    let manager = QueueManager::new(client.clone());
    
    // 创建消费者组
    println!("=== 初始化 ===");
    manager.create_group(stream_name, group_name)?;
    
    println!("\n✅ 已连接到 Redis");
    println!("📥 Stream: {}", stream_name);
    println!("👥 Group: {}", group_name);
    println!("🔵 Consumer: {}", consumer_name);
    println!("\n🔄 开始监听消息（按 Ctrl+C 退出）...\n");
    
    // 创建消费者
    let consumer = Consumer::new(client, config);
    
    // 阻塞模式：等待 10 秒，每次最多 10 条
    let options = ConsumerOptions::blocking(10000);
    
    let mut total_processed = 0;
    
    // 持续监听
    consumer.consume_blocking(options, |msg| {
        total_processed += 1;
        
        println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        println!("📨 收到消息 #{}", total_processed);
        println!("   Stream ID: {}", msg.stream_id);
        println!("   消息 ID: {}", msg.message.id);
        println!("   内容: {}", msg.message.content);
        
        // 显示扩展字段
        if !msg.message.extra.is_empty() {
            println!("   扩展字段:");
            for (key, value) in &msg.message.extra {
                println!("     - {}: {}", key, value);
            }
        }
        
        println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n");
        
        Ok(())
    })?;
    
    Ok(())
}
