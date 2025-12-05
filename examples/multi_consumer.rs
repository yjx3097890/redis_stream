// examples/multi_consumer.rs
// 演示：多消费者并发处理消息
// 运行方式：cargo run --example multi_consumer

use redis_stream::{
    create_client_from_config, Consumer, Message, Producer, QueueConfig, QueueManager,
    config::ConsumerOptions,
};
use anyhow::Result;
use std::thread;
use std::time::Duration;

fn main() -> Result<()> {
    println!("🚀 Redis Stream 多消费者示例\n");

    let stream_name = "multi_consumer_stream";
    let group_name = "worker_group";
    
    // 创建基础配置
    let base_config = QueueConfig::new(stream_name, group_name, "temp")
        .with_redis_url("redis://127.0.0.1:6379")
        .with_db(0);
    
    let client = create_client_from_config(&base_config)?;
    let manager = QueueManager::new(client.clone());
    
    // 初始化
    println!("=== 初始化 ===");
    manager.create_group(stream_name, group_name)?;
    
    // 先发送一批消息
    println!("\n=== 发送测试消息 ===");
    let producer = Producer::new(client.clone(), stream_name);
    
    for i in 1..=20 {
        let message = Message::new(
            format!("job_{}", i),
            format!("任务 #{}", i)
        ).with_field("job_type", if i % 3 == 0 { "heavy" } else { "light" });
        
        producer.send(&message)?;
    }
    
    println!("✅ 已发送 20 条消息\n");
    
    // 启动多个消费者线程
    println!("=== 启动 3 个消费者 ===\n");
    
    let mut handles = vec![];
    
    for worker_id in 1..=3 {
        let worker_config = QueueConfig::new(
            stream_name,
            group_name,
            format!("worker_{}", worker_id)
        ).with_redis_url("redis://127.0.0.1:6379")
         .with_db(0);
        
        let worker_client = create_client_from_config(&worker_config)?;
        
        let handle = thread::spawn(move || -> Result<()> {
            let consumer = Consumer::new(worker_client, worker_config.clone());
            
            // 非阻塞模式，快速轮询
            let options = ConsumerOptions::non_blocking(5);
            
            let mut processed = 0;
            
            println!("🔵 Worker {} 启动", worker_id);
            
            // 持续处理消息
            loop {
                let messages = consumer.read_messages(&options)?;
                
                if messages.is_empty() {
                    // 没有消息时短暂休眠
                    thread::sleep(Duration::from_millis(100));
                    continue;
                }
                
                for msg in messages {
                    processed += 1;
                    
                    println!("🔵 Worker {} 处理: {} (总计: {})", 
                        worker_id, msg.message.content, processed);
                    
                    // 模拟处理时间
                    let job_type = msg.message.extra.get("job_type");
                    let delay = if job_type == Some(&"heavy".to_string()) {
                        Duration::from_millis(800)
                    } else {
                        Duration::from_millis(300)
                    };
                    
                    thread::sleep(delay);
                    
                    // 确认消息
                    consumer.acknowledge(&msg.stream_id)?;
                }
                
                // 处理完 10 条后退出
                if processed >= 10 {
                    println!("✅ Worker {} 完成任务，已处理 {} 条", worker_id, processed);
                    break;
                }
            }
            
            Ok(())
        });
        
        handles.push(handle);
    }
    
    // 等待所有消费者完成
    for handle in handles {
        handle.join().unwrap()?;
    }
    
    // 显示最终统计
    println!("\n=== 最终统计 ===");
    let (total, unread, pending) = manager.get_message_stats(stream_name, group_name)?;
    println!("总消息数: {}", total);
    println!("未读取: {}", unread);
    println!("待确认: {}", pending);
    println!("已处理: {}", total - unread - pending);
    
    println!("\n✅ 所有消费者已完成");
    
    Ok(())
}
