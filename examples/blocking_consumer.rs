// examples/blocking_consumer.rs
// 演示：持续监听消息（阻塞模式）+ 失败处理
// 运行方式：cargo run --example blocking_consumer

use redis_stream::{
    create_client_from_config, Consumer, Message, Producer, QueueConfig, QueueManager,
    config::ConsumerOptions,
};
use anyhow::Result;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    println!("🚀 Redis Stream 阻塞消费示例（使用 consume_blocking）\n");

    let stream_name = "blocking_demo_stream";
    let group_name = "blocking_demo_group";
    
    let config = QueueConfig::new(stream_name, group_name, "blocking_consumer")
        .with_redis_url("redis://127.0.0.1:6379")
        .with_db(0);
    
    let client = create_client_from_config(&config)?;
    let manager = QueueManager::new(client.clone());
    
    // 初始化
    println!("=== 初始化 ===");
    let _ = manager.delete_stream(stream_name);
    manager.create_group(stream_name, group_name)?;
    
    // 启动生产者线程
    let producer_client = client.clone();
    let producer_stream = stream_name.to_string();
    
    println!("\n=== 启动生产者线程 ===");
    println!("⏳ 将在 2 秒后开始发送消息...\n");
    
    thread::spawn(move || {
        thread::sleep(Duration::from_secs(2));
        
        let producer = Producer::new(producer_client, producer_stream);
        
        for i in 1..=10 {
            let message = Message::new(
                format!("task_{}", i),
                format!("处理任务 #{}", i)
            ).with_field("priority", if i % 2 == 0 { "high" } else { "normal" });
            
            if let Err(e) = producer.send(&message) {
                eprintln!("❌ 发送消息失败: {}", e);
            }
            
            thread::sleep(Duration::from_secs(1));
        }
        
        println!("\n✅ 生产者：所有消息已发送完毕");
    });
    
    // 启动消费者（使用 consume_blocking_async 方法）
    println!("=== 启动消费者（使用 consume_blocking_async） ===");
    println!("💡 使用异步回调函数处理消息");
    println!("💡 第 3 和第 5 条消息将模拟处理失败\n");
    
    let consumer = Consumer::new(client.clone(), config);
    let options = ConsumerOptions::blocking(5000).with_count(3);
    
    // 使用共享状态跟踪处理进度
    let processed_count = Arc::new(Mutex::new(0));
    let failed_count = Arc::new(Mutex::new(0));
    
    let count_clone = processed_count.clone();
    let failed_clone = failed_count.clone();
    let stats_client = client.clone();
    let stream_clone = stream_name.to_string();
    let group_clone = group_name.to_string();
    
    // 启动统计线程
    thread::spawn(move || {
        thread::sleep(Duration::from_secs(15));
        
        println!("\n=== 最终统计 ===");
        let processed = *count_clone.lock().unwrap();
        let failed = *failed_clone.lock().unwrap();
        
        let stats_manager = QueueManager::new(stats_client);
        if let Ok((total, unread, pending)) = stats_manager.get_message_stats(&stream_clone, &group_clone) {
            println!("📊 总处理数: {}", processed);
            println!("📊 成功数: {}", processed - failed);
            println!("📊 失败数: {}", failed);
            println!("📊 Stream 总消息数: {}", total);
            println!("📊 未读取消息数: {}", unread);
            println!("📊 待确认消息数: {} (处理失败未确认的消息)", pending);
            println!("📊 已确认消息数: {}", total - unread - pending);
            
            if pending > 0 {
                println!("\n💡 提示：待确认的消息可以通过以下方式处理：");
                println!("   1. 使用 read_pending_messages() 重新读取");
                println!("   2. 消费者重启后会自动看到这些消息");
                println!("   3. 使用 XCLAIM 命令转移给其他消费者");
            }
        }
        
        std::process::exit(0);
    });
    
    // 使用 consume_blocking_async 持续监听（异步版本）
    consumer.consume_blocking_async(options, move |msg| {
        let processed_count = processed_count.clone();
        let failed_count = failed_count.clone();
        
        async move {
            let mut count = processed_count.lock().unwrap();
            *count += 1;
            let current_count = *count;
            drop(count);
            
            println!("\n📦 处理消息 #{}: {}", current_count, msg.message.content);
            println!("   Stream ID: {}", msg.stream_id);
            if let Some(priority) = msg.message.extra.get("priority") {
                println!("   优先级: {}", priority);
            }
            
            // 模拟异步处理（使用 tokio::time::sleep）
            tokio::time::sleep(Duration::from_millis(300)).await;
            
            // 模拟第 3 和第 5 条消息处理失败
            if current_count == 3 || current_count == 5 {
                println!("   ❌ 处理失败！返回错误");
                println!("   💡 说明：consume_blocking_async 会捕获错误并继续处理下一条");
                println!("   💡 说明：失败的消息不会被确认，保留在 PENDING 状态");
                
                let mut failed = failed_count.lock().unwrap();
                *failed += 1;
                
                // 返回错误，消息不会被确认
                return Err(anyhow::anyhow!("模拟的处理错误"));
            }
            
            // 模拟异步 API 调用
            if current_count % 2 == 0 {
                println!("   🌐 模拟异步 API 调用...");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            
            println!("   ✅ 处理完成");
            
            Ok(())
        }
    }).await?;
    
    Ok(())
}
