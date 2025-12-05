// examples/simple_producer.rs
// 演示：简单的消息生产者
// 运行方式：cargo run --example simple_producer

use redis_stream::{create_client, Message, Producer};
use anyhow::Result;
use std::io::{self, Write};

fn main() -> Result<()> {
    println!("🚀 Redis Stream 简单生产者\n");

    // 连接 Redis
    let client = create_client("redis://127.0.0.1:6379/")?;
    let stream_name = "interactive_stream";
    let producer = Producer::new(client, stream_name);
    
    println!("✅ 已连接到 Redis");
    println!("📤 Stream: {}", stream_name);
    println!("\n输入消息内容（输入 'quit' 退出）:\n");
    
    let stdin = io::stdin();
    let mut message_count = 0;
    
    loop {
        print!("消息 > ");
        io::stdout().flush()?;
        
        let mut input = String::new();
        stdin.read_line(&mut input)?;
        let content = input.trim();
        
        if content.is_empty() {
            continue;
        }
        
        if content == "quit" {
            break;
        }
        
        message_count += 1;
        
        // 创建消息
        let message = Message::new(
            format!("msg_{}", message_count),
            content
        ).with_field("sender", "interactive_producer")
         .with_field("timestamp", &chrono::Utc::now().to_rfc3339());
        
        // 发送消息
        match producer.send(&message) {
            Ok(msg_id) => {
                println!("✅ 已发送 [{}]", msg_id);
            }
            Err(e) => {
                eprintln!("❌ 发送失败: {}", e);
            }
        }
        
        println!();
    }
    
    println!("\n📊 总共发送了 {} 条消息", message_count);
    println!("👋 再见！");
    
    Ok(())
}
