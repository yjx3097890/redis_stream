// src/main.rs
use redis_stream_demo::{
    create_client, Consumer, Message, Producer, QueueConfig, QueueManager,
    config::ConsumerOptions,
};
use anyhow::Result;
use std::time::Duration;

/// 主函数（使用 anyhow 处理错误）
fn main() -> Result<()> {
    println!("🚀 Redis Stream 消息队列示例\n");

    // ---------- 初始化阶段 ----------
    // Redis 连接配置
    let redis_url = "redis://127.0.0.1:6379/";
    let stream_name = "my_stream";
    let group_name = "my_group";

    // 创建 Redis 客户端（使用连接池）
    let client = create_client(redis_url)?;

    // 初始化队列管理器
    let manager = QueueManager::new(client.clone());
    println!("=== 1. 创建消费者组 ===");
    manager.create_group(stream_name, group_name)?;

    // ---------- 生产消息阶段 ----------
    println!("\n=== 2. 生产测试消息 ===");
    let producer = Producer::new(client.clone(), stream_name);
    
    // 生产 5 条测试消息
    for i in 1..=5 {
        // 构建消息（使用链式调用添加扩展字段）
        let message = Message::new(
            format!("msg_{}", i),
            format!("这是第 {} 条测试消息", i)
        ).with_field("priority", "high")  // 添加优先级字段
         .with_field("source", "main");   // 添加来源字段
        
        // 发送消息
        producer.send(&message)?;
        // 间隔 100ms 模拟实际场景
        std::thread::sleep(Duration::from_millis(100));
    }

    // 验证 Stream 长度
    let stream_len = manager.get_stream_length(stream_name)?;
    println!("\n📊 当前 Stream 长度: {}", stream_len);

    // ---------- 消费消息阶段 ----------
    println!("\n=== 3. 消费消息 ===");
    let config = QueueConfig::new(stream_name, group_name, "consumer_1");
    let consumer = Consumer::new(client.clone(), config);

    // 非阻塞读取配置（每次最多 3 条）
    let options = ConsumerOptions::non_blocking(3);
    let messages = consumer.read_messages(&options)?;
    
    println!("收到 {} 条消息", messages.len());
    
    // 手动确认所有消息
    for msg in &messages {
        consumer.acknowledge(&msg.stream_id)?;
    }

    // ---------- 管理操作示例 ----------
    println!("\n=== 4. 管理操作演示 ===");
    // 查看消费者组信息
    let group_info = manager.get_group_info(stream_name)?;
    println!("消费者组信息: {:?}", group_info);

    // 查看待处理消息（应显示 0 条）
    let pending = manager.get_pending_summary(stream_name, group_name)?;
    println!("待处理消息统计: {:?}", pending);

    // ---------- 清理阶段（示例） ----------
    println!("\n=== 5. 清理资源（示例） ===");
    // 以下操作根据实际需求启用
    // manager.trim_stream(stream_name, 1000, true)?; // 裁剪 Stream
    // manager.delete_consumer(stream_name, group_name, "consumer_1")?;
    // manager.delete_group(stream_name, group_name)?;
    // manager.delete_stream(stream_name)?;

    println!("\n✅ 示例执行完成！");
    Ok(())
}