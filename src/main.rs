// src/main.rs
use redis_stream::{
    create_client_from_config, Consumer, Message, Producer, QueueConfig, QueueManager,
    config::ConsumerOptions,
};
use anyhow::Result;
use std::time::Duration;

/// 主函数（使用 anyhow 处理错误）
fn main() -> Result<()> {
    println!("🚀 Redis Stream 消息队列示例\n");

    // ---------- 初始化阶段 ----------
    // 方式 1: 直接使用 URL 创建客户端
    // let redis_url = "redis://127.0.0.1:6379/";
    // let client = create_client(redis_url)?;

    // 方式 2: 使用 QueueConfig 创建客户端（支持用户名、密码、数据库配置）
    let stream_name = "my_stream";
    let group_name = "my_group";
    
    let config = QueueConfig::new(stream_name, group_name, "consumer_1")
        .with_redis_url("redis://127.0.0.1:6379")
        // 可选：添加认证信息
        // .with_username("myuser")
        // .with_password("mypassword")
        .with_db(0);
    
    // 从配置创建 Redis 客户端
    let client = create_client_from_config(&config)?;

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
    println!("\n=== 3. 消费消息（演示待处理消息机制） ===");
    let consumer = Consumer::new(client.clone(), config.clone());

    // 非阻塞读取配置（每次最多 3 条）
    let options = ConsumerOptions::non_blocking(3);
    let messages = consumer.read_messages(&options)?;
    
    println!("第一次读取: 收到 {} 条消息", messages.len());
    
    // 检查待处理消息（读取后未确认）
    let pending_after_read = manager.get_pending_summary(stream_name, group_name)?;
    println!("📊 读取后待处理消息: {} 条（已读取但未确认）", pending_after_read);
    
    // 手动确认所有消息
    for msg in &messages {
        consumer.acknowledge(&msg.stream_id)?;
    }
    
    // 检查待处理消息（确认后）
    let pending_after_ack = manager.get_pending_summary(stream_name, group_name)?;
    println!("📊 确认后待处理消息: {} 条（已确认，从 PENDING 移除）", pending_after_ack);
    
    // 显示详细统计
    let (total, unread, pending) = manager.get_message_stats(stream_name, group_name)?;
    println!("📊 当前状态: 总 {} 条 | 未读 {} 条 | 待确认 {} 条 | 已确认 {} 条", 
        total, unread, pending, total - unread - pending);

    // ---------- 继续消费剩余消息 ----------
    println!("\n=== 4. 继续消费剩余消息 ===");
    let remaining_messages = consumer.read_messages(&options)?;
    println!("第二次读取: 收到 {} 条剩余消息", remaining_messages.len());
    
    // 检查待处理消息（读取后未确认）
    let pending_before_final_ack = manager.get_pending_summary(stream_name, group_name)?;
    println!("📊 读取后待处理消息: {} 条", pending_before_final_ack);
    
    // 演示：不确认这些消息，而是尝试重新读取
    println!("\n=== 演示：重新读取待处理消息 ===");
    println!("💡 说明：使用 '>' 读取新消息时，不会返回待处理消息");
    let new_messages = consumer.read_messages(&options)?;
    println!("使用 '>' 读取: 收到 {} 条新消息", new_messages.len());
    
    println!("\n💡 说明：使用 '0' 可以重新读取待处理消息");
    let pending_messages = consumer.read_pending_messages(&options)?;
    println!("使用 '0' 读取: 收到 {} 条待处理消息", pending_messages.len());
    
    // 现在确认所有消息
    println!("\n确认所有待处理消息...");
    for msg in &remaining_messages {
        consumer.acknowledge(&msg.stream_id)?;
    }
    
    // 最终检查
    let final_pending = manager.get_pending_summary(stream_name, group_name)?;
    println!("📊 最终待处理消息: {} 条（所有消息已确认）", final_pending);

    // ---------- 管理操作示例 ----------
    println!("\n=== 5. 管理信息查看 ===");
    
    // 获取详细统计信息
    let (total, unread, pending) = manager.get_message_stats(stream_name, group_name)?;
    println!("📊 消息统计:");
    println!("   - Stream 总消息数: {}", total);
    println!("   - 未读取消息数: {}", unread);
    println!("   - 待确认消息数: {}", pending);
    println!("   - 已确认消息数: {}", total - unread - pending);
    
    let group_info = manager.get_group_info(stream_name)?;
    println!("\n消费者组详细信息: {:?}", group_info);

    // ---------- 清理阶段（示例） ----------
    println!("\n=== 6. 清理资源（示例） ===");
    // 以下操作根据实际需求启用
    // manager.trim_stream(stream_name, 1000, true)?; // 裁剪 Stream
    // manager.delete_consumer(stream_name, group_name, "consumer_1")?;
    // manager.delete_group(stream_name, group_name)?;
    // manager.delete_stream(stream_name)?;

    println!("\n✅ 示例执行完成！");
    Ok(())
}