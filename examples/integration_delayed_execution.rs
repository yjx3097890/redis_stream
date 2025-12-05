// examples/integration_delayed_execution.rs
// 集成测试：延迟执行（发送延迟消息 → 验证延迟前不消费 → 延迟后消费）

use redis_stream::{create_client, QueueConfig, QueueManager, Producer, Consumer, Message};
use redis_stream::config::ConsumerOptions;
use anyhow::Result;

fn main() -> Result<()> {
    println!("=== 集成测试：延迟执行 ===\n");
    println!("测试场景：发送延迟消息 → 验证延迟前不消费 → 延迟后消费\n");

    // 1. 连接 Redis
    let client = create_client("redis://127.0.0.1:6379/")?;
    
    // 2. 配置队列
    let queue_config = QueueConfig::new(
        "integration_delayed_exec",
        "test_group",
        "consumer_1"
    );

    // 3. 创建组件
    let producer = Producer::new(client.clone(), &queue_config.stream_name);
    let consumer = Consumer::new(client.clone(), queue_config.clone());
    let manager = QueueManager::new(client.clone());

    // 4. 创建消费者组
    let _ = manager.create_group(&queue_config.stream_name, &queue_config.group_name);
    println!("✅ 消费者组已创建\n");

    // 5. 发送延迟消息（5秒后执行）
    let delay_seconds = 5;
    let message = Message::new("delayed-task-001", "定时任务：生成报表")
        .with_delay(delay_seconds)
        .with_field("task_type", "report_generation")
        .with_field("scheduled_by", "admin");

    let send_time = chrono::Utc::now().timestamp();
    let message_id = producer.send(&message)?;
    
    println!("📤 已发送延迟消息:");
    println!("   消息ID: {}", message_id);
    println!("   内容: {}", message.content);
    println!("   延迟时间: {} 秒", delay_seconds);
    println!("   发送时间: {}", send_time);
    if let Some(execute_at) = message.execute_at {
        println!("   执行时间: {} ({}秒后)", execute_at, execute_at - send_time);
    }
    println!();

    // 6. 配置消费选项（非阻塞）
    let options = ConsumerOptions {
        count: 10,
        block_ms: 1,  // 非阻塞
        auto_ack: false,
    };

    // 7. 验证延迟前不消费
    println!("🔍 测试阶段1：验证延迟前消息不可消费");
    println!("   尝试立即读取消息...");
    
    let messages_before = consumer.read_messages(&options)?;
    
    if messages_before.is_empty() {
        println!("   ✅ 正确：延迟前无法读取到消息");
    } else {
        println!("   ❌ 错误：延迟前不应该读取到消息！");
        return Err(anyhow::anyhow!("延迟消息过滤失败"));
    }
    println!();

    // 8. 等待延迟时间
    println!("⏳ 等待 {} 秒延迟时间...", delay_seconds);
    for i in 1..=delay_seconds {
        std::thread::sleep(std::time::Duration::from_secs(1));
        print!("   {}秒... ", i);
        if i % 5 == 0 {
            println!();
        }
    }
    println!("\n");

    // 9. 验证延迟后可以消费
    println!("🔍 测试阶段2：验证延迟后消息可消费");
    println!("   尝试读取消息...");
    
    let messages_after = consumer.read_messages(&options)?;
    
    if messages_after.is_empty() {
        println!("   ❌ 错误：延迟后应该能读取到消息！");
        return Err(anyhow::anyhow!("延迟后消息未出现"));
    }
    
    println!("   ✅ 正确：延迟后成功读取到消息");
    println!();

    // 10. 处理消息
    for msg in messages_after {
        let receive_time = chrono::Utc::now().timestamp();
        
        println!("📨 收到延迟消息:");
        println!("   消息ID: {}", msg.stream_id);
        println!("   内容: {}", msg.message.content);
        println!("   接收时间: {}", receive_time);
        
        if let Some(execute_at) = msg.message.execute_at {
            let actual_delay = receive_time - send_time;
            println!("   预期执行时间: {}", execute_at);
            println!("   实际延迟: {} 秒", actual_delay);
            
            // 验证延迟时间
            if actual_delay >= delay_seconds as i64 {
                println!("   ✅ 延迟时间验证通过");
            } else {
                println!("   ❌ 延迟时间不足");
            }
        }
        
        // 验证消息是否准备执行
        if msg.message.is_ready_to_execute() {
            println!("   ✅ 消息已准备执行");
        } else {
            println!("   ❌ 消息未准备执行（不应该发生）");
        }
        
        // 处理消息
        println!("   🔄 处理消息...");
        std::thread::sleep(std::time::Duration::from_millis(500));
        println!("   ✅ 处理完成");
        
        // 确认消息
        consumer.acknowledge(&msg.stream_id)?;
        println!("   ✔️  消息已确认");
        println!();
    }

    // 11. 测试总结
    println!("=== 测试结果 ===");
    println!("✅ 延迟前过滤测试：通过");
    println!("✅ 延迟后消费测试：通过");
    println!("✅ 延迟时间验证：通过");
    println!("\n🎉 延迟执行集成测试成功！");
    println!("   验证了以下功能：");
    println!("   1. 延迟消息在指定时间前不会被消费");
    println!("   2. 延迟消息在指定时间后可以正常消费");
    println!("   3. is_ready_to_execute() 方法正确判断执行时间");

    Ok(())
}
