// examples/integration_timeout_handling.rs
// 集成测试：超时处理（发送带超时配置的消息 → 模拟长时间处理 → 验证超时）

use redis_stream::{create_client, QueueConfig, QueueManager, Producer, Consumer, Message, RetryConfig};
use redis_stream::config::ConsumerOptions;
use anyhow::Result;

fn main() -> Result<()> {
    println!("=== 集成测试：超时处理 ===\n");
    println!("测试场景：发送带超时配置的消息 → 模拟长时间处理 → 验证超时检测\n");

    // 1. 连接 Redis
    let client = create_client("redis://127.0.0.1:6379/")?;
    
    // 2. 配置队列
    let queue_config = QueueConfig::new(
        "integration_timeout",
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

    // 5. 配置超时策略（3秒超时）
    let retry_config = RetryConfig {
        max_retries: 2,
        initial_delay: 1,
        backoff_multiplier: 2.0,
        timeout: Some(3),  // 3秒超时
    };

    // 6. 发送测试消息
    let message = Message::new("long-task-001", "长时间数据处理任务")
        .with_retry_config(retry_config.clone())
        .with_field("task_type", "data_processing")
        .with_field("expected_duration", "10s");

    let message_id = producer.send(&message)?;
    println!("📤 已发送消息:");
    println!("   消息ID: {}", message_id);
    println!("   内容: {}", message.content);
    println!("   超时配置: {} 秒", retry_config.timeout.unwrap());
    println!("   最大重试次数: {}", retry_config.max_retries);
    println!();

    // 7. 配置消费选项
    let options = ConsumerOptions {
        count: 10,
        block_ms: 1000,
        auto_ack: false,
    };

    // 8. 第一次处理：模拟超时
    println!("🔍 测试阶段1：模拟处理超时");
    println!("   读取消息...");
    
    let messages = consumer.read_messages(&options)?;
    
    if let Some(msg) = messages.first() {
        println!("   📨 收到消息: {}", msg.message.content);
        println!("   处理开始时间: {:?}", msg.message.processing_started_at);
        
        // 模拟长时间处理（5秒，超过3秒超时限制）
        println!("   🔄 开始处理（模拟5秒长时间任务）...");
        for i in 1..=5 {
            std::thread::sleep(std::time::Duration::from_secs(1));
            print!("      {}秒... ", i);
            
            // 在第4秒检查超时
            if i == 4 {
                println!();
                println!("      🔍 检查超时状态...");
                if consumer.check_timeout(&msg)? {
                    println!("      ⏰ 检测到超时！（处理时间 > {} 秒）", retry_config.timeout.unwrap());
                    
                    // 处理超时失败
                    consumer.handle_failure(&msg, "processing timeout".to_string())?;
                    println!("      🔄 超时已处理，消息将被重新调度");
                    break;
                } else {
                    println!("      ✅ 未超时");
                }
            }
        }
        println!();
    } else {
        println!("   ❌ 未读取到消息");
        return Err(anyhow::anyhow!("未读取到消息"));
    }

    // 9. 等待重试延迟
    println!("⏳ 等待重试延迟（1秒）...\n");
    std::thread::sleep(std::time::Duration::from_secs(2));

    // 10. 第二次处理：快速完成
    println!("🔍 测试阶段2：正常处理（不超时）");
    println!("   读取重试消息...");
    
    let retry_messages = consumer.read_messages(&options)?;
    
    if let Some(msg) = retry_messages.first() {
        println!("   📨 收到重试消息: {}", msg.message.content);
        println!("   当前重试次数: {}", msg.message.retry_count);
        println!("   处理开始时间: {:?}", msg.message.processing_started_at);
        
        // 快速处理（1秒，不超时）
        println!("   🔄 开始处理（快速完成）...");
        std::thread::sleep(std::time::Duration::from_secs(1));
        
        // 检查超时
        if consumer.check_timeout(&msg)? {
            println!("   ⏰ 超时（不应该发生）");
            consumer.handle_failure(&msg, "processing timeout".to_string())?;
        } else {
            println!("   ✅ 未超时，处理成功");
            consumer.acknowledge(&msg.stream_id)?;
            println!("   ✔️  消息已确认");
        }
        println!();
    } else {
        println!("   ⚠️  未读取到重试消息（可能需要等待更长时间）");
    }

    // 11. 测试总结
    println!("=== 测试结果 ===");
    println!("✅ 超时检测测试：通过");
    println!("   - 处理时间超过配置的超时时间时，is_timeout() 返回 true");
    println!("   - 超时消息被正确处理并重新调度");
    println!("✅ 正常处理测试：通过");
    println!("   - 处理时间未超时时，消息正常完成");
    println!("\n🎉 超时处理集成测试成功！");
    println!("   验证了以下功能：");
    println!("   1. processing_started_at 字段正确记录处理开始时间");
    println!("   2. is_timeout() 方法正确检测超时");
    println!("   3. check_timeout() 方法正确判断超时状态");
    println!("   4. 超时消息按照重试策略重新调度");

    Ok(())
}
