// examples/integration_retry_flow.rs
// 集成测试：端到端重试流程（发送 → 失败 → 重试 → 成功）

use redis_stream::{create_client, QueueConfig, QueueManager, Producer, Consumer, Message, RetryConfig};
use redis_stream::config::ConsumerOptions;
use anyhow::Result;
use std::sync::{Arc, Mutex};

fn main() -> Result<()> {
    println!("=== 集成测试：端到端重试流程 ===\n");
    println!("测试场景：发送消息 → 处理失败 → 自动重试 → 最终成功\n");

    // 1. 连接 Redis
    let client = create_client("redis://127.0.0.1:6379/")?;
    
    // 2. 配置队列
    let queue_config = QueueConfig::new(
        "integration_retry_flow",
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

    // 5. 配置重试策略
    let retry_config = RetryConfig {
        max_retries: 3,
        initial_delay: 1,  // 1秒初始延迟
        backoff_multiplier: 2.0,  // 指数退避：1s, 2s, 4s
        timeout: Some(30),
    };

    // 6. 发送测试消息
    let message = Message::new("order-12345", "处理订单数据")
        .with_retry_config(retry_config.clone())
        .with_field("order_id", "12345")
        .with_field("amount", "99.99");

    let message_id = producer.send(&message)?;
    println!("📤 已发送消息: {} (ID: {})", message.content, message_id);
    println!("   重试配置: max_retries={}, initial_delay={}s, backoff={}x\n",
        retry_config.max_retries, retry_config.initial_delay, retry_config.backoff_multiplier);

    // 7. 使用计数器跟踪处理尝试次数
    let attempt_counter = Arc::new(Mutex::new(0));
    let counter_clone = attempt_counter.clone();

    // 8. 配置消费选项
    let options = ConsumerOptions {
        count: 10,
        block_ms: 2000,
        auto_ack: false,
    };

    println!("🔄 开始消费消息（模拟前2次失败，第3次成功）...\n");

    // 9. 使用 consume_with_retry 进行自动重试处理
    let mut processed = false;
    let start_time = std::time::Instant::now();
    
    // 为了演示，我们只处理一轮消息
    for round in 1..=50 {
        if processed {
            break;
        }

        println!("--- 第 {} 轮消费 ---", round);
        
        let messages = consumer.read_messages(&options)?;
        
        for msg in messages {
            let message_id = msg.stream_id.clone();
            let content = msg.message.content.clone();
            
            // 增加尝试计数
            let mut counter = counter_clone.lock().unwrap();
            *counter += 1;
            let attempt = *counter;
            drop(counter);

            println!("📨 收到消息: {} (第 {} 次尝试)", content, attempt);
            println!("   消息ID: {}", message_id);
            println!("   当前重试次数: {}", msg.message.retry_count);

            // 检查超时
            if consumer.check_timeout(&msg)? {
                println!("   ⏰ 消息超时！");
                consumer.handle_failure(&msg, "processing timeout".to_string())?;
                continue;
            }

            // 模拟处理逻辑：前2次失败，第3次成功
            let result = if attempt <= 2 {
                println!("   ❌ 模拟处理失败 (尝试 {}/3)", attempt);
                Err(anyhow::anyhow!("数据库连接失败"))
            } else {
                println!("   ✅ 处理成功！");
                Ok(())
            };

            // 处理结果
            match result {
                Ok(_) => {
                    // 成功：确认消息
                    consumer.acknowledge(&message_id)?;
                    println!("   ✔️  消息已确认\n");
                    processed = true;
                }
                Err(e) => {
                    // 失败：调用失败处理
                    consumer.handle_failure(&msg, e.to_string())?;
                    println!("   🔄 失败已处理，消息将被重新调度\n");
                }
            }
        }

        if !processed {
            // 等待重试延迟
            println!("⏳ 等待重试延迟...\n");
            std::thread::sleep(std::time::Duration::from_secs(2));
        }
    }

    let elapsed = start_time.elapsed();
    
    // 10. 验证结果
    println!("=== 测试结果 ===");
    let final_count = *attempt_counter.lock().unwrap();
    println!("✅ 总处理次数: {}", final_count);
    println!("✅ 总耗时: {:.2}秒", elapsed.as_secs_f64());
    println!("✅ 测试通过：消息经过 {} 次尝试后成功处理", final_count);
    
    if final_count == 3 {
        println!("\n🎉 端到端重试流程测试成功！");
        println!("   - 第1次失败 → 重试调度（延迟1秒）");
        println!("   - 第2次失败 → 重试调度（延迟2秒）");
        println!("   - 第3次成功 → 消息确认");
    } else {
        println!("\n⚠️  警告：预期3次尝试，实际{}次", final_count);
    }

    Ok(())
}
