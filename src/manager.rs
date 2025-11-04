// src/manager.rs
use anyhow::Result;
use redis::{Client, Commands, RedisResult};

/// 队列管理组件
/// 负责消费者组和 Stream 的生命周期管理
pub struct QueueManager {
    /// Redis 客户端实例（线程安全）
    client: Client,
}

impl QueueManager {
    /// 创建新管理器
    /// # 参数
    /// - client: 已初始化的 Redis 客户端
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    /// 创建消费者组（从 Stream 起始位置）
    /// # 参数
    /// - stream_name: Stream 名称
    /// - group_name: 消费者组名称
    /// # 注意
    /// 使用 "0" 作为起始 ID 表示从头消费现有消息
    pub fn create_group(&self, stream_name: &str, group_name: &str) -> Result<()> {
        self.create_group_from_id(stream_name, group_name, "0")
    }

    /// 创建消费者组（指定起始消息 ID）
    /// # 参数
    /// - start_id: 起始消息 ID 格式：
    ///   - "0": 从第一条消息开始
    ///   - "$": 只消费新消息
    ///   - "<id>": 指定具体消息 ID
    pub fn create_group_from_id(
        &self,
        stream_name: &str,
        group_name: &str,
        start_id: &str,
    ) -> Result<()> {
        let mut con = self.client.get_connection()?;

        // 执行 XGROUP CREATE 命令：
        // 格式：XGROUP CREATE stream group start_id [MKSTREAM]
        // MKSTREAM 选项在 Stream 不存在时自动创建
        let result: RedisResult<String> = con.xgroup_create_mkstream(
            stream_name,
            group_name,
            start_id
        );

        match result {
            Ok(_) => {
                println!("✅ [Manager] 创建组成功: {}@{}", group_name, stream_name);
                Ok(())
            }
            Err(e) => {
                // 处理组已存在的情况
                if e.to_string().contains("BUSYGROUP") {
                    println!("ℹ️  [Manager] 组已存在: {}", group_name);
                    Ok(())
                } else {
                    Err(e.into())
                }
            }
        }
    }

    /// 删除消费者组
    /// # 注意
    /// 这会永久删除组及所有消费者信息
    pub fn delete_group(&self, stream_name: &str, group_name: &str) -> Result<()> {
        let mut con = self.client.get_connection()?;

        // 执行 XGROUP DESTROY 命令
        let result: i32 = redis::cmd("XGROUP")
            .arg("DESTROY")
            .arg(stream_name)
            .arg(group_name)
            .query(&mut con)?;

        if result > 0 {
            println!("🗑️  [Manager] 已删除组: {}", group_name);
        }
        Ok(())
    }

    /// 删除指定消费者
    /// # 返回值
    /// 返回该消费者未确认的消息数量
    pub fn delete_consumer(
        &self,
        stream_name: &str,
        group_name: &str,
        consumer_name: &str,
    ) -> Result<()> {
        let mut con = self.client.get_connection()?;

        // 执行 XGROUP DELCONSUMER 命令
        let pending_count: i32 = redis::cmd("XGROUP")
            .arg("DELCONSUMER")
            .arg(stream_name)
            .arg(group_name)
            .arg(consumer_name)
            .query(&mut con)?;

        println!(
            "🗑️  [Manager] 已删除消费者: {} (未确认消息: {})",
            consumer_name, pending_count
        );
        Ok(())
    }

    /// 获取消费者组信息
    /// # 返回
    /// Redis Value 包含：
    /// - name: 组名
    /// - consumers: 消费者数量
    /// - pending: 待处理消息数
    /// - last-delivered-id: 最后投递的 ID
    pub fn get_group_info(&self, stream_name: &str) -> Result<redis::Value> {
        let mut con = self.client.get_connection()?;

        // 执行 XINFO GROUPS 命令
        let info: redis::Value = redis::cmd("XINFO")
            .arg("GROUPS")
            .arg(stream_name)
            .query(&mut con)?;

        Ok(info)
    }

    /// 获取消费者详细信息
    /// # 返回
    /// 包含每个消费者的：
    /// - name: 消费者名称
    /// - pending: 待处理消息数
    /// - idle: 空闲时间（毫秒）
    pub fn get_consumer_info(
        &self,
        stream_name: &str,
        group_name: &str,
    ) -> Result<redis::Value> {
        let mut con = self.client.get_connection()?;

        // 执行 XINFO CONSUMERS 命令
        let info: redis::Value = redis::cmd("XINFO")
            .arg("CONSUMERS")
            .arg(stream_name)
            .arg(group_name)
            .query(&mut con)?;

        Ok(info)
    }

    /// 裁剪 Stream（限制历史消息数量）
    /// # 参数
    /// - max_len: 保留的最大消息数
    /// - approximate: 是否启用近似裁剪（提升性能）
    /// # 注意
    /// 近似裁剪可能不会精确保留 max_len 条消息
    pub fn trim_stream(
        &self,
        stream_name: &str,
        max_len: usize,
        approximate: bool,
    ) -> Result<usize> {
        let mut con = self.client.get_connection()?;

        let mut cmd = redis::cmd("XTRIM");
        cmd.arg(stream_name).arg("MAXLEN");

        if approximate {
            cmd.arg("~"); // 近似模式
        } else {
            cmd.arg("="); // 精确模式（性能较低）
        }

        cmd.arg(max_len);

        // 返回被删除的消息数量
        let trimmed: i32 = cmd.query(&mut con)?;
        Ok(trimmed as usize)
    }

    /// 完全删除 Stream
    /// # 警告
    /// 这将永久删除 Stream 及其所有消息
    pub fn delete_stream(&self, stream_name: &str) -> Result<()> {
        let mut con = self.client.get_connection()?;

        // 使用 DEL 命令删除整个 Stream
        let result: i32 = redis::cmd("DEL")
            .arg(stream_name)
            .query(&mut con)?;

        if result > 0 {
            println!("🗑️  [Manager] 已删除 Stream: {}", stream_name);
        }
        Ok(())
    }

    /// 获取 Stream 长度（消息数量）
    pub fn get_stream_length(&self, stream_name: &str) -> Result<usize> {
        let mut con = self.client.get_connection()?;
        
        // XLEN 命令获取消息数量
        let len: usize = redis::cmd("XLEN")
            .arg(stream_name)
            .query(&mut con)?;
        
        Ok(len)
    }

    /// 获取待处理消息统计
    pub fn get_pending_summary(&self, stream_name: &str, group_name: &str) -> Result<redis::Value> {
        let mut con = self.client.get_connection()?;
        
        // XPENDING 命令获取待处理消息信息
        let pending: redis::Value = redis::cmd("XPENDING")
            .arg(stream_name)
            .arg(group_name)
            .query(&mut con)?;
        
        Ok(pending)
    }
}