use super::message::{
    check_message_type, AckListMessage, CloseConnMessage, DataMessage, PingMessage2,
    PACKAGE_SIZE, S_TYPE_ACK_LIST_MESSAGE, S_TYPE_CLOSE_MESSAGE_CONN, S_TYPE_CLOSE_MESSAGE_STREAM,
    S_TYPE_DATA_MESSAGE, S_TYPE_PING_MESSAGE, S_TYPE_PING_MESSAGE_2,
};
use bytes::Bytes;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, Notify};
use tokio::time;

/// 重传延迟系数（对应Java的RUDPConfig.reSendDelay = 0.37f）
const RESEND_DELAY_FACTOR: f32 = 0.37;
/// 最小重传延迟（对应Java的RUDPConfig.reSendDelay_min = 100）
const MIN_RESEND_DELAY_MS: u64 = 100;
/// 最大重传次数（对应Java的RUDPConfig.reSendTryTimes = 10）
const MAX_RETRY_TIMES: usize = 10;
/// 初始ping延迟
const INITIAL_PING_DELAY_MS: u64 = 250;

/// UDP连接（对应Java的ConnectionUDP）
#[derive(Clone)]
pub struct ConnectionUDP {
    pub connect_id: i32,
    pub local_client_id: i32,
    pub remote_addr: SocketAddr,
    socket: Arc<UdpSocket>,

    /// 发送器（对应Java的Sender）
    pub sender: Arc<Sender>,

    /// 接收器（对应Java的Receiver）
    pub receiver: Arc<Receiver>,

    /// 连接是否已连接
    connected: Arc<AtomicBool>,

    /// 连接是否已关闭
    closed: Arc<AtomicBool>,
}

impl ConnectionUDP {
    pub async fn new(
        connect_id: i32,
        remote_addr: SocketAddr,
        socket: Arc<UdpSocket>,
        local_client_id: i32,
    ) -> anyhow::Result<Self> {
        let sender = Arc::new(Sender::new(
            connect_id,
            local_client_id,
            remote_addr,
            socket.clone(),
        ));

        let receiver = Arc::new(Receiver::new(connect_id, local_client_id, remote_addr, socket.clone()));

        let conn = ConnectionUDP {
            connect_id,
            local_client_id,
            remote_addr,
            socket,
            sender,
            receiver,
            connected: Arc::new(AtomicBool::new(true)),
            closed: Arc::new(AtomicBool::new(false)),
        };

        // 后台任务由 Route 统一管理，不再在这里启动

        log::debug!(
            "ConnectionUDP {} created to {}, local_client_id={}",
            connect_id,
            remote_addr,
            local_client_id
        );

        Ok(conn)
    }

    /// 发送数据（对应UDPOutputStream.write -> Sender.sendData）
    pub async fn send(&self, data: &[u8]) -> anyhow::Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(anyhow::anyhow!("Connection closed"));
        }
        self.sender.send_data(data).await
    }

    /// 接收数据（对应UDPInputStream.read2 -> Receiver.receive）
    /// 返回单个完整数据包的数据
    pub async fn recv(&self) -> anyhow::Result<Vec<u8>> {
        if !self.connected.load(Ordering::SeqCst) && self.receiver.is_empty().await {
            return Err(anyhow::anyhow!("Connection not established"));
        }
        self.receiver.receive().await
    }

    /// 处理收到的UDP数据包（对应Receiver.onReceivePacket）
    pub async fn on_receive_packet(&self, data: &[u8]) -> anyhow::Result<()> {
        let stype = match check_message_type(data) {
            Some(t) => t,
            None => return Ok(()),
        };

        match stype {
            S_TYPE_DATA_MESSAGE => {
                let msg = DataMessage::parse(data)?;
                log::debug!(
                    "Conn {}: Received DataMessage seq={}, len={}",
                    self.connect_id,
                    msg.sequence,
                    msg.data.len()
                );

                // 添加到待确认列表
                self.receiver.add_ack(msg.sequence).await;

                // 将数据加入接收表
                self.receiver.on_receive_data(msg.sequence, msg.data).await;
            }
            S_TYPE_ACK_LIST_MESSAGE => {
                let msg = AckListMessage::parse(data)?;
                log::debug!(
                    "Conn {}: Received AckListMessage last_read={}, acks={:?}",
                    self.connect_id,
                    msg.last_read,
                    msg.ack_list
                );

                // 处理ACK列表
                for seq in msg.ack_list {
                    self.sender.on_ack(seq).await;
                }

                // 更新lastRead（用于窗口控制）
                self.sender.update_last_read(msg.last_read).await;
            }
            S_TYPE_PING_MESSAGE => {
                // 收到Ping，回复PingMessage2
                if data.len() >= 16 {
                    let ping_id = i32::from_be_bytes([data[12], data[13], data[14], data[15]]);
                    log::debug!("Conn {}: Received Ping, id={}", self.connect_id, ping_id);
                    self.send_ping_response(ping_id).await?;
                }
            }
            S_TYPE_PING_MESSAGE_2 => {
                // 收到Ping响应
                if data.len() >= 16 {
                    let ping_id = i32::from_be_bytes([data[12], data[13], data[14], data[15]]);
                    log::debug!("Conn {}: Received PingResponse, id={}", self.connect_id, ping_id);
                    self.sender.on_ping_response(ping_id).await;
                }
            }
            S_TYPE_CLOSE_MESSAGE_STREAM => {
                log::debug!("Conn {}: Received CloseStream", self.connect_id);
                self.receiver.close_stream().await;
            }
            S_TYPE_CLOSE_MESSAGE_CONN => {
                log::debug!("Conn {}: Received CloseConn", self.connect_id);
                self.close_remote().await;
            }
            _ => {
                log::debug!("Conn {}: Unknown message type {}", self.connect_id, stype);
            }
        }

        Ok(())
    }

    async fn send_ping_response(&self, ping_id: i32) -> anyhow::Result<()> {
        let msg = PingMessage2::new(self.connect_id, self.local_client_id, ping_id);
        let data = msg.create();
        self.socket.send_to(&data, self.remote_addr).await?;
        log::debug!("Conn {}: Sent PingResponse id={}", self.connect_id, ping_id);
        Ok(())
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    pub async fn close_local(&self) -> anyhow::Result<()> {
        if !self.closed.swap(true, Ordering::SeqCst) {
            // 发送关闭消息
            let msg = CloseConnMessage::new(self.connect_id, self.local_client_id);
            let data = msg.create();
            let _ = self.socket.send_to(&data, self.remote_addr).await;
            let _ = self.socket.send_to(&data, self.remote_addr).await; // 发两次

            self.connected.store(false, Ordering::SeqCst);
            self.receiver.wake_all().await;
        }
        Ok(())
    }

    async fn close_remote(&self) {
        self.connected.store(false, Ordering::SeqCst);
        self.closed.store(true, Ordering::SeqCst);
        self.receiver.wake_all().await;
    }

    pub async fn close(&self) -> anyhow::Result<()> {
        self.close_local().await
    }
}

/// 发送器（对应Java的Sender）
pub struct Sender {
    connect_id: i32,
    local_client_id: i32,
    remote_addr: SocketAddr,
    socket: Arc<UdpSocket>,

    /// 当前序列号（对应Java的sequence=0）
    sequence: AtomicI32,

    /// 发送表：存储待确认的数据包（对应Java的sendTable）
    send_table: Arc<Mutex<HashMap<i32, SendEntry>>>,

    /// ping延迟（用于计算重传超时）
    ping_delay: Arc<Mutex<u64>>,

    /// ping表（用于计算往返时间）
    ping_table: Arc<Mutex<HashMap<i32, Instant>>>,

    /// 远程lastRead（用于窗口控制）
    remote_last_read: AtomicI32,
}

/// 发送表条目
struct SendEntry {
    data: Bytes,
    first_send_time: Instant,
    retry_count: usize,
}

impl Sender {
    pub fn new(
        connect_id: i32,
        local_client_id: i32,
        remote_addr: SocketAddr,
        socket: Arc<UdpSocket>,
    ) -> Self {
        Self {
            connect_id,
            local_client_id,
            remote_addr,
            socket,
            sequence: AtomicI32::new(0),
            send_table: Arc::new(Mutex::new(HashMap::new())),
            ping_delay: Arc::new(Mutex::new(INITIAL_PING_DELAY_MS)),
            ping_table: Arc::new(Mutex::new(HashMap::new())),
            remote_last_read: AtomicI32::new(-1),
        }
    }

    /// 发送数据（对应Java的Sender.sendData）
    /// 按PACKAGE_SIZE分片发送
    async fn send_data(&self, data: &[u8]) -> anyhow::Result<()> {
        log::debug!(
            "Sender: sending {} bytes, will split into {} chunks",
            data.len(),
            (data.len() + PACKAGE_SIZE - 1) / PACKAGE_SIZE
        );

        // 按packageSize分片（对应Java的循环分片逻辑）
        for chunk in data.chunks(PACKAGE_SIZE) {
            self.send_nata(chunk).await?;
        }

        Ok(())
    }

    /// 发送单个数据包（对应Java的Sender.sendNata）
    async fn send_nata(&self, data: &[u8]) -> anyhow::Result<()> {
        // 获取当前序列号（发送前）
        let seq = self.sequence.fetch_add(1, Ordering::SeqCst);

        // 创建DataMessage
        let mut msg = DataMessage::new(seq, data, self.connect_id, self.local_client_id);

        // 创建数据包（timeId简化为0）
        let encoded = msg.create(0);

        log::debug!(
            "Sender: Sending seq={}, data_len={}, encoded_len={}",
            seq,
            data.len(),
            encoded.len()
        );

        // 发送数据包
        self.socket.send_to(&encoded, self.remote_addr).await?;

        // 前几个包发两次（对应Java的double_send_start）
        if seq <= 5 {
            self.socket.send_to(&encoded, self.remote_addr).await?;
        }

        // 记录到sendTable用于重传
        let entry = SendEntry {
            data: encoded,
            first_send_time: Instant::now(),
            retry_count: 0,
        };

        let mut send_table = self.send_table.lock().await;
        send_table.insert(seq, entry);

        Ok(())
    }

    /// 处理ACK（对应Java的removeSended_Ack）
    async fn on_ack(&self, sequence: i32) {
        let mut send_table = self.send_table.lock().await;
        if send_table.remove(&sequence).is_some() {
            log::debug!("Sender: ACK confirmed seq={}", sequence);
        }
    }

    /// 更新远程lastRead
    async fn update_last_read(&self, last_read: i32) {
        let old = self.remote_last_read.load(Ordering::SeqCst);
        if last_read > old {
            self.remote_last_read.store(last_read, Ordering::SeqCst);
        }
    }

    /// 处理ping响应
    async fn on_ping_response(&self, ping_id: i32) {
        let mut ping_table = self.ping_table.lock().await;
        if let Some(send_time) = ping_table.remove(&ping_id) {
            let delay = send_time.elapsed().as_millis() as u64;
            *self.ping_delay.lock().await = delay;
            log::debug!("Sender: Ping delay updated to {}ms", delay);
        }
    }

    /// 处理一次重传检查（由 Route 统一调用）
    pub async fn process_resend(&self) {
        let current_ping_delay = *self.ping_delay.lock().await;

        // 计算重传超时
        let resend_timeout = Duration::from_millis(
            ((current_ping_delay as f32 * RESEND_DELAY_FACTOR) as u64 + MIN_RESEND_DELAY_MS)
                .max(MIN_RESEND_DELAY_MS),
        );

        let mut send_table_guard = self.send_table.lock().await;
        let now = Instant::now();

        let mut to_resend = Vec::new();
        let mut to_remove = Vec::new();

        for (seq, entry) in send_table_guard.iter_mut() {
            let elapsed = now.duration_since(entry.first_send_time);
            let expected_timeout = resend_timeout * (entry.retry_count as u32 + 1);

            if elapsed >= expected_timeout {
                if entry.retry_count < MAX_RETRY_TIMES {
                    to_resend.push((*seq, entry.data.clone()));
                    entry.retry_count += 1;
                } else {
                    to_remove.push(*seq);
                    log::warn!("Sender: packet seq={} exceeded max retries", seq);
                }
            }
        }

        // 移除超时的包
        for seq in &to_remove {
            send_table_guard.remove(seq);
        }

        // 释放锁后执行重传
        drop(send_table_guard);

        for (seq, data) in to_resend {
            if let Err(e) = self.socket.send_to(&data, self.remote_addr).await {
                log::error!("Sender: failed to resend seq={}: {}", seq, e);
            } else {
                log::debug!("Sender: resent seq={}", seq);
            }
        }
    }

    /// 启动重传管理器（对应Java的ResendManage）
    fn start_resend_manager(&self) {
        let send_table = self.send_table.clone();
        let socket = self.socket.clone();
        let remote_addr = self.remote_addr;
        let ping_delay = self.ping_delay.clone();

        tokio::spawn(async move {
            loop {
                time::sleep(Duration::from_millis(50)).await;

                let current_ping_delay = *ping_delay.lock().await;

                // 计算重传超时（对应Java的getNewResendTime）
                // resendTime = pingDelay * 0.37 + 100
                let resend_timeout = Duration::from_millis(
                    ((current_ping_delay as f32 * RESEND_DELAY_FACTOR) as u64 + MIN_RESEND_DELAY_MS)
                        .max(MIN_RESEND_DELAY_MS),
                );

                let mut send_table_guard = send_table.lock().await;
                let now = Instant::now();

                let mut to_resend = Vec::new();
                let mut to_remove = Vec::new();

                for (seq, entry) in send_table_guard.iter_mut() {
                    let elapsed = now.duration_since(entry.first_send_time);
                    let expected_timeout = resend_timeout * (entry.retry_count as u32 + 1);

                    if elapsed >= expected_timeout {
                        if entry.retry_count < MAX_RETRY_TIMES {
                            to_resend.push((*seq, entry.data.clone()));
                            entry.retry_count += 1;
                        } else {
                            to_remove.push(*seq);
                            log::warn!("Sender: packet seq={} exceeded max retries", seq);
                        }
                    }
                }

                // 释放锁后执行重传
                drop(send_table_guard);

                for (seq, data) in to_resend {
                    if let Err(e) = socket.send_to(&data, remote_addr).await {
                        log::error!("Sender: failed to resend seq={}: {}", seq, e);
                    } else {
                        log::debug!("Sender: resent seq={}", seq);
                    }
                }

                // 移除超时的包
                if !to_remove.is_empty() {
                    let mut send_table_guard = send_table.lock().await;
                    for seq in to_remove {
                        send_table_guard.remove(&seq);
                    }
                }
            }
        });
    }
}

/// 接收器（对应Java的Receiver）
pub struct Receiver {
    connect_id: i32,
    local_client_id: i32,
    remote_addr: SocketAddr,
    socket: Arc<UdpSocket>,

    /// 接收表（对应Java的receiveTable）
    receive_table: Arc<Mutex<HashMap<i32, Vec<u8>>>>,

    /// 最后读取的序列号（对应Java的lastRead=-1）
    last_read: Arc<Mutex<i32>>,

    /// 待发送的ACK列表
    pending_acks: Arc<Mutex<Vec<i32>>>,

    /// 数据通知
    data_notify: Arc<Notify>,

    /// 流是否关闭
    stream_closed: Arc<AtomicBool>,
}

impl Receiver {
    fn new(
        connect_id: i32,
        local_client_id: i32,
        remote_addr: SocketAddr,
        socket: Arc<UdpSocket>,
    ) -> Self {
        Self {
            connect_id,
            local_client_id,
            remote_addr,
            socket,
            receive_table: Arc::new(Mutex::new(HashMap::new())),
            last_read: Arc::new(Mutex::new(-1)), // Java: lastRead=-1
            pending_acks: Arc::new(Mutex::new(Vec::new())),
            data_notify: Arc::new(Notify::new()),
            stream_closed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// 接收数据（对应Java的Receiver.receive）
    /// 返回下一个顺序包的完整数据
    async fn receive(&self) -> anyhow::Result<Vec<u8>> {
        loop {
            // 检查流是否关闭
            if self.stream_closed.load(Ordering::SeqCst) {
                return Err(anyhow::anyhow!("Stream closed"));
            }

            let next_seq = {
                let last_read = self.last_read.lock().await;
                *last_read + 1
            };

            // 检查是否有下一个顺序包
            {
                let mut receive_table = self.receive_table.lock().await;
                if let Some(data) = receive_table.remove(&next_seq) {
                    // 更新lastRead
                    let mut last_read = self.last_read.lock().await;
                    *last_read = next_seq;

                    log::debug!("Receiver: returning seq={}, len={}", next_seq, data.len());
                    return Ok(data);
                }
            }

            // 等待新数据到达（对应Java的availOb.wait()）
            // 关键修复：移除100ms超时轮询，改为纯等待notify
            // Java版本使用wait()无限期等待，只有数据到达或连接关闭时才唤醒
            self.data_notify.notified().await;
        }
    }

    /// 处理收到的数据（对应Java的onReceivePacket中的DATA_MESSAGE处理）
    async fn on_receive_data(&self, sequence: i32, data: Vec<u8>) {
        let last_read = *self.last_read.lock().await;

        // 只接收大于lastRead的数据包
        if sequence > last_read {
            let mut receive_table = self.receive_table.lock().await;
            receive_table.insert(sequence, data);

            // 如果是下一个期待的包，通知等待者
            if sequence == last_read + 1 {
                self.data_notify.notify_one();
            }
        }
    }

    /// 添加待确认的序列号
    async fn add_ack(&self, sequence: i32) {
        let mut pending_acks = self.pending_acks.lock().await;
        pending_acks.push(sequence);
    }

    /// 处理一次待发送的ACK（由 Route 统一调用）
    pub async fn process_pending_acks(&self) {
        let acks_to_send = {
            let mut pending = self.pending_acks.lock().await;
            if pending.is_empty() {
                return;
            }
            std::mem::take(&mut *pending)
        };

        if !acks_to_send.is_empty() {
            let current_last_read = *self.last_read.lock().await;

            let msg = AckListMessage::new(
                self.connect_id,
                self.local_client_id,
                current_last_read,
                acks_to_send.clone(),
            );
            let data = msg.create();

            if let Err(e) = self.socket.send_to(&data, self.remote_addr).await {
                log::error!("Receiver: failed to send AckListMessage: {}", e);
            } else {
                log::debug!(
                    "Receiver: sent AckListMessage last_read={}, acks={:?}",
                    current_last_read,
                    acks_to_send
                );
            }
        }
    }

    /// 启动延迟ACK发送器（对应Java的AckListManage）
    fn start_ack_sender(&self) {
        let connect_id = self.connect_id;
        let local_client_id = self.local_client_id;
        let remote_addr = self.remote_addr;
        let socket = self.socket.clone();
        let pending_acks = self.pending_acks.clone();
        let last_read = self.last_read.clone();

        tokio::spawn(async move {
            loop {
                // 延迟5ms（对应Java的RUDPConfig.ackListDelay = 5）
                time::sleep(Duration::from_millis(5)).await;

                let acks_to_send = {
                    let mut pending = pending_acks.lock().await;
                    if pending.is_empty() {
                        continue;
                    }
                    std::mem::take(&mut *pending)
                };

                if !acks_to_send.is_empty() {
                    let current_last_read = *last_read.lock().await;

                    let msg = AckListMessage::new(
                        connect_id,
                        local_client_id,
                        current_last_read,
                        acks_to_send.clone(),
                    );
                    let data = msg.create();

                    if let Err(e) = socket.send_to(&data, remote_addr).await {
                        log::error!("Receiver: failed to send AckListMessage: {}", e);
                    } else {
                        log::debug!(
                            "Receiver: sent AckListMessage last_read={}, acks={:?}",
                            current_last_read,
                            acks_to_send
                        );
                    }
                }
            }
        });
    }

    async fn close_stream(&self) {
        self.stream_closed.store(true, Ordering::SeqCst);
        self.data_notify.notify_waiters();
    }

    async fn wake_all(&self) {
        self.data_notify.notify_waiters();
    }

    async fn is_empty(&self) -> bool {
        let receive_table = self.receive_table.lock().await;
        receive_table.is_empty()
    }
}