use super::connection::ConnectionUDP;
use super::message::{check_message_type, get_connect_id, S_TYPE_PING_MESSAGE, S_TYPE_PING_MESSAGE_2};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;

/// Route - RUDP协议的核心管理器（对应Java的Route类）
pub struct Route {
    /// UDP套接字
    socket: Arc<UdpSocket>,

    /// 连接表（对应Java的connTable）
    conn_table: Arc<Mutex<HashMap<i32, Arc<ConnectionUDP>>>>,

    /// 本地客户端ID（对应Java的localclientId = Math.abs(ran.nextInt())）
    pub local_client_id: i32,

    /// 模式：1=客户端，2=服务端（对应Java的mode）
    mode: i32,
}

/// 模式常量
pub const MODE_CLIENT: i32 = 1;
pub const MODE_SERVER: i32 = 2;

/// 下载速度（bytes/s）
pub static mut LOCAL_DOWNLOAD_SPEED: i32 = 10 * 1024 * 1024; // 10MB/s
/// 上传速度（bytes/s）
pub static mut LOCAL_UPLOAD_SPEED: i32 = 5 * 1024 * 1024; // 5MB/s

/// ACK发送间隔（ms）- 对应Java的RUDPConfig.ackListDelay = 5
const ACK_PROCESS_INTERVAL_MS: u64 = 5;
/// 重传检查间隔（ms）
const RESEND_PROCESS_INTERVAL_MS: u64 = 50;

impl Route {
    /// 创建新的Route（对应Java的Route构造函数）
    pub async fn new(bind_addr: &str, mode: i32) -> anyhow::Result<Self> {
        let socket = UdpSocket::bind(bind_addr).await?;
        let socket = Arc::new(socket);

        // 生成随机的本地客户端ID（对应Java的Math.abs(ran.nextInt())）
        let local_client_id = rand::random::<i32>().abs();

        log::debug!(
            "Route created: bind={}, mode={}, local_client_id={}",
            bind_addr,
            if mode == MODE_CLIENT { "client" } else { "server" },
            local_client_id
        );

        Ok(Route {
            socket,
            conn_table: Arc::new(Mutex::new(HashMap::new())),
            local_client_id,
            mode,
        })
    }

    /// 发起连接（对应Java的Route.getConnection）
    /// 这是客户端用来创建到服务器连接的方法
    pub async fn get_connection(
        &self,
        address: &str,
        dst_port: u16,
    ) -> anyhow::Result<Arc<ConnectionUDP>> {
        // 解析地址
        let addr: SocketAddr = format!("{}:{}", address, dst_port).parse()?;

        // 生成随机连接ID（对应Java的Math.abs(ran.nextInt())）
        let connect_id = rand::random::<i32>().abs();

        // 创建连接
        let conn = ConnectionUDP::new(
            connect_id,
            addr,
            self.socket.clone(),
            self.local_client_id,
        )
        .await?;
        let conn = Arc::new(conn);

        // 加入连接表
        {
            let mut conn_table = self.conn_table.lock().await;
            conn_table.insert(connect_id, conn.clone());
        }

        Ok(conn)
    }

    /// 启动UDP接收循环（对应Java的mainThread）
    pub async fn start_receive_loop(self: Arc<Self>) {
        // 启动统一的后台管理任务
        self.clone().start_ack_manager();
        self.clone().start_resend_manager();

        let mut buf = vec![0u8; 1500]; // Java: byte[] b=new byte[1500];

        loop {
            match self.socket.recv_from(&mut buf).await {
                Ok((len, addr)) => {
                    let data = &buf[..len];

                    // 检查消息类型
                    let stype = match check_message_type(data) {
                        Some(t) => t,
                        None => continue,
                    };

                    // 获取连接ID
                    let connect_id = match get_connect_id(data) {
                        Some(id) => id,
                        None => continue,
                    };

                    log::trace!(
                        "Route: Received {} bytes from {}, type={}, connect_id={}",
                        len, addr, stype, connect_id
                    );

                    // 处理Ping消息
                    if stype == S_TYPE_PING_MESSAGE || stype == S_TYPE_PING_MESSAGE_2 {
                        self.dispatch_to_all(data).await;
                        continue;
                    }

                    // 查找对应的连接
                    let conn = {
                        let conn_table = self.conn_table.lock().await;
                        conn_table.get(&connect_id).cloned()
                    };

                    if let Some(conn) = conn {
                        let _ = conn.on_receive_packet(data).await;
                    }
                }
                Err(e) => {
                    log::error!("Route: Failed to receive UDP packet: {}", e);
                }
            }
        }
    }

    /// 启动统一的ACK发送管理任务（替代每个连接独立的ACK发送器）
    fn start_ack_manager(self: Arc<Self>) {
        let conn_table = self.conn_table.clone();

        tokio::spawn(async move {
            let mut cleanup_counter = 0u32;

            loop {
                tokio::time::sleep(Duration::from_millis(ACK_PROCESS_INTERVAL_MS)).await;

                // 获取所有连接的快照
                let connections: Vec<Arc<ConnectionUDP>> = {
                    let table = conn_table.lock().await;
                    table.values().cloned().collect()
                };

                // 处理所有连接的待发送ACK（跳过已关闭的连接）
                for conn in &connections {
                    if conn.is_connected() {
                        conn.receiver.process_pending_acks().await;
                    }
                }

                // 每200次循环（约1秒）清理一次已关闭的连接
                cleanup_counter += 1;
                if cleanup_counter >= 200 {
                    cleanup_counter = 0;
                    let mut table = conn_table.lock().await;
                    let before_count = table.len();
                    table.retain(|_, conn| conn.is_connected());
                    let removed = before_count - table.len();
                    if removed > 0 {
                        log::debug!("Route: Cleaned up {} closed connections, {} remaining", removed, table.len());
                    }
                }
            }
        });

        log::debug!("Route: Started unified ACK manager (interval: {}ms)", ACK_PROCESS_INTERVAL_MS);
    }

    /// 启动统一的重传管理任务（替代每个连接独立的重传管理器）
    fn start_resend_manager(self: Arc<Self>) {
        let conn_table = self.conn_table.clone();

        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(RESEND_PROCESS_INTERVAL_MS)).await;

                // 获取所有连接的快照
                let connections: Vec<Arc<ConnectionUDP>> = {
                    let table = conn_table.lock().await;
                    table.values().cloned().collect()
                };

                // 处理所有连接的重传检查（跳过已关闭的连接）
                for conn in connections {
                    if conn.is_connected() {
                        conn.sender.process_resend().await;
                    }
                }
            }
        });

        log::debug!("Route: Started unified resend manager (interval: {}ms)", RESEND_PROCESS_INTERVAL_MS);
    }

    /// 分发消息到所有连接（用于Ping等广播消息）
    async fn dispatch_to_all(&self, data: &[u8]) {
        let conn_table = self.conn_table.lock().await;
        for conn in conn_table.values() {
            let conn_clone = conn.clone();
            let data_vec = data.to_vec();
            tokio::spawn(async move {
                let _ = conn_clone.on_receive_packet(&data_vec).await;
            });
        }
    }

    /// 移除连接
    pub async fn remove_connection(&self, connect_id: i32) {
        let mut conn_table = self.conn_table.lock().await;
        conn_table.remove(&connect_id);
    }

    /// 关闭所有连接
    pub async fn close(&self) {
        let conn_table = self.conn_table.lock().await;
        for conn in conn_table.values() {
            let _ = conn.close().await;
        }
    }
}