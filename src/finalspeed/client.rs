use crate::rudp::{ConnectionUDP, Route, MODE_CLIENT};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

#[derive(Serialize, Deserialize)]
struct MapRequest {
    dst_address: String,
    dst_port: u16,
}

#[derive(Serialize, Deserialize)]
struct MapResponse {
    code: i32,
    #[serde(default)]
    message: String,
}

const CODE_SUCCESS: i32 = 1;

/// FinalSpeed客户端（对应Java的FSClient + PortMapProcess）
///
/// Java原版架构：
/// - Route 被复用（全局UDP socket）
/// - ConnectionUDP 每个请求新建（对应Java的 PortMapProcess 每次调用 route.getConnection()）
pub struct FinalSpeedClient {
    route: Arc<Route>,
}

impl FinalSpeedClient {
    /// 创建新的FinalSpeed客户端
    pub async fn new() -> anyhow::Result<Self> {
        // 创建Route（客户端模式，绑定随机端口）
        // 对应Java: new Route(null, routePort, Route.mode_client, false, tcpEnable)
        let route = Route::new("0.0.0.0:0", MODE_CLIENT).await?;
        let route = Arc::new(route);

        // 启动UDP接收循环
        let route_clone = route.clone();
        tokio::spawn(async move {
            route_clone.start_receive_loop().await;
        });

        let client = FinalSpeedClient { route };

        log::debug!("FinalSpeedClient created, local_client_id={}", client.route.local_client_id);

        Ok(client)
    }

    /// 只做一次映射握手，用于启动时探测哪个 FinalSpeed 端口是活的
    pub async fn probe_port(
        &self,
        fs_host: &str,
        fs_port: u16,
        target_host: &str,
        target_port: u16,
    ) -> bool {
        let Ok(conn) = self.route.get_connection(fs_host, fs_port).await else {
            return false;
        };

        let request_json = match serde_json::to_string(&MapRequest {
            dst_address: target_host.to_string(),
            dst_port: target_port,
        }) {
            Ok(j) => j,
            Err(_) => {
                let _ = conn.close().await;
                return false;
            }
        };

        if conn.send(request_json.as_bytes()).await.is_err() {
            let _ = conn.close().await;
            return false;
        }

        let ok = match timeout(Duration::from_secs(3), conn.recv()).await {
            Ok(Ok(data)) => {
                let text = String::from_utf8_lossy(&data);
                serde_json::from_str::<MapResponse>(&text)
                    .map(|r| r.code == CODE_SUCCESS)
                    .unwrap_or(false)
            }
            _ => false,
        };

        let _ = conn.close().await;
        ok
    }

    /// 处理代理连接（对应Java的PortMapProcess构造函数）
    ///
    /// Java原版流程（PortMapProcess.java）：
    /// 1. route.getConnection() 创建新的 ConnectionUDP
    /// 2. 发送JSON映射请求 {"dst_address": "xxx", "dst_port": 8278}
    /// 3. 读取服务器响应
    /// 4. 如果成功(code==1)，启动双向转发
    /// 5. 完成后关闭 ConnectionUDP
    pub async fn handle_proxy_connection(
        &self,
        client_stream: TcpStream,
        fs_host: &str,
        fs_port: u16,
        target_host: &str,
        target_port: u16,
    ) -> anyhow::Result<()> {
        log::debug!(
            "Proxy connection: {}:{} via FS {}:{}",
            target_host, target_port, fs_host, fs_port
        );

        // 1. 创建新的RUDP连接（对应Java的 route.getConnection()）
        // Java原版：每个请求都创建新的ConnectionUDP
        let conn = self.route.get_connection(fs_host, fs_port).await?;

        log::debug!(
            "Created new ConnectionUDP: connect_id={}, to {}:{}",
            conn.connect_id, fs_host, fs_port
        );

        // 2. 发送JSON映射请求
        let map_request = MapRequest {
            dst_address: target_host.to_string(),
            dst_port: target_port,
        };
        let request_json = serde_json::to_string(&map_request)?;

        if let Err(e) = conn.send(request_json.as_bytes()).await {
            log::warn!("Failed to send map request: {}", e);
            let _ = conn.close().await;
            return Err(e.into());
        }

        // 3. 等待服务器响应
        // 超时压到 3s：可用端口通常 100~300ms 就回，10s 会让踩到死端口的切换过程变得极慢
        let response_data = match timeout(Duration::from_secs(3), conn.recv()).await {
            Ok(Ok(data)) => data,
            Ok(Err(e)) => {
                log::warn!("Failed to receive map response: {}", e);
                let _ = conn.close().await;
                return Err(e.into());
            }
            Err(_) => {
                log::warn!("Timeout waiting for map response");
                let _ = conn.close().await;
                return Err(anyhow::anyhow!("Timeout waiting for map response"));
            }
        };

        let response_json = String::from_utf8_lossy(&response_data);
        let response: MapResponse = match serde_json::from_str(&response_json) {
            Ok(r) => r,
            Err(e) => {
                log::warn!("Failed to parse map response: {}, raw: {}", e, response_json);
                let _ = conn.close().await;
                return Err(e.into());
            }
        };

        if response.code != CODE_SUCCESS {
            log::warn!(
                "FinalSpeed handshake failed: code={}, message={}",
                response.code,
                response.message
            );
            let _ = conn.close().await;
            return Err(anyhow::anyhow!(
                "FinalSpeed handshake failed: code={}, message={}",
                response.code,
                response.message
            ));
        }

        log::debug!("FinalSpeed handshake success for {}:{}", target_host, target_port);

        // 4. 启动双向数据转发
        let result = self.start_bidirectional_forward(client_stream, conn.clone()).await;

        // 5. 完成后关闭连接（对应Java的 conn.close_local()）
        let _ = conn.close().await;

        result
    }

    /// 双向数据转发（对应Java的Pipe.pipe）
    async fn start_bidirectional_forward(
        &self,
        client_stream: TcpStream,
        conn: Arc<ConnectionUDP>,
    ) -> anyhow::Result<()> {
        let (mut client_read, mut client_write) = client_stream.into_split();

        // 线程1: 客户端 -> FinalSpeed（对应Java的Pipe srcIs -> tos）
        let conn_clone = conn.clone();
        let forward_to_fs = tokio::spawn(async move {
            let mut buf = vec![0u8; 8192];
            loop {
                match client_read.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        if conn_clone.send(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        // 线程2: FinalSpeed -> 客户端（对应Java的Pipe tis -> srcOs）
        let conn_clone = conn.clone();
        let forward_to_client = tokio::spawn(async move {
            loop {
                match conn_clone.recv().await {
                    Ok(data) if !data.is_empty() => {
                        if client_write.write_all(&data).await.is_err() {
                            break;
                        }
                    }
                    _ => break,
                }
            }
        });

        // 等待任一方向完成
        tokio::select! {
            _ = forward_to_fs => {}
            _ = forward_to_client => {}
        }

        Ok(())
    }
}
