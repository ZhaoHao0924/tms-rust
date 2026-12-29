use super::client::FinalSpeedClient;
use parking_lot::RwLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::net::TcpListener;

/// 全局端口状态（支持多端口容错和持久化）
pub struct FsPortState {
    /// 所有可用端口
    ports: Vec<u16>,
    /// 当前使用的端口索引
    current_index: AtomicUsize,
    /// 探测出来确实能握手的端口；为空表示未知，按全部端口轮换
    alive: RwLock<Vec<u16>>,
}

impl FsPortState {
    pub fn new(ports: Vec<u16>) -> Self {
        Self {
            ports,
            current_index: AtomicUsize::new(0),
            alive: RwLock::new(Vec::new()),
        }
    }

    /// 记录探测结果，之后轮换只在活端口里挑
    pub fn set_alive(&self, alive: Vec<u16>) {
        *self.alive.write() = alive;
    }

    /// 获取当前端口
    pub fn current_port(&self) -> u16 {
        let idx = self.current_index.load(Ordering::SeqCst);
        self.ports.get(idx).copied().unwrap_or(8279)
    }

    /// 切换到下一个端口，返回新端口
    ///
    /// 已知活端口时只在活端口里轮换 —— 13 个端口里经常有一半是死的，
    /// 轮到死端口就要白等一次 3s 超时。
    pub fn switch_to_next(&self) -> u16 {
        let usable: Vec<u16> = {
            let alive = self.alive.read();
            if alive.is_empty() {
                self.ports.clone()
            } else {
                alive.clone()
            }
        };

        if usable.len() <= 1 {
            return self.current_port();
        }

        let cur = self.current_port();
        let pos = usable.iter().position(|&p| p == cur).unwrap_or(0);
        let new_port = usable[(pos + 1) % usable.len()];

        self.set_port(new_port);
        log::info!(
            "FsPortState: Switched to next port: {} -> {} (候选 {:?})",
            cur,
            new_port,
            usable
        );
        new_port
    }

    /// 直接指定当前端口（探测到可用端口后调用）
    pub fn set_port(&self, port: u16) -> bool {
        match self.ports.iter().position(|&p| p == port) {
            Some(idx) => {
                self.current_index.store(idx, Ordering::SeqCst);
                true
            }
            None => false,
        }
    }

    /// 获取所有端口
    pub fn all_ports(&self) -> &[u16] {
        &self.ports
    }

    /// 获取端口数量
    pub fn port_count(&self) -> usize {
        self.ports.len()
    }
}

pub struct ProxyServer {
    fs_client: Arc<FinalSpeedClient>,
}

impl ProxyServer {
    pub fn new(fs_client: Arc<FinalSpeedClient>) -> Self {
        Self { fs_client }
    }

    /// 启动本地代理服务器（使用全局端口状态）
    pub async fn start(
        &self,
        local_port: u16,
        fs_host: String,
        target_host: String,
        target_port: u16,
        port_state: Arc<FsPortState>,
    ) -> anyhow::Result<()> {
        let addr = format!("127.0.0.1:{}", local_port);
        let listener = TcpListener::bind(&addr).await?;

        log::info!("Local proxy server started on {}", addr);
        log::info!(
            "Proxying to {}:{} via FinalSpeed {}:{} (ports: {:?})",
            target_host,
            target_port,
            fs_host,
            port_state.current_port(),
            port_state.all_ports()
        );

        loop {
            match listener.accept().await {
                Ok((stream, client_addr)) => {
                    log::debug!("Accepted connection from {}", client_addr);

                    // 关掉 Nagle：播放列表只有几百字节，攒包会平白多出几十毫秒
                    let _ = stream.set_nodelay(true);

                    let fs_client = self.fs_client.clone();
                    let fs_host = fs_host.clone();
                    let target_host = target_host.clone();
                    let port_state = port_state.clone();

                    // 为每个连接启动处理任务
                    tokio::spawn(async move {
                        // 使用全局端口状态中的当前端口
                        let fs_port = port_state.current_port();

                        log::debug!(
                            "Using FinalSpeed port {} for connection",
                            fs_port
                        );

                        let result = fs_client
                            .handle_proxy_connection(
                                stream,
                                &fs_host,
                                fs_port,
                                &target_host,
                                target_port,
                            )
                            .await;

                        if let Err(e) = result {
                            log::warn!(
                                "FinalSpeed port {} failed: {}, switching to next port",
                                fs_port,
                                e
                            );

                            // 切换到下一个端口（全局生效，下次连接/新频道会使用新端口）
                            let new_port = port_state.switch_to_next();
                            log::info!(
                                "Next connection will use FinalSpeed port: {}",
                                new_port
                            );
                        }
                    });
                }
                Err(e) => {
                    log::error!("Failed to accept connection: {}", e);
                }
            }
        }
    }
}

/// 获取所有可用的 FinalSpeed 端口
pub async fn get_fs_ports(host: &str, port: u16) -> Vec<u16> {
    let url = format!("http://{}:{}/acc_port.txt", host, port);

    match reqwest::get(&url).await {
        Ok(response) => {
            if let Ok(text) = response.text().await {
                let ports: Vec<u16> = text
                    .split(|c: char| c.is_whitespace() || c == ',')
                    .filter_map(|s| s.trim().parse().ok())
                    .collect();

                if ports.is_empty() {
                    vec![8279]
                } else {
                    ports
                }
            } else {
                vec![8279]
            }
        }
        Err(_) => vec![8279],
    }
}