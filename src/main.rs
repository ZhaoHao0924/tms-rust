use axum::{
    extract::{Form, Path, Query, Request, State},
    http::{header, HeaderMap, StatusCode, Uri},
    middleware::Next,
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
    Json, Router,
};
use futures::StreamExt;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tms_rust::config;
use tms_rust::crypto::CryptoService;
use tms_rust::finalspeed::{get_fs_ports, FinalSpeedClient, FsPortState, ProxyServer};
use tms_rust::livetv::LiveTVService;
use tms_rust::playauth;

const LOCAL_PROXY_PORT_START: u16 = 28279;

/// HTTP 服务端口，可用环境变量 PORT 覆盖（默认 5000）
fn server_port() -> u16 {
    std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5000)
}

/// 分片缓存有效期：直播分片只在十几秒内有意义
const SEG_CACHE_TTL_SECS: u64 = 30;
/// 分片缓存条数上限（单段 2~4MB，12 条约 40MB）
const SEG_CACHE_MAX: usize = 12;

struct SegEntry {
    at: std::time::Instant,
    data: bytes::Bytes,
    content_type: String,
}

/// 应用状态
struct AppState {
    livetv_service: Arc<LiveTVService>,
    fs_client: Arc<FinalSpeedClient>,
    /// host:port -> 本地代理端口的映射（与Java版一致）
    proxy_ports: Arc<RwLock<HashMap<String, u16>>>,
    /// 下一个可用的代理端口
    next_proxy_port: Arc<RwLock<u16>>,
    /// M3U缓存（按base_url缓存）
    m3u_cache: Arc<RwLock<HashMap<String, String>>>,
    /// FinalSpeed加速端口状态（host -> FsPortState，支持多端口，全局共享）
    fs_port_cache: Arc<RwLock<HashMap<String, Arc<FsPortState>>>>,
    /// 全局复用的 HTTP 客户端
    ///
    /// 本地代理是「一条 TCP 连接 = 一个新 RUDP 连接 + 一次 JSON 握手」，
    /// 如果每个请求都新建 Client，就会退化成每个分片都重新握手，切换频道明显变慢。
    /// 这里保持连接池，让连续的播放列表/分片请求复用同一条连接。
    http: reqwest::Client,
    /// 分片短缓存：播放器偶尔会重取同一段，重复下载会白白吃掉本就紧张的带宽
    seg_cache: Arc<RwLock<HashMap<String, SegEntry>>>,
    /// 正在预取的分片（避免预取和播放器请求各下一份）
    seg_inflight: Arc<RwLock<std::collections::HashSet<String>>>,
}

impl AppState {
    fn new(livetv_service: Arc<LiveTVService>, fs_client: Arc<FinalSpeedClient>) -> Self {
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(8)
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(5))
            // 分片可能有几 MB，不设整体超时，避免大分片被掐断
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());

        AppState {
            livetv_service,
            fs_client,
            proxy_ports: Arc::new(RwLock::new(HashMap::new())),
            next_proxy_port: Arc::new(RwLock::new(LOCAL_PROXY_PORT_START)),
            m3u_cache: Arc::new(RwLock::new(HashMap::new())),
            fs_port_cache: Arc::new(RwLock::new(HashMap::new())),
            http,
            seg_cache: Arc::new(RwLock::new(HashMap::new())),
            seg_inflight: Arc::new(RwLock::new(std::collections::HashSet::new())),
        }
    }

    /// 读分片缓存（过期视为未命中）
    fn seg_get(&self, key: &str) -> Option<(bytes::Bytes, String)> {
        let cache = self.seg_cache.read();
        let e = cache.get(key)?;
        if e.at.elapsed().as_secs() > SEG_CACHE_TTL_SECS {
            return None;
        }
        Some((e.data.clone(), e.content_type.clone()))
    }

    /// 写分片缓存，超上限按最旧淘汰
    fn seg_put(&self, key: String, data: bytes::Bytes, content_type: String) {
        let mut cache = self.seg_cache.write();
        if cache.len() >= SEG_CACHE_MAX {
            if let Some(old) = cache
                .iter()
                .min_by_key(|(_, v)| v.at)
                .map(|(k, _)| k.clone())
            {
                cache.remove(&old);
            }
        }
        cache.insert(
            key,
            SegEntry {
                at: std::time::Instant::now(),
                data,
                content_type,
            },
        );
    }

    /// 获取FinalSpeed端口状态（支持多端口，全局共享）
    async fn get_fs_port_state(&self, host: &str, port: u16) -> Arc<FsPortState> {
        // 先检查缓存
        {
            let cache = self.fs_port_cache.read();
            if let Some(state) = cache.get(host) {
                return state.clone();
            }
        }

        // 没有缓存，请求一次获取所有端口
        let ports = get_fs_ports(host, port).await;

        log::info!(
            "Fetched FinalSpeed ports for {}: {:?}",
            host,
            ports
        );

        let state = Arc::new(FsPortState::new(ports));

        // 存入缓存
        {
            let mut cache = self.fs_port_cache.write();
            cache.insert(host.to_string(), state.clone());
        }

        state
    }

    /// 获取或创建代理端口（按host:port缓存，使用全局端口状态）
    async fn get_or_create_proxy(&self, host: &str, port: u16) -> anyhow::Result<u16> {
        let cache_key = format!("{}:{}", host, port);

        // 检查是否已有代理
        {
            let ports = self.proxy_ports.read();
            if let Some(&local_port) = ports.get(&cache_key) {
                return Ok(local_port);
            }
        }

        // 获取全局端口状态（会被 ProxyServer 共享）
        let port_state = self.get_fs_port_state(host, port).await;

        // 分配新端口
        let local_port = {
            let mut next_port = self.next_proxy_port.write();
            let p = *next_port;
            *next_port += 1;
            p
        };

        // 启动代理服务器（传入全局端口状态）
        let proxy_server = ProxyServer::new(self.fs_client.clone());
        let fs_host = host.to_string();
        let target_host = host.to_string();
        let target_port = port;

        tokio::spawn(async move {
            if let Err(e) = proxy_server
                .start(local_port, fs_host, target_host, target_port, port_state)
                .await
            {
                log::error!("Proxy server error for port {}: {}", local_port, e);
            }
        });

        // 等待代理启动
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // 保存映射
        {
            let mut ports = self.proxy_ports.write();
            ports.insert(cache_key.clone(), local_port);
        }

        log::info!("Created proxy for {} on local port {}", cache_key, local_port);
        Ok(local_port)
    }
}

/// 解析上游地址，返回 (host, port, 目录前缀, 透传的鉴权参数)
///
/// 例：`http://203.0.113.30:8278/lr/TOKEN/playlist.m3u8?cu=..&cd=..&cp=..&tid={TID}&tsum={TSUM}`
/// 得到 `("203.0.113.30", 8278, "/lr/TOKEN/", [("cu",".."), ("cd",".."), ("cp","..")])`
///
/// tid/tsum 由本地重新生成、ct 本地计算，其余参数原样透传。
fn parse_upstream(url_str: &str) -> Option<(String, u16, String, Vec<(String, String)>)> {
    let url = url::Url::parse(url_str).ok()?;
    let host = url.host_str()?.to_string();
    let port = url.port().unwrap_or(80);

    let path = url.path();
    let prefix = match path.rfind('/') {
        Some(i) => path[..=i].to_string(),
        None => "/".to_string(),
    };

    let mut params = Vec::new();
    for (k, v) in url.query_pairs() {
        if matches!(k.as_ref(), "tid" | "tsum" | "ct") {
            continue;
        }
        params.push((k.to_string(), v.to_string()));
    }

    Some((host, port, prefix, params))
}

/// 登录态 Cookie 名（值即口令本身，HttpOnly 防止页面脚本读取）
const COOKIE_NAME: &str = "tms_admin";
/// 登录有效期：7 天
const COOKIE_MAX_AGE: u32 = 7 * 24 * 3600;

fn set_cookie_header(token: &str) -> String {
    format!(
        "{}={}; Path=/; HttpOnly; SameSite=Lax; Max-Age={}",
        COOKIE_NAME, token, COOKIE_MAX_AGE
    )
}

fn clear_cookie_header() -> String {
    format!("{}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0", COOKIE_NAME)
}

/// 从 Cookie 里取口令
fn cookie_token(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    raw.split(';')
        .filter_map(|kv| kv.trim().split_once('='))
        .find(|(k, _)| *k == COOKIE_NAME)
        .map(|(_, v)| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// 从查询串取口令（`?token=xxx`）
fn query_token(uri: &Uri) -> Option<String> {
    uri.query()?
        .split('&')
        .filter_map(|kv| kv.split_once('='))
        .find(|(k, _)| *k == "token")
        .map(|(_, v)| v.to_string())
        .filter(|v| !v.is_empty())
}

/// 是否已授权：未设置 ADMIN_TOKEN 时一律放行（兼容旧部署）
///
/// 三种来源任一命中即可：`X-Admin-Token` 头、`?token=` 查询串、登录后下发的 Cookie。
fn is_authorized(headers: &HeaderMap, uri: &Uri) -> bool {
    let Some(expected) = config::admin_token() else {
        return true;
    };

    let from_header = headers
        .get("x-admin-token")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string());

    [
        from_header,
        query_token(uri),
        cookie_token(headers),
    ]
    .iter()
    .flatten()
    .any(|t| t == &expected)
}

/// `/api/*` 的鉴权中间件：未授权直接 401
async fn admin_guard(req: Request, next: Next) -> Response {
    if is_authorized(req.headers(), req.uri()) {
        return next.run(req).await;
    }

    (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({
            "ok": false,
            "message": "未授权：请先登录，或带上 ?token=你的口令"
        })),
    )
        .into_response()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // 初始化日志
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    log::info!("Starting TMS Rust server...");

    // 0. 加载配置（device_id 支持运行期修改）
    let cfg = config::load();
    log::info!("Config loaded: device_id={}", cfg.device_id);

    // 1. 创建FinalSpeed客户端（全局唯一，与Java版一致）
    let fs_client = Arc::new(FinalSpeedClient::new().await?);
    log::info!("FinalSpeed client initialized");

    // 2. 创建并初始化LiveTV服务
    let livetv_service = Arc::new(LiveTVService::new());
    log::info!("Initializing LiveTV service...");
    livetv_service.initialize().await?;

    // 3. 创建应用状态
    let app_state = Arc::new(AppState::new(livetv_service.clone(), fs_client));

    // 4. 预创建代理端口（优先用 relay 线路解析服务器信息）
    let mut upstream: Option<(String, u16)> = None;
    let channels = livetv_service.get_all_channels();
    if let Some(channel) = channels.first() {
        let template = channel.relay_url.as_deref().unwrap_or(channel.url.as_str());
        if let Some((host, port, _, _)) = parse_upstream(template) {
            let local_port = app_state.get_or_create_proxy(&host, port).await?;
            let port_state = app_state.get_fs_port_state(&host, port).await;
            log::info!(
                "Pre-created proxy: {}:{} -> 127.0.0.1:{} (FinalSpeed ports: {:?}, current: {})",
                host, port, local_port, port_state.all_ports(), port_state.current_port()
            );
            upstream = Some((host, port));
        }
    }

    // 5. 构建HTTP路由
    // /api/* 统一走中间件，未授权直接 401；
    // /config 单独处理，未登录时跳登录页而不是抛 401（浏览器体验）
    let admin_routes = Router::new()
        .route("/api/config", get(api_get_config).post(api_set_config))
        .route("/api/check", post(api_check_device))
        .route("/api/channels", get(api_channels))
        .route_layer(axum::middleware::from_fn(admin_guard));

    let app = Router::new()
        .route("/", get(root_page))
        .route("/login", post(login_submit))
        .route("/logout", get(logout))
        .route("/config", get(config_page))
        .route("/healthz", get(|| async { "TMS Rust server is running" }))
        .route("/m3u", get(get_m3u))
        .route("/smt/{stream_id}", get(proxy_stream))
        .route("/smt/{stream_id}/{*path}", get(proxy_stream_with_path))
        .merge(admin_routes)
        .with_state(app_state.clone());

    // 6. 启动HTTP服务器
    let port = server_port();
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;

    // 预热：FinalSpeed 里总有几个端口是死的，命中死端口要等一次超时才切换。
    // 这里在后台并行探测所有端口，挑出能用的先设上，再把前几个频道各打一次，
    // 用户第一次点开频道时通道已经是热的。
    {
        let warm_targets: Vec<(String, String)> = livetv_service
            .get_all_channels()
            .iter()
            .take(3)
            .filter_map(|c| {
                let id = c.id.to_string();
                playauth::ticket(&id).map(|t| (id, t))
            })
            .collect();

        if let Some((host, target_port)) = upstream.clone() {
            let fs_client = app_state.fs_client.clone();
            let port_state = app_state.get_fs_port_state(&host, target_port).await;
            let http = app_state.http.clone();

            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(300)).await;

                // 1) 并行探测，选可用端口
                let ports: Vec<u16> = port_state.all_ports().to_vec();
                let probes = ports.iter().map(|&p| {
                    let c = fs_client.clone();
                    let h = host.clone();
                    async move { (p, c.probe_port(&h, p, &h, target_port).await) }
                });
                let results = futures::future::join_all(probes).await;

                let alive: Vec<u16> = results.iter().filter(|(_, ok)| *ok).map(|(p, _)| *p).collect();
                if let Some(&best) = alive.first() {
                    port_state.set_alive(alive.clone());
                    port_state.set_port(best);
                    log::info!(
                        "端口探测：{} 个端口可用 {:?}，已选用 {}",
                        alive.len(),
                        alive,
                        best
                    );
                } else {
                    log::warn!("端口探测：全部端口无响应，沿用当前端口 {}", port_state.current_port());
                }

                // 2) 预热几个频道，顺带把连接池打热
                for (id, ticket) in warm_targets {
                    let url = format!("http://127.0.0.1:{}/smt/{}?{}", port, id, ticket);
                    let t0 = std::time::Instant::now();
                    match http.get(&url).send().await {
                        Ok(resp) => {
                            let code = resp.status();
                            let _ = resp.bytes().await;
                            log::info!("预热频道 {} 完成: {} 用时 {:?}", id, code, t0.elapsed());
                        }
                        Err(e) => log::warn!("预热频道 {} 失败: {}", id, e),
                    }
                }
                log::info!("预热结束，FinalSpeed 通道已就绪");
            });
        }
    }

    log::info!("HTTP server listening on http://{}", addr);
    log::info!("M3U playlist: http://127.0.0.1:{}/m3u", port);
    log::info!("Login page:   http://127.0.0.1:{}/", port);
    log::info!("Config page:  http://127.0.0.1:{}/config", port);
    if config::admin_token().is_some() {
        log::info!("Admin auth: 已启用（/config 与 /api/* 需要 token）");
    } else {
        log::warn!("Admin auth: 未启用，/config 与 /api/* 对外开放，公网部署建议设置 ADMIN_TOKEN");
    }

    if playauth::enabled() {
        log::info!(
            "Play sign: 已启用，播放地址带签名，有效期 {} 秒",
            playauth::ttl()
        );
    } else {
        log::warn!("Play sign: 未启用，任何人拿到 /m3u 即可播放（可设 PLAY_SIGN_KEY 开启）");
    }

    axum::serve(listener, app).await?;

    Ok(())
}

/// 根路径：已登录直接进配置页，否则给登录页
async fn root_page(headers: HeaderMap, uri: Uri) -> Response {
    if is_authorized(&headers, &uri) {
        return Redirect::to("/config").into_response();
    }
    // ?e=1 表示上次登录失败
    let html = if uri.query().map(|q| q.contains("e=1")).unwrap_or(false) {
        LOGIN_HTML.replace("<!--ERR-->", "<div class=\"err\">口令不正确，请重试</div>")
    } else {
        LOGIN_HTML.replace("<!--ERR-->", "")
    };
    Html(html).into_response()
}

#[derive(Deserialize)]
struct LoginReq {
    token: String,
}

/// 登录：校验口令成功后下发 Cookie，再跳配置页
async fn login_submit(Form(req): Form<LoginReq>) -> Response {
    let ok = match config::admin_token() {
        // 未启用口令，直接放行
        None => true,
        Some(expected) => req.token.trim() == expected,
    };

    if !ok {
        log::warn!("登录失败：口令不正确");
        return Redirect::to("/?e=1").into_response();
    }

    log::info!("管理员登录成功");
    (
        [(header::SET_COOKIE, set_cookie_header(req.token.trim()))],
        Redirect::to("/config"),
    )
        .into_response()
}

/// 登出：清 Cookie 回登录页
async fn logout() -> Response {
    ([(header::SET_COOKIE, clear_cookie_header())], Redirect::to("/")).into_response()
}

/// 配置页：未登录跳登录页；用 ?token= 打开时顺手种 Cookie
async fn config_page(headers: HeaderMap, uri: Uri) -> Response {
    if !is_authorized(&headers, &uri) {
        return Redirect::to("/").into_response();
    }

    if cookie_token(&headers).is_none() {
        if let Some(t) = query_token(&uri) {
            return (
                [(header::SET_COOKIE, set_cookie_header(&t))],
                Redirect::to("/config"),
            )
                .into_response();
        }
    }

    Html(CONFIG_HTML).into_response()
}

#[derive(Serialize)]
struct ConfigView {
    device_id: String,
    default_device_id: String,
    channel_count: usize,
}

/// 读取当前配置
async fn api_get_config(State(state): State<Arc<AppState>>) -> Json<ConfigView> {
    Json(ConfigView {
        device_id: config::device_id(),
        default_device_id: config::DEFAULT_DEVICE_ID.to_string(),
        channel_count: state.livetv_service.get_all_channels().len(),
    })
}

#[derive(Serialize)]
struct ChannelView {
    id: i32,
    name: String,
    group: String,
    logo: String,
    /// 相对播放地址，页面自行拼上 origin
    url: String,
}

#[derive(Serialize)]
struct ChannelListResp {
    total: usize,
    channels: Vec<ChannelView>,
}

/// 频道列表（需口令）：给配置页展示用
async fn api_channels(State(state): State<Arc<AppState>>) -> Json<ChannelListResp> {
    let mut channels: Vec<ChannelView> = state
        .livetv_service
        .get_all_channels()
        .into_iter()
        .map(|c| ChannelView {
            id: c.id,
            name: c.name,
            group: state
                .livetv_service
                .get_category_name(c.category_id)
                .unwrap_or_else(|| "未分组".to_string()),
            logo: c.logo.unwrap_or_default(),
            // 配置页里点「打开」要能直接播，所以这里也带上签名
            url: playauth::append_ticket(&format!("/smt/{}", c.id), &c.id.to_string()),
        })
        .collect();

    channels.sort_by(|a, b| a.group.cmp(&b.group).then(a.id.cmp(&b.id)));

    Json(ChannelListResp {
        total: channels.len(),
        channels,
    })
}

#[derive(Deserialize)]
struct DeviceReq {
    device_id: String,
}

#[derive(Serialize)]
struct SaveResp {
    ok: bool,
    message: String,
    channel_count: usize,
}

/// 保存 device_id 并立即生效
///
/// 频道列表和 relay 参数都是按设备号下发的，所以改完必须重新拉取，
/// 同时清掉按 base_url 缓存的 M3U。
async fn api_set_config(
    State(state): State<Arc<AppState>>,
    Json(req): Json<DeviceReq>,
) -> Json<SaveResp> {
    let previous = config::device_id();

    if let Err(e) = config::set_device_id(&req.device_id) {
        return Json(SaveResp {
            ok: false,
            message: e.to_string(),
            channel_count: 0,
        });
    }

    state.m3u_cache.write().clear();

    let reload_result = state.livetv_service.reload().await;
    let count = state.livetv_service.get_all_channels().len();

    // 格式合法但实际不可用（拉不到频道 / 请求失败）时回滚，
    // 否则一次手滑就会把磁盘上的配置写坏，容器重启后服务直接不可用。
    let failure = match &reload_result {
        Err(e) => Some(format!("重新加载频道失败：{}", e)),
        Ok(_) if count == 0 => {
            Some("该 device_id 拉不到任何频道（可能已失效或从未激活）".to_string())
        }
        Ok(_) => None,
    };

    if let Some(reason) = failure {
        log::warn!(
            "device_id {} 不可用（{}），回滚到 {}",
            req.device_id,
            reason,
            previous
        );

        let _ = config::set_device_id(&previous);
        state.m3u_cache.write().clear();
        let _ = state.livetv_service.reload().await;
        let restored = state.livetv_service.get_all_channels().len();

        return Json(SaveResp {
            ok: false,
            message: format!(
                "保存失败，已回滚为 {}：{}。可用「检测有效性」先确认设备号。",
                previous, reason
            ),
            channel_count: restored,
        });
    }

    log::info!(
        "device_id updated to {}, reloaded {} channels",
        config::device_id(),
        count
    );

    Json(SaveResp {
        ok: true,
        message: format!("已保存并生效，重新加载了 {} 个频道", count),
        channel_count: count,
    })
}

#[derive(Serialize)]
struct CheckResp {
    ok: bool,
    message: String,
    detail: String,
}

/// 检测 device_id 是否真正有效
async fn api_check_device(
    State(state): State<Arc<AppState>>,
    Json(req): Json<DeviceReq>,
) -> Json<CheckResp> {
    let device_id = req.device_id.trim().to_string();
    match probe_device(&state, &device_id).await {
        Ok((message, detail)) => Json(CheckResp {
            ok: true,
            message,
            detail,
        }),
        Err(e) => Json(CheckResp {
            ok: false,
            message: e.to_string(),
            detail: String::new(),
        }),
    }
}

/// 真实检测：拉分类 → 拉频道 → 用候选设备号签名 → 实际请求一次播放列表
///
/// 只调 API 无法判断有效性（接口对任意设备号都返回数据），必须走到
/// 流媒体服务端的鉴权这一步，才能确认这组 relay 参数是否可用。
async fn probe_device(state: &Arc<AppState>, device_id: &str) -> anyhow::Result<(String, String)> {
    config::validate_device_id(device_id)?;

    let svc = &state.livetv_service;

    let cats = svc.fetch_categories_for(device_id).await?;
    if cats.is_empty() {
        anyhow::bail!("接口未返回任何分类，device_id 可能无效");
    }

    // 取前三个分类，找一个可用的样本频道
    let mut sample = None;
    for cat in cats.iter().take(3) {
        let chans = svc.fetch_channels_for(device_id, cat.id).await?;
        if let Some(ch) = chans.into_iter().find(|c| !c.url.is_empty()) {
            sample = Some((ch, cat.name.clone()));
            break;
        }
    }
    let (ch, cat_name) = sample.ok_or_else(|| anyhow::anyhow!("前 3 个分类里没有任何频道"))?;

    let template = ch.relay_url.as_deref().unwrap_or(ch.url.as_str());
    let (host, port, prefix, extra) =
        parse_upstream(template).ok_or_else(|| anyhow::anyhow!("样本频道地址无法解析"))?;

    let proxy_port = state.get_or_create_proxy(&host, port).await?;

    // 用候选设备号签名，不影响当前生效配置
    let playlist_uri = format!("{}playlist.m3u8", prefix);
    let (ct, tsum, tid) = CryptoService::sign_uri_with(&playlist_uri, device_id);

    let mut query = String::new();
    for (k, v) in &extra {
        query.push_str(k);
        query.push('=');
        query.push_str(v);
        query.push('&');
    }
    query.push_str(&format!("tid={}&tsum={}&ct={}", tid, tsum, ct));

    let url = format!("http://127.0.0.1:{}{}?{}", proxy_port, playlist_uri, query);
    log::debug!("Probe {} -> {}", device_id, url);

    let resp = reqwest::Client::new()
        .get(&url)
        .timeout(Duration::from_secs(20))
        .send()
        .await?;

    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();

    if status.is_success() && body.contains("#EXTM3U") {
        let first_seg = body
            .lines()
            .map(|l| l.trim())
            .find(|l| !l.is_empty() && !l.starts_with('#'))
            .unwrap_or("-");
        Ok((
            format!("device_id 有效，接口返回 {} 个分类", cats.len()),
            format!(
                "样本频道：{}（{}）\n播放列表正常，首个分片：{}",
                ch.name, cat_name, first_seg
            ),
        ))
    } else {
        anyhow::bail!(
            "播放列表返回 {}，该 device_id 未通过鉴权（下发的频道参数可能已作废）",
            status.as_u16()
        )
    }
}

/// 从 headers 获取 base_url
fn get_base_url(headers: &HeaderMap) -> String {
    let scheme = if headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        == Some("https")
    {
        "https"
    } else {
        "http"
    };

    let host = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost:5000");

    format!("{}://{}", scheme, host)
}

/// 给 M3U 里的每条频道地址追加签名参数
///
/// 缓存里存的是不带签名的版本，每次响应时现签，避免缓存把过期时间一起缓存住。
fn sign_m3u(content: &str) -> String {
    if !playauth::enabled() {
        return content.to_string();
    }

    let mut out = String::with_capacity(content.len() + content.len() / 8);

    for line in content.lines() {
        let trimmed = line.trim();

        if trimmed.is_empty() || trimmed.starts_with('#') || !trimmed.contains("/smt/") {
            out.push_str(line);
            out.push('\n');
            continue;
        }

        let id = trimmed.rsplit("/smt/").next().unwrap_or("");
        out.push_str(&playauth::append_ticket(trimmed, id));
        out.push('\n');
    }

    out
}

/// 获取M3U播放列表（缓存不带签名的版本）
async fn get_m3u(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let base_url = get_base_url(&headers);

    // 有缓存直接返回（缓存内容不含签名，此处现签）
    {
        let cache = state.m3u_cache.read();
        if let Some(content) = cache.get(&base_url) {
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "audio/x-mpegurl; charset=utf-8")],
                sign_m3u(content),
            );
        }
    }

    // 没有缓存，生成一次
    let channels = state.livetv_service.get_all_channels();
    let mut m3u = String::from("#EXTM3U\n");

    for channel in channels {
        let stream_id = channel.id.to_string();
        let logo = channel.logo.as_deref().unwrap_or("");
        let group = state
            .livetv_service
            .get_category_name(channel.category_id)
            .unwrap_or_default();

        m3u.push_str(&format!(
            "#EXTINF:-1 tvg-id=\"{}\" tvg-logo=\"{}\" tvg-name=\"{}\" group-title=\"{}\",{}\n",
            stream_id, logo, channel.name, group, channel.name
        ));
        m3u.push_str(&format!("{}/smt/{}\n", base_url, stream_id));
    }

    // 存入缓存
    {
        let mut cache = state.m3u_cache.write();
        cache.insert(base_url, m3u.clone());
    }

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "audio/x-mpegurl; charset=utf-8")],
        sign_m3u(&m3u),
    )
}

/// 播放地址的签名参数
#[derive(Deserialize, Default)]
struct PlayQuery {
    e: Option<String>,
    s: Option<String>,
}

/// 校验播放签名，失败返回 403
fn check_play_auth(stream_id: &str, q: &PlayQuery) -> Result<(), Response> {
    playauth::verify(stream_id, q.e.as_deref(), q.s.as_deref()).map_err(|msg| {
        log::warn!("播放签名校验失败 id={} 原因={}", stream_id, msg);
        (
            StatusCode::FORBIDDEN,
            format!("403 {}\n", msg),
        )
            .into_response()
    })
}

/// 代理流媒体请求
async fn proxy_stream(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(stream_id): Path<String>,
    Query(q): Query<PlayQuery>,
) -> Response {
    if let Err(resp) = check_play_auth(&stream_id, &q) {
        return resp;
    }
    let base_url = get_base_url(&headers);
    proxy_stream_internal(state, &stream_id, "playlist.m3u8", &base_url).await
}

/// 代理流媒体请求（带子路径）
async fn proxy_stream_with_path(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((stream_id, path)): Path<(String, String)>,
    Query(q): Query<PlayQuery>,
) -> Response {
    if let Err(resp) = check_play_auth(&stream_id, &q) {
        return resp;
    }
    let base_url = get_base_url(&headers);
    proxy_stream_internal(state, &stream_id, &path, &base_url).await
}

/// 构造转发到本地代理的目标地址（播放请求和预取共用）
async fn build_target_url(
    state: &Arc<AppState>,
    stream_id: &str,
    path: &str,
) -> Result<String, Response> {
    let channel = match state.livetv_service.get_channel_by_stream_id(stream_id) {
        Some(ch) => ch,
        None => return Err((StatusCode::NOT_FOUND, "Channel not found").into_response()),
    };

    // relay 线路优先（带 cu/cd/cp/cn/rp 鉴权参数），没有则回退到 tv_url 直连
    let template = channel.relay_url.as_deref().unwrap_or(channel.url.as_str());

    let (host, port, prefix, extra) = match parse_upstream(template) {
        Some(v) => v,
        None => {
            log::error!("Bad channel url: {}", template);
            return Err((StatusCode::INTERNAL_SERVER_ERROR, "Bad channel url").into_response());
        }
    };

    // 获取或创建代理端口（使用全局端口状态）
    let proxy_port = match state.get_or_create_proxy(&host, port).await {
        Ok(port) => port,
        Err(e) => {
            log::error!("Failed to create proxy: {}", e);
            return Err(
                (StatusCode::INTERNAL_SERVER_ERROR, format!("Error: {}", e)).into_response(),
            );
        }
    };

    // 签名始终针对播放列表路径，分片复用同一个 tsum（与服务端实际行为一致）
    let playlist_uri = format!("{}playlist.m3u8", prefix);
    let (ct, tsum, tid) = CryptoService::sign_uri(&playlist_uri);

    let mut query = String::new();
    for (k, v) in &extra {
        query.push_str(k);
        query.push('=');
        query.push_str(v);
        query.push('&');
    }
    query.push_str(&format!("tid={}&tsum={}&ct={}", tid, tsum, ct));

    Ok(format!(
        "http://127.0.0.1:{}{}{}?{}",
        proxy_port, prefix, path, query
    ))
}

/// 预取直播边缘的几个分片
///
/// 直播 HLS 的节奏是「每 10 秒发布一段、下载要几秒」，播放器一拿到播放列表就会来取最新段。
/// 这里提前把它拉下来放进缓存，播放器来取时直接命中（或等这同一个下载完成），
/// 既不会重复占用带宽，也能让起播更快、缓冲更早建立。
///
/// 注意：出口带宽是硬上限（本机实测 4~7 Mbps）。预取会和播放器当前正在取的那一段
/// 抢带宽，带宽紧张时反而更慢，所以**默认关闭**（0）。
/// 带宽充裕时可设 `PREFETCH_SEGMENTS=1` 让起播更快。
fn prefetch_count() -> usize {
    std::env::var("PREFETCH_SEGMENTS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(0)
        .min(4)
}

fn spawn_segment_prefetch(state: Arc<AppState>, stream_id: String, seg_names: Vec<String>) {
    let n = prefetch_count();
    if seg_names.is_empty() || n == 0 {
        return;
    }

    let targets: Vec<String> = seg_names.iter().rev().take(n).cloned().collect();

    tokio::spawn(async move {
        for name in targets {
            let key = format!("{}/{}", stream_id, name);
            if state.seg_get(&key).is_some() {
                continue;
            }
            {
                let mut inflight = state.seg_inflight.write();
                if !inflight.insert(key.clone()) {
                    continue;
                }
            }

            let url = match build_target_url(&state, &stream_id, &name).await {
                Ok(u) => u,
                Err(_) => {
                    state.seg_inflight.write().remove(&key);
                    continue;
                }
            };

            let t0 = std::time::Instant::now();
            match state.http.get(&url).send().await {
                Ok(resp) => {
                    let ct = resp
                        .headers()
                        .get(header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("video/mp2t")
                        .to_string();
                    if let Ok(b) = resp.bytes().await {
                        if !b.is_empty() {
                            log::debug!(
                                "预取分片 {} {}B 用时 {:?}",
                                name,
                                b.len(),
                                t0.elapsed()
                            );
                            state.seg_put(key.clone(), b, ct);
                        }
                    }
                }
                Err(e) => log::debug!("预取分片 {} 失败: {}", name, e),
            }

            state.seg_inflight.write().remove(&key);
        }
    });
}

/// 内部代理实现
async fn proxy_stream_internal(
    state: Arc<AppState>,
    stream_id: &str,
    path: &str,
    base_url: &str,
) -> Response {
    // 分片先看缓存：播放器重取同一段时直接返回，不占带宽
    let cache_key = format!("{}/{}", stream_id, path);
    let is_playlist_req = path.ends_with(".m3u8");

    if !is_playlist_req {
        if let Some((data, ct)) = state.seg_get(&cache_key) {
            return (StatusCode::OK, [(header::CONTENT_TYPE, ct)], data).into_response();
        }

        // 正在预取这一段：等它下完（避免同一段下两份），最多等 12 秒
        if state.seg_inflight.read().contains(&cache_key) {
            for _ in 0..120 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if let Some((data, ct)) = state.seg_get(&cache_key) {
                    return (StatusCode::OK, [(header::CONTENT_TYPE, ct)], data).into_response();
                }
                if !state.seg_inflight.read().contains(&cache_key) {
                    break;
                }
            }
        }
    }

    let target_url = match build_target_url(&state, stream_id, path).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };

    log::debug!("Proxy {} -> {}", path, target_url);

    // 发起请求到本地代理（复用全局客户端，保持连接池）
    let started = std::time::Instant::now();
    match state.http.get(&target_url).send().await {
        Ok(response) => {
            let status = StatusCode::from_u16(response.status().as_u16())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);

            let content_type = response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/octet-stream")
                .to_string();

            let is_playlist = status.is_success()
                && (path.ends_with(".m3u8") || content_type.contains("mpegurl"));

            if is_playlist {
                // 播放列表很小（几百字节），必须整份读出来改写分片地址
                let body = match response.bytes().await {
                    Ok(b) => b,
                    Err(e) => {
                        return (StatusCode::INTERNAL_SERVER_ERROR, format!("Error: {}", e))
                            .into_response()
                    }
                };

                let mut body_bytes = body.to_vec();
                let mut seg_names: Vec<String> = Vec::new();
                let head = String::from_utf8_lossy(&body_bytes[..body_bytes.len().min(16)]);
                if head.trim_start().starts_with("#EXTM3U") {
                    if let Ok(content) = String::from_utf8(body_bytes.clone()) {
                        let (rewritten, names) =
                            rewrite_m3u8_urls(&content, stream_id, base_url);
                        body_bytes = rewritten.into_bytes();
                        seg_names = names;
                    }
                }

                log::debug!(
                    "playlist {} 用时 {:?} ({}B)",
                    path,
                    started.elapsed(),
                    body_bytes.len()
                );

                // 播放列表一交付就提前拉最新分片：
                // 播放器还要解析列表、建解码器，这中间有几百毫秒空窗，
                // 提前下载能把这段空窗利用起来；播放器稍后来取同一段直接命中缓存，
                // 不会重复占用带宽（总字节数不变，只是到得更早）。
                spawn_segment_prefetch(state.clone(), stream_id.to_string(), seg_names);

                return (status, [(header::CONTENT_TYPE, content_type)], body_bytes)
                    .into_response();
            }

            // 分片：边收边发，播放器拿到首字节就能开始解码，
            // 不必等整个 2~3MB 下载完（这正是切换频道时"卡住"的主因）
            let total_len = response.content_length();

            let mut headers = HeaderMap::new();
            if let Ok(v) = content_type.parse() {
                headers.insert(header::CONTENT_TYPE, v);
            }
            if let Some(len) = total_len {
                headers.insert(header::CONTENT_LENGTH, len.into());
            }

            log::debug!("stream {} 首包 {:?}", path, started.elapsed());

            // 边发边攒一份进缓存：卡顿后播放器重连、或第二个人看同一频道时，
            // 不必再从上游拉一遍（每段 2~4MB，重拉一次要好几秒）
            //
            // 注意：响应带了 Content-Length，hyper 在发满这么多字节后就不会再 poll
            // 这个流了，所以不能等「流结束」再写缓存，必须收满即写。
            let st = state.clone();
            let cache_ct = content_type.clone();
            let inner = response.bytes_stream();
            let acc: Vec<u8> = Vec::with_capacity(total_len.unwrap_or(0) as usize);

            let stream = futures::stream::unfold(
                (inner, acc, cache_key, cache_ct, st, total_len, false),
                |(mut inner, mut acc, key, ct, st, want, finished)| async move {
                    if finished {
                        return None;
                    }
                    match inner.next().await {
                        Some(Ok(chunk)) => {
                            acc.extend_from_slice(&chunk);
                            // 收满就落缓存（Bytes::from(Vec) 是零拷贝，acc 被 take 走）
                            if want.map(|n| acc.len() >= n as usize).unwrap_or(false) {
                                st.seg_put(
                                    key.clone(),
                                    bytes::Bytes::from(std::mem::take(&mut acc)),
                                    ct.clone(),
                                );
                            }
                            Some((
                                Ok::<bytes::Bytes, std::io::Error>(chunk),
                                (inner, acc, key, ct, st, want, false),
                            ))
                        }
                        Some(Err(e)) => {
                            // 出错就不再往下攒，避免把半截分片写进缓存
                            acc.clear();
                            Some((
                                Err::<bytes::Bytes, std::io::Error>(std::io::Error::new(
                                    std::io::ErrorKind::Other,
                                    e.to_string(),
                                )),
                                (inner, acc, key, ct, st, want, true),
                            ))
                        }
                        None => {
                            // 没有 Content-Length（分块传输）时，只能等流结束
                            if want.is_none() && !acc.is_empty() {
                                st.seg_put(key, bytes::Bytes::from(acc), ct);
                            }
                            None
                        }
                    }
                },
            );

            (status, headers, axum::body::Body::from_stream(stream)).into_response()
        }
        Err(e) => {
            (StatusCode::BAD_GATEWAY, format!("Proxy error: {}", e)).into_response()
        }
    }
}

/// 重写 M3U8 中的分片地址，统一回到本服务的 `/smt/{stream_id}/` 入口
///
/// 上游分片是相对路径（如 `005706_1797027801.ts`），播放器按相对路径解析会丢掉
/// `cu/cd/cp/cn/rp/tid/tsum/ct` 这组鉴权参数导致 404，所以必须改写成绝对地址，
/// 由本服务在转发时重新补全。
///
/// 返回 `(改写后的内容, 按出现顺序排列的分片文件名)`，后者用于边缘预取。
fn rewrite_m3u8_urls(content: &str, stream_id: &str, base_url: &str) -> (String, Vec<String>) {
    let mut result = String::new();
    let mut names_out: Vec<String> = Vec::new();

    // 分片单独签发（而不是复用播放列表的 ticket），
    // 这样临近过期时拿到的播放列表，它下面的分片仍然是完整有效期
    let ticket = playauth::ticket(stream_id);

    for line in content.lines() {
        let trimmed = line.trim();

        if trimmed.is_empty() {
            result.push('\n');
            continue;
        }

        if trimmed.starts_with('#') {
            result.push_str(trimmed);
            result.push('\n');
            continue;
        }

        // 绝对地址只取文件名；相对地址去掉可能存在的 query
        let name = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            match url::Url::parse(trimmed) {
                Ok(u) => u.path().rsplit('/').next().unwrap_or("").to_string(),
                Err(_) => trimmed.to_string(),
            }
        } else {
            trimmed.split('?').next().unwrap_or("").to_string()
        };

        if name.is_empty() {
            continue;
        }

        match &ticket {
            Some(t) => result.push_str(&format!(
                "{}/smt/{}/{}?{}\n",
                base_url, stream_id, name, t
            )),
            None => result.push_str(&format!("{}/smt/{}/{}\n", base_url, stream_id, name)),
        }

        names_out.push(name);
    }

    (result, names_out)
}
/// 登录页（内嵌 HTML）
const LOGIN_HTML: &str = r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>TRAMS 登录</title>
<style>
  :root { color-scheme: light dark; }
  * { box-sizing: border-box; }
  body { margin: 0; min-height: 100vh; display: flex; align-items: center; justify-content: center;
         background: #f5f6f8; color: #1a1a1a;
         font: 14px/1.6 -apple-system, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif; }
  .box { width: 340px; max-width: calc(100vw - 40px); background: #fff; border: 1px solid #e3e5e9;
         border-radius: 14px; padding: 28px 24px; }
  h1 { font-size: 17px; font-weight: 600; margin: 0 0 6px; }
  p.sub { margin: 0 0 20px; font-size: 12px; color: #9ca3af; }
  label { display: block; font-size: 13px; color: #6b7280; margin-bottom: 8px; }
  input { width: 100%; padding: 11px 12px; font-size: 14px; border: 1px solid #d5d8de;
          border-radius: 8px; background: #fff; color: #1a1a1a;
          font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
  input:focus { outline: none; border-color: #2563eb; }
  button { width: 100%; margin-top: 16px; padding: 11px; font-size: 14px; border-radius: 8px;
           border: 1px solid #2563eb; background: #2563eb; color: #fff; cursor: pointer; }
  button:hover { opacity: .92; }
  .err { margin-bottom: 16px; padding: 10px 12px; font-size: 13px; border-radius: 8px;
         border: 1px solid #fca5a5; background: #fef2f2; color: #b91c1c; }
  @media (prefers-color-scheme: dark) {
    body { background: #16181d; color: #e6e8eb; }
    .box, input { background: #1e2127; border-color: #2e323a; color: #e6e8eb; }
    label, p.sub { color: #9aa1ac; }
    .err { background: #2a1618; border-color: #7f2d33; color: #fca5a5; }
  }
</style>
</head>
<body>
<form class="box" method="post" action="/login">
  <h1>TRAMS 控制台</h1>
  <p class="sub">请输入启动命令中 ADMIN_TOKEN 的值</p>
  <!--ERR-->
  <label for="token">访问口令</label>
  <input id="token" name="token" type="password" autocomplete="current-password"
         spellcheck="false" autofocus required>
  <button type="submit">登录</button>
</form>
</body>
</html>"#;

/// 配置页（内嵌 HTML，无前端构建依赖）
const CONFIG_HTML: &str = r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>TRAMS 配置</title>
<style>
  :root { color-scheme: light dark; }
  * { box-sizing: border-box; }
  body { margin: 0; padding: 32px 20px; background: #f5f6f8; color: #1a1a1a;
         font: 14px/1.6 -apple-system, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif; }
  .wrap { max-width: 760px; margin: 0 auto; }
  .head { display: flex; justify-content: space-between; align-items: baseline; margin-bottom: 18px; }
  h1 { font-size: 18px; font-weight: 600; margin: 0; }
  .logout { font-size: 13px; color: #6b7280; text-decoration: none; }
  .logout:hover { color: #2563eb; }
  .card { background: #fff; border: 1px solid #e3e5e9; border-radius: 12px;
          padding: 20px; margin-bottom: 14px; }
  .row { display: flex; justify-content: space-between; align-items: center;
         padding: 5px 0; font-size: 13px; }
  .row span { color: #6b7280; }
  .row b { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-weight: 500; }
  label { display: block; font-size: 13px; color: #6b7280; margin-bottom: 8px; }
  input { width: 100%; padding: 10px 12px; font-size: 14px; border: 1px solid #d5d8de;
          border-radius: 8px; background: #fff; color: #1a1a1a;
          font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
  input:focus { outline: none; border-color: #2563eb; }
  .btns { display: flex; gap: 10px; margin-top: 14px; }
  button { flex: 1; padding: 10px 16px; font-size: 14px; border-radius: 8px;
           border: 1px solid #d5d8de; background: #fff; color: #1a1a1a; cursor: pointer; }
  button.primary { background: #2563eb; border-color: #2563eb; color: #fff; }
  button:disabled { opacity: .55; cursor: not-allowed; }
  #out { display: none; margin-top: 16px; padding: 12px; font-size: 13px;
         white-space: pre-wrap; border-radius: 8px;
         border: 1px solid #e3e5e9; background: #fafbfc; }
  #out.ok { border-color: #86efac; background: #f0fdf4; }
  #out.err { border-color: #fca5a5; background: #fef2f2; }
  .hint { margin-top: 12px; font-size: 12px; color: #9ca3af; }
  .badge { display: inline-block; margin-left: 6px; padding: 1px 8px; font-size: 12px;
           border-radius: 999px; background: #eef1f5; color: #6b7280; }
  .chwrap { max-height: 460px; overflow: auto; margin-top: 14px;
            border: 1px solid #e3e5e9; border-radius: 8px; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { padding: 7px 10px; text-align: left; border-bottom: 1px solid #eef1f5; }
  th { position: sticky; top: 0; background: #fafbfc; font-weight: 600; font-size: 12px;
       color: #6b7280; z-index: 1; }
  td.id { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; color: #6b7280; width: 74px; }
  td a { color: #2563eb; text-decoration: none; }
  tr:hover td { background: #fafbfc; }
  .empty { padding: 28px; text-align: center; color: #9ca3af; font-size: 13px; }
  @media (prefers-color-scheme: dark) {
    body { background: #16181d; color: #e6e8eb; }
    .card, input, button, #out { background: #1e2127; border-color: #2e323a; color: #e6e8eb; }
    .row span, label, .hint { color: #9aa1ac; }
    #out.ok { background: #14261a; border-color: #2f6b42; }
    #out.err { background: #2a1618; border-color: #7f2d33; }
    .badge { background: #262a31; color: #9aa1ac; }
    .chwrap, th, td { border-color: #2e323a; }
    th { background: #23272e; }
    tr:hover td { background: #23272e; }
    td.id { color: #9aa1ac; }
    td a { color: #7aa7ff; }
  }
</style>
</head>
<body>
<div class="wrap">
  <div class="head">
    <h1>TRAMS 配置</h1>
    <a class="logout" href="/logout">退出登录</a>
  </div>

  <div class="card">
    <div class="row"><span>当前 device_id</span><b id="cur">加载中</b></div>
    <div class="row"><span>已加载频道</span><b id="cnt">-</b></div>
    <div class="row"><span>播放列表</span><b><a href="/m3u" target="_blank">/m3u</a></b></div>
  </div>

  <div class="card">
    <label for="did">device_id</label>
    <input id="did" spellcheck="false" autocomplete="off" placeholder="例如 YOUR_DEVICE_ID">
    <div class="btns">
      <button id="btnCheck">检测有效性</button>
      <button id="btnSave" class="primary">保存并生效</button>
    </div>
    <div id="out"></div>
    <div class="hint">检测会真实请求一次播放列表；保存后立即重新拉取频道列表，无效会自动回滚。</div>
  </div>

  <div class="card">
    <label>频道列表<span class="badge" id="total">未加载</span></label>
    <div class="btns">
      <input id="q" placeholder="搜索频道名 / 分组 / ID">
      <button id="btnCh" class="primary" style="flex:0 0 116px">获取列表</button>
    </div>
    <div class="chwrap" id="chwrap"><div class="empty">点击「获取列表」加载全部频道</div></div>
    <div class="hint">列表通过 /api/channels 获取，请求会自动带上登录凭据。</div>
  </div>
</div>

<script>
var $ = function (id) { return document.getElementById(id); };
var out = $('out');
var CH = [];

// 登录后走 Cookie；也兼容 ?token= 直接打开
var TOKEN = new URLSearchParams(location.search).get('token') || '';
function api(path) { return TOKEN ? path + '?token=' + encodeURIComponent(TOKEN) : path; }
function esc(s) {
  return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) {
    return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
  });
}

function show(ok, text) {
  out.style.display = 'block';
  out.className = ok ? 'ok' : 'err';
  out.textContent = text;
}

function needLogin() {
  location.href = '/';
}

function refresh() {
  fetch(api('/api/config')).then(function (r) {
    if (r.status === 401) { needLogin(); return null; }
    return r.json();
  }).then(function (d) {
    if (!d) return;
    $('cur').textContent = d.device_id;
    $('cnt').textContent = d.channel_count;
    if (!$('did').value) { $('did').value = d.device_id; }
  }).catch(function (e) { show(false, '读取配置失败：' + e); });
}

function loadChannels() {
  $('btnCh').disabled = true;
  $('chwrap').innerHTML = '<div class="empty">加载中...</div>';
  fetch(api('/api/channels')).then(function (r) {
    if (r.status === 401) { needLogin(); return null; }
    return r.json();
  }).then(function (d) {
    if (!d) return;
    CH = d.channels || [];
    $('total').textContent = d.total + ' 个';
    renderChannels();
  }).catch(function (e) {
    $('chwrap').innerHTML = '<div class="empty">加载失败：' + esc(e) + '</div>';
  }).finally(function () { $('btnCh').disabled = false; });
}

function renderChannels() {
  var kw = $('q').value.trim().toLowerCase();
  var list = kw ? CH.filter(function (c) {
    return (c.name + ' ' + c.group + ' ' + c.id).toLowerCase().indexOf(kw) >= 0;
  }) : CH;

  if (!list.length) {
    $('chwrap').innerHTML = '<div class="empty">没有匹配的频道</div>';
    return;
  }

  var origin = location.origin;
  var h = '<table><thead><tr><th>ID</th><th>名称</th><th>分组</th><th>播放</th></tr></thead><tbody>';
  for (var i = 0; i < list.length; i++) {
    var c = list[i];
    h += '<tr><td class="id">' + esc(c.id) + '</td><td>' + esc(c.name) + '</td><td>' +
         esc(c.group) + '</td><td><a href="' + origin + esc(c.url) +
         '" target="_blank" rel="noopener">打开</a></td></tr>';
  }
  h += '</tbody></table>';
  $('chwrap').innerHTML = h;
}

$('btnCh').onclick = loadChannels;
$('q').oninput = function () { if (CH.length) renderChannels(); };

$('btnCheck').onclick = function () {
  var did = $('did').value.trim();
  if (!did) { show(false, '请先填写 device_id'); return; }
  $('btnCheck').disabled = true;
  show(true, '检测中，正在请求播放列表...');
  fetch(api('/api/check'), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ device_id: did })
  }).then(function (r) {
    if (r.status === 401) { needLogin(); return null; }
    return r.json();
  }).then(function (d) {
    if (!d) return;
    show(d.ok, d.message + (d.detail ? '\n\n' + d.detail : ''));
  }).catch(function (e) {
    show(false, '请求失败：' + e);
  }).finally(function () { $('btnCheck').disabled = false; });
};

$('btnSave').onclick = function () {
  var did = $('did').value.trim();
  if (!did) { show(false, '请先填写 device_id'); return; }
  $('btnSave').disabled = true;
  show(true, '保存中，正在重新拉取频道列表...');
  fetch(api('/api/config'), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ device_id: did })
  }).then(function (r) {
    if (r.status === 401) { needLogin(); return null; }
    return r.json();
  }).then(function (d) {
    if (!d) return;
    show(d.ok, d.message);
    refresh();
    if (CH.length) loadChannels();
  }).catch(function (e) {
    show(false, '请求失败：' + e);
  }).finally(function () { $('btnSave').disabled = false; });
};

refresh();
</script>
</body>
</html>"#;
