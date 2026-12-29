use once_cell::sync::Lazy;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

/// 默认设备号（来自原APK逆向分析）
pub const DEFAULT_DEVICE_ID: &str = "YOUR_DEVICE_ID";

/// 配置文件路径，可用环境变量 CONFIG_PATH 覆盖（容器内建议 /data/config.json）
pub fn config_path() -> String {
    std::env::var("CONFIG_PATH").unwrap_or_else(|_| "config.json".to_string())
}

/// 首次启动时的设备号，可用环境变量 DEVICE_ID 覆盖
fn initial_device_id() -> String {
    std::env::var("DEVICE_ID").unwrap_or_else(|_| DEFAULT_DEVICE_ID.to_string())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub device_id: String,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            device_id: initial_device_id(),
        }
    }
}

static CONFIG: Lazy<RwLock<AppConfig>> = Lazy::new(|| RwLock::new(AppConfig::default()));

/// 启动时加载配置；文件不存在或损坏则回退默认值（并落盘，便于挂载卷里直接看到）
pub fn load() -> AppConfig {
    let cfg = match std::fs::read_to_string(config_path()) {
        Ok(s) => serde_json::from_str::<AppConfig>(&s).unwrap_or_default(),
        Err(_) => {
            let d = AppConfig::default();
            let _ = write_file(&d);
            d
        }
    };
    *CONFIG.write() = cfg.clone();
    cfg
}

/// 读取当前配置快照
pub fn get() -> AppConfig {
    CONFIG.read().clone()
}

/// 当前生效的 device_id
pub fn device_id() -> String {
    CONFIG.read().device_id.clone()
}

/// 管理端访问口令，来自环境变量 ADMIN_TOKEN；为空表示不做校验（默认行为，兼容旧部署）
pub fn admin_token() -> Option<String> {
    std::env::var("ADMIN_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// 校验 device_id 格式（不含有效性判断，有效性需请求上游验证）
pub fn validate_device_id(id: &str) -> anyhow::Result<()> {
    let id = id.trim();
    if id.is_empty() {
        anyhow::bail!("device_id 不能为空");
    }
    if !id.chars().all(|c| c.is_ascii_alphanumeric()) {
        anyhow::bail!("device_id 只能包含字母和数字");
    }
    if id.len() < 6 || id.len() > 64 {
        anyhow::bail!("device_id 长度需在 6~64 之间");
    }
    Ok(())
}

/// 保存并立即生效：先写内存，再落盘
pub fn set_device_id(id: &str) -> anyhow::Result<()> {
    let id = id.trim();
    validate_device_id(id)?;

    {
        let mut cfg = CONFIG.write();
        cfg.device_id = id.to_string();
    }

    save()
}

/// 持久化到配置文件
pub fn save() -> anyhow::Result<()> {
    write_file(&get())
}

fn write_file(cfg: &AppConfig) -> anyhow::Result<()> {
    let json = serde_json::to_string_pretty(cfg)?;
    std::fs::write(config_path(), json)?;
    Ok(())
}
