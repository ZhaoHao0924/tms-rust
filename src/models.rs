use serde::{Deserialize, Serialize};

/// 频道分类
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Category {
    pub id: i32,
    pub name: String,
    #[serde(rename = "type")]
    pub category_type: String,
    pub icon: Option<String>,
}

/// 频道
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Channel {
    pub id: i32,
    pub name: String,
    pub logo: Option<String>,
    pub url: String,
    /// 备用/正式线路（tv_relay），带 cu/cd/cp/cn/rp 等鉴权参数，优先使用
    pub relay_url: Option<String>,
    pub num: i32,
    #[serde(rename = "type")]
    pub channel_type: String,
    pub category_id: i32,
}

impl Channel {
    /// 从URL中提取频道ID（例如从 jade_twn 提取出来）
    pub fn extract_stream_id(&self) -> Option<String> {
        // URL格式: http://host:port/xxx_xxx/playlist.m3u8 或包含 {TID} 的占位符URL
        let url_str = &self.url;

        // 尝试匹配 /xxx_xxx/ 格式
        let regex = regex::Regex::new(r":\d+/([\w_]+)/").ok()?;
        if let Some(caps) = regex.captures(url_str) {
            return caps.get(1).map(|m| m.as_str().to_string());
        }

        // 尝试匹配 /xxx_xxx? 格式（无 playlist.m3u8）
        let regex2 = regex::Regex::new(r":\d+/([\w_]+)\?").ok()?;
        if let Some(caps) = regex2.captures(url_str) {
            return caps.get(1).map(|m| m.as_str().to_string());
        }

        None
    }
}

/// 播放URL响应
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayUrlResponse {
    pub channel_id: i32,
    pub channel_name: String,
    pub direct_url: String,
    pub accelerated_url: String,
    pub proxy_url: String,
}

/// API响应包装
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiResponse<T> {
    pub success: bool,
    pub data: Option<T>,
    pub message: Option<String>,
}

impl<T> ApiResponse<T> {
    pub fn success(data: T) -> Self {
        ApiResponse {
            success: true,
            data: Some(data),
            message: None,
        }
    }

    pub fn error(message: &str) -> Self {
        ApiResponse {
            success: false,
            data: None,
            message: Some(message.to_string()),
        }
    }
}