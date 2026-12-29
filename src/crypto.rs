use crate::config;
use std::time::{SystemTime, UNIX_EPOCH};

/// 加密种子（默认值来自原APK逆向，可用环境变量 TVATA_SEED 覆盖）
const DEFAULT_SEED: &str = "tvata nginx auth module";

/// 读取种子：优先取环境变量，便于服务端更换密钥后免重编译
fn seed() -> String {
    std::env::var("TVATA_SEED").unwrap_or_else(|_| DEFAULT_SEED.to_string())
}

/// 加密服务 - 生成防盗链参数
pub struct CryptoService;

impl CryptoService {
    /// 生成安全URL（处理防盗链参数）
    ///
    /// 参数生成逻辑（对应Java的CryptoService）：
    /// 1. TID = DeviceID（运行期可配置）
    /// 2. CT = 当前天数时间戳 (unix_time / 3600 / 24)
    /// 3. TSUM = MD5(SEED + "/" + stream_id + "/playlist.m3u8" + tid + ct)
    pub fn generate_secure_url(url: &str) -> String {
        // 从URL中提取stream_id（例如 jade_twn）
        let stream_id = match Self::extract_stream_id(url) {
            Some(id) => id,
            None => return url.to_string(),
        };

        // 生成参数
        let tid = config::device_id();
        let ct = Self::get_ct();
        let tsum = Self::generate_tsum(&stream_id, &tid, ct);

        // 构建最终URL
        Self::build_url_with_params(url, ct, &tsum, &tid)
    }

    /// 根据stream_id生成完整的播放URL
    pub fn generate_play_url(host: &str, port: u16, stream_id: &str) -> String {
        let tid = config::device_id();
        let ct = Self::get_ct();
        let tsum = Self::generate_tsum(stream_id, &tid, ct);

        format!(
            "http://{}:{}/{}/playlist.m3u8?ct={}&tsum={}&tid={}",
            host, port, stream_id, ct, tsum, tid
        )
    }

    /// 仅生成参数部分（用于内部代理）
    pub fn generate_params(stream_id: &str) -> (i64, String, String) {
        let tid = config::device_id();
        let ct = Self::get_ct();
        let tsum = Self::generate_tsum(stream_id, &tid, ct);
        (ct, tsum, tid)
    }

    /// 按完整 URI 路径签名（与线上服务端实际校验方式一致）
    ///
    /// `tsum = md5(seed + uri + tid + ct)`
    /// - `uri` 形如 `/lr/{TOKEN}/playlist.m3u8`，即 relay 线路的完整路径
    /// - `tid` 为设备号，`ct` 为天数时间戳（unix / 3600 / 24）
    ///
    /// 注意：TS 分片复用播放列表的同一个 tsum，不要按分片路径重新计算。
    pub fn sign_uri(uri: &str) -> (i64, String, String) {
        Self::sign_uri_with(uri, &config::device_id())
    }

    /// 用指定 device_id 签名（配置页检测新设备号时使用，不影响当前生效值）
    pub fn sign_uri_with(uri: &str, device_id: &str) -> (i64, String, String) {
        let ct = Self::get_ct();
        let check_data = format!("{}{}{}{}", seed(), uri, device_id, ct);
        let tsum = format!("{:x}", md5::compute(check_data.as_bytes()));
        (ct, tsum, device_id.to_string())
    }

    /// 获取CT值（天数时间戳）
    fn get_ct() -> i64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        now / 3600 / 24
    }

    /// 生成TSUM（MD5校验和）
    fn generate_tsum(stream_id: &str, tid: &str, ct: i64) -> String {
        // PHP: md5($seed . "/{$id}/playlist.m3u8" . $tid . $time)
        let check_data = format!("{}/{}/playlist.m3u8{}{}", seed(), stream_id, tid, ct);
        let digest = md5::compute(check_data.as_bytes());
        format!("{:x}", digest)
    }

    /// 从URL中提取stream_id
    fn extract_stream_id(url: &str) -> Option<String> {
        // 匹配 :port/xxx_xxx/ 格式
        let regex = regex::Regex::new(r":\d+/([\w_]+)/").ok()?;
        if let Some(caps) = regex.captures(url) {
            return caps.get(1).map(|m| m.as_str().to_string());
        }
        None
    }

    /// 构建带参数的URL
    fn build_url_with_params(url: &str, ct: i64, tsum: &str, tid: &str) -> String {
        // 先处理URL中的占位符
        let mut result = url.replace("{TID}", tid).replace("{TSUM}", tsum);

        // 检查是否已有参数
        let separator = if result.contains('?') { "&" } else { "?" };

        // 如果URL中没有ct参数，添加它
        if !result.contains("ct=") {
            result = format!(
                "{}{}ct={}&tsum={}&tid={}",
                result, separator, ct, tsum, tid
            );
        }

        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generate_params() {
        let (ct, tsum, tid) = CryptoService::generate_params("jade_twn");
        println!("ct: {}, tsum: {}, tid: {}", ct, tsum, tid);
        assert!(!tsum.is_empty());
        assert_eq!(tid, config::DEFAULT_DEVICE_ID);
    }

    #[test]
    fn test_sign_uri_matches_known_value() {
        // 抓包实测值：/lr/{TOKEN}/playlist.m3u8 + YOUR_DEVICE_ID + 20799
        let uri = "/lr/dLQ2dLT7jBnGQUI4zUOh3T_upC2yxU2gpN_4VPnaAm/playlist.m3u8";
        let check = format!("{}{}{}{}", DEFAULT_SEED, uri, "YOUR_DEVICE_ID", 20799);
        let tsum = format!("{:x}", md5::compute(check.as_bytes()));
        assert_eq!(tsum, "8222c31161dd73ed0e261d8463cd252a");
    }
}
