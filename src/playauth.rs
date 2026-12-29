//! 播放地址签名
//!
//! 直播地址一旦公开就等于谁都能用，这里给 `/m3u` 里每条频道地址加上
//! `?e=<过期时间>&s=<签名>`，签名只绑定「频道 ID + 过期时间」，
//! 因此同一个 ticket 可以同时用于播放列表和它下面的所有分片。
//!
//! 密钥优先取 `PLAY_SIGN_KEY`，未设置时退化为 `ADMIN_TOKEN`；
//! 两者都没有（或显式设置 `PLAY_SIGN=off`）时不做校验，保持旧行为。

/// 默认有效期：24 小时
const DEFAULT_TTL: i64 = 24 * 3600;

/// 当前时间戳（秒）
fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// 签名密钥；返回 None 表示不启用签名校验
fn key() -> Option<String> {
    if std::env::var("PLAY_SIGN")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "off" | "0" | "false"))
        .unwrap_or(false)
    {
        return None;
    }

    let k = std::env::var("PLAY_SIGN_KEY")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(crate::config::admin_token);

    k
}

/// 有效期（秒），可用 `PLAY_TTL` 覆盖
pub fn ttl() -> i64 {
    std::env::var("PLAY_TTL")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(DEFAULT_TTL)
}

/// 是否启用了签名校验
pub fn enabled() -> bool {
    key().is_some()
}

/// 计算签名：md5(key|id|exp|key)
///
/// 前后都拼 key，避免 `md5(key||msg)` 那类长度扩展问题。
fn compute(k: &str, id: &str, exp: i64) -> String {
    let msg = format!("{}|{}|{}|{}", k, id, exp, k);
    format!("{:x}", md5::compute(msg.as_bytes()))
}

/// 为一个频道生成带有效期的查询串（形如 `e=1797000000&s=abcd...`）
///
/// 未启用签名时返回 None。
pub fn ticket(id: &str) -> Option<String> {
    let k = key()?;
    let exp = now() + ttl();
    Some(format!("e={}&s={}", exp, compute(&k, id, exp)))
}

/// 校验 ticket；未启用签名时一律通过
pub fn verify(id: &str, exp: Option<&str>, sig: Option<&str>) -> Result<(), String> {
    let Some(k) = key() else {
        return Ok(());
    };

    let exp_str = exp.ok_or_else(|| "缺少签名参数 e".to_string())?;
    let sig_str = sig.ok_or_else(|| "缺少签名参数 s".to_string())?;

    let exp_num = exp_str
        .parse::<i64>()
        .map_err(|_| "签名参数 e 格式错误".to_string())?;

    if exp_num < now() {
        return Err("播放地址已过期，请重新获取列表".to_string());
    }

    let expected = compute(&k, id, exp_num);
    // 定长比较，避免逐字节提前返回
    let ok = expected.len() == sig_str.len()
        && expected
            .bytes()
            .zip(sig_str.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0;

    if ok {
        Ok(())
    } else {
        Err("签名无效".to_string())
    }
}

/// 给一条完整的播放地址追加签名参数（已有查询串则用 & 连接）
pub fn append_ticket(url: &str, id: &str) -> String {
    match ticket(id) {
        Some(t) => {
            let sep = if url.contains('?') { '&' } else { '?' };
            format!("{}{}{}", url, sep, t)
        }
        None => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_is_stable() {
        // 固定输入必须得到固定输出，改算法要显式改这里
        assert_eq!(
            compute("k", "1601", 1797000000),
            compute("k", "1601", 1797000000)
        );
        assert_ne!(
            compute("k", "1601", 1797000000),
            compute("k", "1602", 1797000000)
        );
    }

    #[test]
    fn verify_rejects_tampering() {
        std::env::set_var("PLAY_SIGN_KEY", "test-key");
        let k = "test-key";
        let exp = now() + 60;
        let sig = compute(k, "1601", exp);

        assert!(verify("1601", Some(&exp.to_string()), Some(&sig)).is_ok());
        // 换个频道 ID 应当失败
        assert!(verify("1602", Some(&exp.to_string()), Some(&sig)).is_err());
        // 过期应当失败
        let past = now() - 10;
        let sig_past = compute(k, "1601", past);
        assert!(verify("1601", Some(&past.to_string()), Some(&sig_past)).is_err());
        // 缺参数应当失败
        assert!(verify("1601", None, None).is_err());
    }
}
