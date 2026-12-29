use crate::config;
use crate::models::{Category, Channel};
use futures::future::join_all;
use parking_lot::RwLock;
use quick_xml::events::{BytesStart, Event};
use quick_xml::Reader;
use std::collections::HashMap;
use std::sync::Arc;

/// API基础URL
const BASE_URL: &str = "http://tpshen.com:16310";

/// 直播电视服务
pub struct LiveTVService {
    client: reqwest::Client,
    /// 分类缓存
    categories_cache: Arc<RwLock<Vec<Category>>>,
    /// 频道缓存（按分类ID索引）
    channels_cache: Arc<RwLock<HashMap<i32, Vec<Channel>>>>,
    /// 所有频道的扁平列表
    all_channels_cache: Arc<RwLock<Vec<Channel>>>,
}

impl LiveTVService {
    /// 创建新的服务实例
    pub fn new() -> Self {
        LiveTVService {
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .build()
                .unwrap(),
            categories_cache: Arc::new(RwLock::new(Vec::new())),
            channels_cache: Arc::new(RwLock::new(HashMap::new())),
            all_channels_cache: Arc::new(RwLock::new(Vec::new())),
        }
    }

    /// 初始化服务（预加载所有数据）
    pub async fn initialize(&self) -> anyhow::Result<()> {
        log::info!("LiveTVService: Starting initialization...");

        // 1. 获取所有分类
        let categories = self.fetch_categories().await?;
        log::info!("LiveTVService: Fetched {} categories", categories.len());

        // 保存分类到缓存
        {
            let mut cache = self.categories_cache.write();
            *cache = categories.clone();
        }

        // 2. 并发获取所有分类的频道
        let fetch_futures: Vec<_> = categories
            .iter()
            .map(|cat| {
                let cat_id = cat.id;
                async move {
                    match self.fetch_channels(cat_id).await {
                        Ok(channels) => {
                            log::info!(
                                "LiveTVService: Fetched {} channels for category {}",
                                channels.len(),
                                cat_id
                            );
                            Some((cat_id, channels))
                        }
                        Err(e) => {
                            log::error!(
                                "LiveTVService: Failed to fetch channels for category {}: {}",
                                cat_id,
                                e
                            );
                            None
                        }
                    }
                }
            })
            .collect();

        let results = join_all(fetch_futures).await;

        // 3. 保存到缓存
        let mut all_channels = Vec::new();
        {
            let mut channels_cache = self.channels_cache.write();
            for result in results.into_iter().flatten() {
                let (cat_id, channels) = result;
                all_channels.extend(channels.clone());
                channels_cache.insert(cat_id, channels);
            }
        }

        {
            let mut all_cache = self.all_channels_cache.write();
            *all_cache = all_channels;
        }

        let total_channels = self.all_channels_cache.read().len();
        log::info!(
            "LiveTVService: Initialization complete. Total channels: {}",
            total_channels
        );

        Ok(())
    }

    /// 获取所有分类
    pub fn get_categories(&self) -> Vec<Category> {
        self.categories_cache.read().clone()
    }

    /// 获取所有频道
    pub fn get_all_channels(&self) -> Vec<Channel> {
        self.all_channels_cache.read().clone()
    }

    /// 根据ID获取频道
    pub fn get_channel_by_id(&self, channel_id: i32) -> Option<Channel> {
        self.all_channels_cache
            .read()
            .iter()
            .find(|c| c.id == channel_id)
            .cloned()
    }

    /// 按 stream_id 或频道ID查找
    ///
    /// M3U 里用 tv_id（频道ID）作为标识，因为 relay 地址 `/lr/{TOKEN}/...` 无法
    /// 用路径段区分频道；同时保留旧的 stream_id 匹配以兼容已有链接。
    pub fn get_channel_by_stream_id(&self, key: &str) -> Option<Channel> {
        self.all_channels_cache
            .read()
            .iter()
            .find(|c| c.id.to_string() == key || c.extract_stream_id().as_deref() == Some(key))
            .cloned()
    }

    /// 根据分类ID获取分类名称
    pub fn get_category_name(&self, category_id: i32) -> Option<String> {
        self.categories_cache
            .read()
            .iter()
            .find(|c| c.id == category_id)
            .map(|c| c.name.clone())
    }

    /// 从API获取分类列表（使用当前生效的 device_id）
    async fn fetch_categories(&self) -> anyhow::Result<Vec<Category>> {
        self.fetch_categories_for(&config::device_id()).await
    }

    /// 用指定 device_id 拉分类列表（配置页检测时使用）
    pub async fn fetch_categories_for(&self, device_id: &str) -> anyhow::Result<Vec<Category>> {
        let url = format!("{}/index.php/live/api/type/1/{}", BASE_URL, device_id);
        log::debug!("LiveTVService: Fetching categories from: {}", url);

        let response = self.client.get(&url).send().await?;
        let text = response.text().await?;

        // 移除BOM（如果存在）
        let text = text.trim().trim_start_matches('\u{feff}');

        self.parse_categories(text)
    }

    /// 从API获取指定分类的频道（使用当前生效的 device_id）
    async fn fetch_channels(&self, category_id: i32) -> anyhow::Result<Vec<Channel>> {
        self.fetch_channels_for(&config::device_id(), category_id).await
    }

    /// 用指定 device_id 拉频道列表（配置页检测时使用）
    pub async fn fetch_channels_for(
        &self,
        device_id: &str,
        category_id: i32,
    ) -> anyhow::Result<Vec<Channel>> {
        let url = format!(
            "{}/index.php/live/api/get/{}/{}",
            BASE_URL, category_id, device_id
        );
        log::debug!("LiveTVService: Fetching channels from: {}", url);

        let response = self.client.get(&url).send().await?;
        let text = response.text().await?;

        // 移除BOM（如果存在）
        let text = text.trim().trim_start_matches('\u{feff}');

        self.parse_channels(text, category_id)
    }

    /// 重新加载频道列表（device_id 变更后调用，使新配置立即生效）
    pub async fn reload(&self) -> anyhow::Result<()> {
        self.initialize().await
    }

    /// 解析分类XML
    fn parse_categories(&self, xml: &str) -> anyhow::Result<Vec<Category>> {
        let mut reader = Reader::from_str(xml);
        reader.config_mut().trim_text(true);

        let mut categories = Vec::new();

        loop {
            match reader.read_event() {
                Ok(Event::Empty(e)) | Ok(Event::Start(e)) => {
                    let name = String::from_utf8_lossy(e.name().as_ref()).to_string();

                    if name == "info" {
                        // 从属性中提取分类信息
                        let mut id: Option<i32> = None;
                        let mut cat_name: Option<String> = None;
                        let mut icon: Option<String> = None;

                        for attr in e.attributes().flatten() {
                            let key = String::from_utf8_lossy(attr.key.as_ref()).to_string();
                            let value = String::from_utf8_lossy(&attr.value).to_string();

                            match key.as_str() {
                                "app_id" => id = value.parse().ok(),
                                "app_name" => cat_name = Some(value),
                                "icon1" => icon = Some(value),
                                _ => {}
                            }
                        }

                        if let (Some(id), Some(name)) = (id, cat_name) {
                            categories.push(Category {
                                id,
                                name,
                                category_type: "livetv".to_string(),
                                icon,
                            });
                        }
                    }
                }
                Ok(Event::Eof) => break,
                Err(e) => {
                    log::error!("LiveTVService: XML parse error: {}", e);
                    break;
                }
                _ => {}
            }
        }

        Ok(categories)
    }

    /// 解析频道XML（同时抓取 tv_relay 备用线路）
    fn parse_channels(&self, xml: &str, category_id: i32) -> anyhow::Result<Vec<Channel>> {
        let mut reader = Reader::from_str(xml);
        reader.config_mut().trim_text(true);

        let mut channels = Vec::new();
        // <info> 是容器标签，要等 </info> 才能确定 relay 是否已挂上
        let mut pending: Option<Channel> = None;

        loop {
            match reader.read_event() {
                Ok(Event::Start(e)) => {
                    let name = String::from_utf8_lossy(e.name().as_ref()).to_string();
                    match name.as_str() {
                        "info" => pending = build_channel(&e, category_id),
                        "tv_relay" => attach_relay(&mut pending, &e),
                        _ => {}
                    }
                }
                Ok(Event::Empty(e)) => {
                    let name = String::from_utf8_lossy(e.name().as_ref()).to_string();
                    match name.as_str() {
                        // 自闭合 <info ... />，直接入库
                        "info" => {
                            if let Some(ch) = build_channel(&e, category_id) {
                                channels.push(ch);
                            }
                        }
                        "tv_relay" => attach_relay(&mut pending, &e),
                        _ => {}
                    }
                }
                Ok(Event::End(e)) => {
                    let name = String::from_utf8_lossy(e.name().as_ref()).to_string();
                    if name == "info" {
                        if let Some(ch) = pending.take() {
                            channels.push(ch);
                        }
                    }
                }
                Ok(Event::Eof) => break,
                Err(e) => {
                    log::error!("LiveTVService: XML parse error: {}", e);
                    break;
                }
                _ => {}
            }
        }

        // 按num排序
        channels.sort_by(|a, b| a.num.cmp(&b.num));

        Ok(channels)
    }
}

/// 从 <info> 标签属性构建频道
fn build_channel(e: &BytesStart, category_id: i32) -> Option<Channel> {
    let mut id: Option<i32> = None;
    let mut ch_name: Option<String> = None;
    let mut logo: Option<String> = None;
    let mut url: Option<String> = None;
    let mut num: Option<i32> = None;

    for attr in e.attributes().flatten() {
        let key = String::from_utf8_lossy(attr.key.as_ref()).to_string();
        let value = String::from_utf8_lossy(&attr.value).to_string();

        match key.as_str() {
            "tv_id" => id = value.parse().ok(),
            "tv_name" => ch_name = Some(value),
            "tv_logo" => logo = Some(value),
            // 解码HTML实体（&amp; -> &）
            "tv_url" => url = Some(value.replace("&amp;", "&")),
            "tv_num" => num = value.parse().ok(),
            _ => {}
        }
    }

    match (id, ch_name, url) {
        (Some(id), Some(name), Some(url)) => Some(Channel {
            id,
            name,
            logo,
            url,
            relay_url: None,
            num: num.unwrap_or(0),
            channel_type: "livetv".to_string(),
            category_id,
        }),
        _ => None,
    }
}

/// 把 <tv_relay relay_url='...'> 挂到当前频道（取第一条）
fn attach_relay(pending: &mut Option<Channel>, e: &BytesStart) {
    let ch = match pending.as_mut() {
        Some(c) => c,
        None => return,
    };
    if ch.relay_url.is_some() {
        return;
    }
    for attr in e.attributes().flatten() {
        if attr.key.as_ref() == b"relay_url" {
            let v = String::from_utf8_lossy(&attr.value).replace("&amp;", "&");
            if !v.is_empty() {
                ch.relay_url = Some(v);
            }
            break;
        }
    }
}