//! 在线播放 / 预览（一期原型：普通文件）
//!
//! 设计见 `docs/ONLINE_PREVIEW_DESIGN.md`。浏览器 / 外部播放器先用 Bearer 申请票据，
//! 再用 `/api/v1/stream/play/:ticket/:filename` 作为媒体 URL；服务端按 Range 拆成
//! ≤ 会员上限的子请求向百度 CDN 拉取并按顺序转发。

pub mod fetcher;
pub mod handlers;
pub mod link_cache;
pub mod range;
pub mod ticket;

use std::sync::Arc;

use anyhow::Result;
use reqwest::Client;
use tokio::sync::Semaphore;

use crate::auth::Uid;
use crate::common::ProxyConfig;
use crate::server::AppState;

/// 所有播放会话共享的上游并发上限
const MAX_UPSTREAM_CONNECTIONS: usize = 8;
/// 单个播放请求的在途子请求数
const PREFETCH_DEPTH: usize = 2;
/// 同一账号每分钟最多取链次数
const LOCATE_RATE_PER_MINUTE: usize = 20;

pub struct StreamService {
    pub tickets: ticket::TicketStore,
    pub links: Arc<link_cache::LinkCache>,
    pub upstream_permits: Arc<Semaphore>,
    pub prefetch_depth: usize,
    /// 播放请求计数，用作起始链接偏移
    pub next_link_offset: std::sync::atomic::AtomicUsize,
    /// 按代理配置缓存的上游 HTTP 客户端：同一客户端才能复用连接池
    http: std::sync::Mutex<Option<(Option<ProxyConfig>, Client)>>,
}

impl Default for StreamService {
    fn default() -> Self {
        Self {
            tickets: ticket::TicketStore::default(),
            links: Arc::new(link_cache::LinkCache::new(LOCATE_RATE_PER_MINUTE)),
            upstream_permits: Arc::new(Semaphore::new(MAX_UPSTREAM_CONNECTIONS)),
            prefetch_depth: PREFETCH_DEPTH,
            next_link_offset: std::sync::atomic::AtomicUsize::new(0),
            http: std::sync::Mutex::new(None),
        }
    }
}

impl StreamService {
    /// 与下载引擎相同 UA / 代理的上游客户端；代理配置变化时重建
    pub async fn http_client(&self, state: &AppState) -> Result<Client> {
        let proxy = {
            let cfg = state.config.read().await;
            (cfg.network.proxy.proxy_type != crate::common::ProxyType::None
                && !state.fallback_mgr.is_fallen_back())
            .then(|| cfg.network.proxy.clone())
        };
        let mut cached = self.http.lock().unwrap();
        if let Some((cached_proxy, client)) = cached.as_ref() {
            if *cached_proxy == proxy {
                return Ok(client.clone());
            }
        }
        let client =
            crate::downloader::DownloadEngine::build_download_client(proxy.as_ref(), false)?;
        *cached = Some((proxy, client.clone()));
        Ok(client)
    }

    /// 账号删除时吊销其票据并清空缓存
    pub fn forget_uid(&self, uid: Uid) {
        self.tickets.revoke_uid(uid);
        self.links.invalidate_uid(uid);
    }
}

/// stream 路由的状态：`AppState` + 播放服务
#[derive(Clone)]
pub struct StreamState {
    pub app: AppState,
    pub service: Arc<StreamService>,
}
