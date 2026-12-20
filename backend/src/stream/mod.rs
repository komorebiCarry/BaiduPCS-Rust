//! 在线播放 / 预览（一期：普通文件）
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
use crate::config::StreamConfig;
use crate::server::AppState;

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

impl StreamService {
    /// 按配置创建；0 值按 1 处理，避免信号量为 0 导致播放永久挂起
    pub fn new(config: &StreamConfig) -> Self {
        Self {
            tickets: ticket::TicketStore::default(),
            links: Arc::new(link_cache::LinkCache::new(
                config.locate_rate_per_minute.max(1),
            )),
            upstream_permits: Arc::new(Semaphore::new(config.max_upstream_connections.max(1))),
            prefetch_depth: config.prefetch_depth.max(1),
            next_link_offset: std::sync::atomic::AtomicUsize::new(0),
            http: std::sync::Mutex::new(None),
        }
    }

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

/// 请求日志用的 URI：播放链接里的票据只保留前 6 位，其余原样
pub fn redact_uri_for_log(uri: &axum::http::Uri) -> String {
    const PLAY_PREFIX: &str = "/api/v1/stream/play/";
    match uri.path().strip_prefix(PLAY_PREFIX) {
        Some(rest) => {
            let (ticket, tail) = rest.split_once('/').unwrap_or((rest, ""));
            format!("{}{}…/{}", PLAY_PREFIX, ticket::redact(ticket), tail)
        }
        None => uri.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redact_uri_for_log() {
        let uri: axum::http::Uri = "/api/v1/stream/play/ABCDEFGHIJKLMN/a%20b.mp4"
            .parse()
            .unwrap();
        assert_eq!(
            redact_uri_for_log(&uri),
            "/api/v1/stream/play/ABCDEF…/a%20b.mp4"
        );
        let uri: axum::http::Uri = "/api/v1/files?dir=/x".parse().unwrap();
        assert_eq!(redact_uri_for_log(&uri), "/api/v1/files?dir=/x");
    }
}
