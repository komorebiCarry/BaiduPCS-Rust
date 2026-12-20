//! 在线播放 / 预览（一期：普通文件）
//!
//! 设计见 `docs/ONLINE_PREVIEW_DESIGN.md`。浏览器 / 外部播放器先用 Bearer 申请票据，
//! 再用 `/api/v1/stream/play/:ticket/:filename` 作为媒体 URL；服务端按 Range 拆成
//! ≤ 会员上限的子请求向百度 CDN 拉取并按顺序转发。

pub mod chunk_cache;
pub mod encrypted;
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
use crate::encryption::EncryptionConfigStore;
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
    /// 解密块缓存
    pub chunk_cache: Arc<chunk_cache::ChunkCache>,
    /// 同时进行的加密播放请求上限
    pub encrypted_sessions: Arc<Semaphore>,
    /// 加密音视频是否边下边解（`stream.progressive_decrypt`）
    ///
    /// 每个播放请求开始时读一次，保存配置时同步更新，对下一次播放立即生效、无需重启
    /// （其余字段绑定了信号量 / 缓存容量，仍需重启）
    progressive_decrypt: std::sync::atomic::AtomicBool,
    /// 加密文件的块布局与密钥，按 (uid, fs_id) single-flight 初始化
    encrypted_metas: dashmap::DashMap<
        link_cache::LinkKey,
        Arc<tokio::sync::OnceCell<Arc<encrypted::EncryptedMeta>>>,
    >,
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
            chunk_cache: Arc::new(chunk_cache::ChunkCache::new(
                config.decrypted_cache_mb.saturating_mul(1024 * 1024),
            )),
            encrypted_sessions: Arc::new(Semaphore::new(config.max_sessions.max(1))),
            progressive_decrypt: std::sync::atomic::AtomicBool::new(config.progressive_decrypt),
            encrypted_metas: dashmap::DashMap::new(),
        }
    }

    /// 当前是否开启加密音视频边下边解
    pub fn progressive_decrypt(&self) -> bool {
        self.progressive_decrypt
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// 保存配置时热更新边下边解开关
    pub fn set_progressive_decrypt(&self, enabled: bool) {
        self.progressive_decrypt
            .store(enabled, std::sync::atomic::Ordering::Relaxed);
    }

    /// 取加密文件的块布局（首次探测 47 字节文件头，之后命中缓存；并发请求只探测一次）
    pub async fn encrypted_meta(
        &self,
        fetch: &Arc<fetcher::FetchCtx>,
        cipher_size: u64,
        key_version: Option<u32>,
        key_store: Option<Arc<EncryptionConfigStore>>,
    ) -> Result<Arc<encrypted::EncryptedMeta>> {
        let cell = self.encrypted_metas.entry(fetch.key()).or_default().clone();
        cell.get_or_try_init(|| async {
            let candidates = encrypted::key_candidates(key_store.as_deref(), key_version);
            // snapshot 记录的版本确实在候选里排第一时，边下边解可以先试探它
            let hinted =
                key_version.is_some() && candidates.first().map(|c| c.key_version) == key_version;
            encrypted::open_meta(fetch.clone(), cipher_size, candidates)
                .await
                .map(|meta| Arc::new(meta.with_hinted_first(hinted)))
        })
        .await
        .cloned()
    }

    /// 丢弃缓存的块布局与候选密钥（找不到密钥时调用：用户导入密钥后重试即可生效）
    pub fn forget_encrypted_meta(&self, key: link_cache::LinkKey) {
        self.encrypted_metas.remove(&key);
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
        self.encrypted_metas.retain(|(u, _), _| *u != uid);
        self.chunk_cache.forget_uid(uid);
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

    /// 同一文件的并发播放只探测一次文件头；丢弃后重新探测
    #[tokio::test]
    async fn test_encrypted_meta_single_flight_and_forget() {
        use crate::autobackup::config::EncryptionAlgorithm;
        use crate::stream::encrypted::tests::{encrypt, plain, KEY};
        use crate::stream::fetcher::test_support::{spawn_fake_cdn, test_ctx};

        let cipher = encrypt(&plain(2500), 1000, &KEY, EncryptionAlgorithm::Aes256Gcm, 0);
        let (base, _, range_starts) = spawn_fake_cdn(Arc::new(cipher.clone())).await;
        let fetch = test_ctx(&base, &["good"]);
        let service = Arc::new(StreamService::new(&StreamConfig::default()));

        let calls: Vec<_> = (0..3)
            .map(|_| {
                let (service, fetch) = (service.clone(), fetch.clone());
                let size = cipher.len() as u64;
                tokio::spawn(async move {
                    service
                        .encrypted_meta(&fetch, size, None, None)
                        .await
                        .unwrap()
                })
            })
            .collect();
        for call in calls {
            assert_eq!(call.await.unwrap().layout.total_chunks, 3);
        }
        assert_eq!(range_starts.lock().unwrap().len(), 1);

        service.forget_encrypted_meta(fetch.key());
        service
            .encrypted_meta(&fetch, cipher.len() as u64, None, None)
            .await
            .unwrap();
        assert_eq!(range_starts.lock().unwrap().len(), 2);
    }
}
