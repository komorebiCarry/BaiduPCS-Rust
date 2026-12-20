//! 下载链接缓存：key = (uid, fs_id)，带 single-flight 与取链限速
//!
//! 浏览器打开视频时常同时发出 2–3 个 Range 请求（头部、尾部 moov、seek），
//! 没有缓存和去重就会连续取链，容易触发 locatedownload 风控。

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use dashmap::DashMap;
use tokio::sync::Mutex;
use tracing::info;

use crate::auth::Uid;
use crate::netdisk::NetdiskClient;

pub type LinkKey = (Uid, u64);

/// 链接有效期取保守值（dlink 实际有效期更长），过期后懒刷新
const LINK_TTL: Duration = Duration::from_secs(3600);
/// 取链限速窗口
const RATE_WINDOW: Duration = Duration::from_secs(60);

/// 取链被限速：handler 映射为 429
#[derive(Debug, thiserror::Error)]
#[error("取链过于频繁，请稍后再试")]
pub struct LocateRateLimited;

/// 一份链接快照；`generation` 用来让并发失败只触发一次刷新
#[derive(Debug, Clone)]
pub struct LinkSnapshot {
    pub generation: u64,
    pub urls: Arc<Vec<String>>,
}

struct LinkEntry {
    snapshot: LinkSnapshot,
    fetched_at: Instant,
    bad: HashSet<usize>,
}

pub struct LinkCache {
    entries: DashMap<LinkKey, Arc<Mutex<Option<LinkEntry>>>>,
    locate_log: DashMap<Uid, Arc<std::sync::Mutex<VecDeque<Instant>>>>,
    rate_per_minute: usize,
    next_generation: std::sync::atomic::AtomicU64,
}

impl LinkCache {
    pub fn new(rate_per_minute: usize) -> Self {
        Self {
            entries: DashMap::new(),
            locate_log: DashMap::new(),
            rate_per_minute,
            next_generation: std::sync::atomic::AtomicU64::new(1),
        }
    }

    /// 取链接；缓存失效，或 `stale_generation` 与当前缓存代数相同（调用方判定整批链接失效）时重新取链
    ///
    /// 同一 key 的并发 miss 在 key 级锁上排队，只有第一个真正发 locatedownload。
    pub async fn get(
        &self,
        key: LinkKey,
        client: &NetdiskClient,
        path: &str,
        stale_generation: Option<u64>,
    ) -> Result<LinkSnapshot> {
        let slot = self.entries.entry(key).or_default().clone();
        let mut slot = slot.lock().await;
        if let Some(entry) = slot.as_ref() {
            let stale = stale_generation == Some(entry.snapshot.generation);
            if !stale && entry.fetched_at.elapsed() < LINK_TTL {
                return Ok(entry.snapshot.clone());
            }
        }

        self.check_rate(key.0)?;
        self.prune_expired();
        let urls = client.get_locate_download_url(path).await?;
        if urls.is_empty() {
            anyhow::bail!("未找到可用的下载链接");
        }
        let generation = self
            .next_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        info!(
            "播放取链: uid={}, fs_id={}, 链接数={}, generation={}",
            key.0,
            key.1,
            urls.len(),
            generation
        );
        let snapshot = LinkSnapshot {
            generation,
            urls: Arc::new(urls),
        };
        *slot = Some(LinkEntry {
            snapshot: snapshot.clone(),
            fetched_at: Instant::now(),
            bad: HashSet::new(),
        });
        Ok(snapshot)
    }

    /// 标记某条链接失效；返回本代是否已全部失效（调用方据此刷新一次）
    pub async fn mark_bad(&self, key: LinkKey, generation: u64, idx: usize) -> bool {
        let Some(slot) = self.entries.get(&key).map(|e| e.clone()) else {
            return true;
        };
        let mut slot = slot.lock().await;
        match slot.as_mut() {
            Some(entry) if entry.snapshot.generation == generation => {
                entry.bad.insert(idx);
                entry.bad.len() >= entry.snapshot.urls.len()
            }
            // 已被别的请求刷新过：不算全部失效，调用方重新 get 即可拿到新链接
            _ => false,
        }
    }

    /// 当前代里尚未判定失效的链接下标
    pub async fn usable_indices(&self, key: LinkKey, snapshot: &LinkSnapshot) -> Vec<usize> {
        let bad = match self.entries.get(&key).map(|e| e.clone()) {
            Some(slot) => match slot.lock().await.as_ref() {
                Some(entry) if entry.snapshot.generation == snapshot.generation => {
                    entry.bad.clone()
                }
                _ => HashSet::new(),
            },
            None => HashSet::new(),
        };
        (0..snapshot.urls.len())
            .filter(|i| !bad.contains(i))
            .collect()
    }

    /// 测试用：直接放入一份链接，不走 locatedownload
    #[cfg(test)]
    pub(crate) fn seed_for_test(&self, key: LinkKey, urls: Vec<String>) {
        self.entries.insert(
            key,
            Arc::new(Mutex::new(Some(LinkEntry {
                snapshot: LinkSnapshot {
                    generation: 0,
                    urls: Arc::new(urls),
                },
                fetched_at: Instant::now(),
                bad: HashSet::new(),
            }))),
        );
    }

    /// 清除某账号的全部缓存（账号删除时调用）
    pub fn invalidate_uid(&self, uid: Uid) {
        self.entries.retain(|k, _| k.0 != uid);
        self.locate_log.remove(&uid);
    }

    /// 清掉过期 / 取链失败留下的空条目，避免长时间运行后缓存无限增长。只在真正取链时调用
    /// （受限速约束，频率很低）。正被持有的条目（try_lock 失败）一律保留
    fn prune_expired(&self) {
        self.entries.retain(|_, slot| match slot.try_lock() {
            Ok(entry) => entry
                .as_ref()
                .is_some_and(|e| e.fetched_at.elapsed() < LINK_TTL),
            Err(_) => true,
        });
    }

    fn check_rate(&self, uid: Uid) -> Result<()> {
        let log = self.locate_log.entry(uid).or_default().clone();
        let mut log = log.lock().unwrap();
        let now = Instant::now();
        while log
            .front()
            .is_some_and(|t| now.duration_since(*t) >= RATE_WINDOW)
        {
            log.pop_front();
        }
        if log.len() >= self.rate_per_minute {
            return Err(LocateRateLimited.into());
        }
        log.push_back(now);
        info!(
            "播放取链计数: uid={}, 最近一分钟第 {} 次（上限 {}）",
            uid,
            log.len(),
            self.rate_per_minute
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rate_limit_window() {
        let cache = LinkCache::new(2);
        let uid = Uid::new(1);
        cache.check_rate(uid).unwrap();
        cache.check_rate(uid).unwrap();
        let err = cache.check_rate(uid).unwrap_err();
        assert!(err.downcast_ref::<LocateRateLimited>().is_some());
        // 其他账号不受影响
        cache.check_rate(Uid::new(2)).unwrap();
    }

    #[tokio::test]
    async fn test_mark_bad_all_and_generation_guard() {
        let cache = LinkCache::new(10);
        let key = (Uid::new(1), 9);
        let snapshot = LinkSnapshot {
            generation: 5,
            urls: Arc::new(vec!["a".into(), "b".into()]),
        };
        cache.entries.insert(
            key,
            Arc::new(Mutex::new(Some(LinkEntry {
                snapshot: snapshot.clone(),
                fetched_at: Instant::now(),
                bad: HashSet::new(),
            }))),
        );
        assert!(!cache.mark_bad(key, 5, 0).await);
        assert_eq!(cache.usable_indices(key, &snapshot).await, vec![1]);
        // 旧代的失败不影响当前代
        assert!(!cache.mark_bad(key, 4, 1).await);
        assert!(cache.mark_bad(key, 5, 1).await);
        assert!(cache.usable_indices(key, &snapshot).await.is_empty());
    }

    #[tokio::test]
    async fn test_prune_keeps_fresh_and_locked_entries() {
        let cache = LinkCache::new(10);
        let entry = |fetched_at| {
            Arc::new(Mutex::new(Some(LinkEntry {
                snapshot: LinkSnapshot {
                    generation: 1,
                    urls: Arc::new(vec!["a".into()]),
                },
                fetched_at,
                bad: HashSet::new(),
            })))
        };
        let expired = Instant::now() - LINK_TTL - Duration::from_secs(1);
        cache
            .entries
            .insert((Uid::new(1), 1), entry(Instant::now()));
        cache.entries.insert((Uid::new(1), 2), entry(expired));
        cache
            .entries
            .insert((Uid::new(1), 3), Arc::new(Mutex::new(None)));
        let held = entry(expired);
        cache.entries.insert((Uid::new(1), 4), held.clone());
        let _guard = held.lock().await;

        cache.prune_expired();

        let mut kept: Vec<u64> = cache.entries.iter().map(|e| e.key().1).collect();
        kept.sort();
        assert_eq!(kept, vec![1, 4]);
    }
}
