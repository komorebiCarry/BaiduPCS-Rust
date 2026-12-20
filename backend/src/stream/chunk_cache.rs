//! 解密块缓存：key = (uid, fs_id, 块序号)，按字节数 LRU 淘汰，同一块并发请求只加载一次
//!
//! 加密文件每块约 16MB，浏览器 seek / 同时请求头尾时经常落在同一块上，
//! 不缓存的话每次都要重新下载并解密整块。

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;

use anyhow::Result;
use axum::body::Bytes;
use dashmap::DashMap;

use crate::auth::Uid;

pub type ChunkKey = (Uid, u64, u32);

type LoadingLocks = DashMap<ChunkKey, Arc<tokio::sync::Mutex<()>>>;

/// 持有某块的加载锁；离开 `get_or_load` 时（正常返回，或 future 被取消：seek 中止预取、
/// 浏览器断开）都会清理 map 条目，避免长期运行后残留
struct LoadingSlot<'a> {
    map: &'a LoadingLocks,
    key: ChunkKey,
    lock: Option<Arc<tokio::sync::Mutex<()>>>,
}

impl Drop for LoadingSlot<'_> {
    fn drop(&mut self) {
        // 先放掉自己这份；只剩 map 持有说明没人在等，判断与移除在同一分片锁内完成
        drop(self.lock.take());
        self.map
            .remove_if(&self.key, |_, l| Arc::strong_count(l) == 1);
    }
}

#[derive(Default)]
struct Lru {
    /// 队首最久未用
    entries: VecDeque<(ChunkKey, Bytes)>,
    used: usize,
}

pub struct ChunkCache {
    capacity: usize,
    lru: std::sync::Mutex<Lru>,
    /// 按块的加载锁：并发 miss 排队，第一个加载完放进缓存，后面的直接命中
    loading: LoadingLocks,
}

impl ChunkCache {
    /// `capacity` 为字节数，0 表示不缓存（并发去重仍然生效）
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            lru: Default::default(),
            loading: DashMap::new(),
        }
    }

    pub fn get(&self, key: &ChunkKey) -> Option<Bytes> {
        let mut lru = self.lru.lock().unwrap();
        let pos = lru.entries.iter().position(|(k, _)| k == key)?;
        let entry = lru.entries.remove(pos)?;
        let bytes = entry.1.clone();
        lru.entries.push_back(entry);
        Some(bytes)
    }

    pub fn insert(&self, key: ChunkKey, bytes: Bytes) {
        if bytes.len() > self.capacity {
            return;
        }
        let mut lru = self.lru.lock().unwrap();
        if let Some(pos) = lru.entries.iter().position(|(k, _)| *k == key) {
            let (_, old) = lru.entries.remove(pos).unwrap();
            lru.used -= old.len();
        }
        while lru.used + bytes.len() > self.capacity {
            let Some((_, evicted)) = lru.entries.pop_front() else {
                break;
            };
            lru.used -= evicted.len();
        }
        lru.used += bytes.len();
        lru.entries.push_back((key, bytes));
    }

    /// 命中直接返回；否则在块级锁上排队，只有第一个调用 `load`
    pub async fn get_or_load<F, Fut>(&self, key: ChunkKey, load: F) -> Result<Bytes>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Bytes>>,
    {
        if let Some(bytes) = self.get(&key) {
            return Ok(bytes);
        }
        let slot = LoadingSlot {
            map: &self.loading,
            key,
            lock: Some(self.loading.entry(key).or_default().clone()),
        };
        let _guard = slot.lock.as_ref().expect("lock").lock().await;
        if let Some(bytes) = self.get(&key) {
            return Ok(bytes);
        }
        let result = load().await;
        if let Ok(bytes) = &result {
            self.insert(key, bytes.clone());
        }
        result
    }

    /// 账号删除时清掉它的块（正在加载的块由 LoadingSlot 在结束时自行清理）
    pub fn forget_uid(&self, uid: Uid) {
        self.loading
            .retain(|(u, _, _), l| *u != uid || Arc::strong_count(l) > 1);
        let mut lru = self.lru.lock().unwrap();
        lru.entries.retain(|((u, _, _), _)| *u != uid);
        lru.used = lru.entries.iter().map(|(_, b)| b.len()).sum();
    }

    #[cfg(test)]
    fn used(&self) -> usize {
        self.lru.lock().unwrap().used
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    fn key(i: u32) -> ChunkKey {
        (Uid::new(1), 9, i)
    }

    fn bytes(n: usize) -> Bytes {
        Bytes::from(vec![0u8; n])
    }

    #[test]
    fn test_lru_evicts_least_recently_used_by_bytes() {
        let cache = ChunkCache::new(30);
        cache.insert(key(0), bytes(10));
        cache.insert(key(1), bytes(10));
        cache.insert(key(2), bytes(10));
        // 访问 0 后它变成最近使用，再插入时淘汰 1
        assert!(cache.get(&key(0)).is_some());
        cache.insert(key(3), bytes(10));
        assert!(cache.get(&key(1)).is_none());
        assert!(cache.get(&key(0)).is_some());
        assert_eq!(cache.used(), 30);

        // 超过总容量的块不缓存
        cache.insert(key(4), bytes(31));
        assert!(cache.get(&key(4)).is_none());
        assert_eq!(cache.used(), 30);
    }

    #[test]
    fn test_zero_capacity_disables_cache_and_forget_uid() {
        let cache = ChunkCache::new(0);
        cache.insert(key(0), bytes(1));
        assert!(cache.get(&key(0)).is_none());

        let cache = ChunkCache::new(100);
        cache.insert(key(0), bytes(10));
        cache.insert((Uid::new(2), 9, 0), bytes(10));
        cache.forget_uid(Uid::new(1));
        assert!(cache.get(&key(0)).is_none());
        assert!(cache.get(&(Uid::new(2), 9, 0)).is_some());
        assert_eq!(cache.used(), 10);
    }

    #[tokio::test]
    async fn test_concurrent_loads_of_same_chunk_run_once() {
        let cache = Arc::new(ChunkCache::new(100));
        let loads = Arc::new(AtomicUsize::new(0));
        let tasks: Vec<_> = (0..4)
            .map(|_| {
                let (cache, loads) = (cache.clone(), loads.clone());
                tokio::spawn(async move {
                    cache
                        .get_or_load(key(0), || async {
                            loads.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Ok(bytes(10))
                        })
                        .await
                        .unwrap()
                })
            })
            .collect();
        for t in tasks {
            assert_eq!(t.await.unwrap().len(), 10);
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        assert!(cache.loading.is_empty());
    }

    /// 加载中途被取消（seek 中止预取 / 浏览器断开）也要清理加载锁条目，排队等待的照常拿到结果
    #[tokio::test]
    async fn test_cancelled_load_does_not_leak_loading_entry() {
        let cache = Arc::new(ChunkCache::new(100));
        let started = Arc::new(tokio::sync::Notify::new());

        let (c, s) = (cache.clone(), started.clone());
        let stuck = tokio::spawn(async move {
            c.get_or_load(key(0), || async move {
                s.notify_one();
                std::future::pending::<Result<Bytes>>().await
            })
            .await
        });
        started.notified().await;
        let c = cache.clone();
        let waiter =
            tokio::spawn(async move { c.get_or_load(key(0), || async { Ok(bytes(4)) }).await });
        tokio::time::sleep(Duration::from_millis(20)).await;

        stuck.abort();
        assert!(stuck.await.unwrap_err().is_cancelled());
        assert_eq!(waiter.await.unwrap().unwrap().len(), 4);
        assert!(cache.loading.is_empty());

        // 单独取消、没人排队
        let (c, s) = (cache.clone(), started.clone());
        let stuck = tokio::spawn(async move {
            c.get_or_load(key(1), || async move {
                s.notify_one();
                std::future::pending::<Result<Bytes>>().await
            })
            .await
        });
        started.notified().await;
        stuck.abort();
        let _ = stuck.await;
        assert!(cache.loading.is_empty());
    }

    #[test]
    fn test_forget_uid_clears_idle_loading_entries() {
        let cache = ChunkCache::new(100);
        cache.loading.insert(key(0), Default::default());
        let busy: Arc<tokio::sync::Mutex<()>> = Default::default();
        cache.loading.insert(key(1), busy.clone());
        cache
            .loading
            .insert((Uid::new(2), 9, 0), Default::default());

        cache.forget_uid(Uid::new(1));
        assert!(!cache.loading.contains_key(&key(0)));
        // 正在加载的留给它自己清理
        assert!(cache.loading.contains_key(&key(1)));
        assert!(cache.loading.contains_key(&(Uid::new(2), 9, 0)));
    }

    #[tokio::test]
    async fn test_failed_load_is_not_cached() {
        let cache = ChunkCache::new(100);
        let err = cache
            .get_or_load(key(0), || async { anyhow::bail!("boom") })
            .await;
        assert!(err.is_err());
        let ok = cache
            .get_or_load(key(0), || async { Ok(bytes(3)) })
            .await
            .unwrap();
        assert_eq!(ok.len(), 3);
    }
}
