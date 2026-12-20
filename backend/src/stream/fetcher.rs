//! 上游拉取：把请求区间拆成 ≤ 会员 Range 上限的子请求，有序预读后按顺序输出
//!
//! 每个子请求整块读进内存再产出（会员 4–5MB、普通号 1MB），首个子请求缩小到 512KB 以降低首字节延迟。
//! 不 spawn 脱离的任务：浏览器 seek / 关闭时 axum drop 响应体，在途的 reqwest future
//! 随之 drop，上游连接自然关闭。

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::body::Bytes;
use futures::{Stream, StreamExt};
use reqwest::{Client, StatusCode};
use tokio::sync::Semaphore;
use tracing::{debug, info, warn};

use super::link_cache::{LinkCache, LinkKey};
use crate::auth::Uid;
use crate::config::VipType;
use crate::downloader::chunk::MAX_RANGE_REQUEST_SIZE;
use crate::netdisk::NetdiskClient;

/// 首个子请求尺寸：先让浏览器尽快拿到文件头 / moov
const FIRST_SUB_REQUEST_SIZE: u64 = 512 * 1024;
/// 同一链接上网络错误的重试次数（之后换链接）
const SAME_URL_RETRIES: u32 = 2;
/// 等响应头的超时
const RESPONSE_HEADER_TIMEOUT: Duration = Duration::from_secs(15);
/// 读响应体时连续这么久收不到数据判定卡死：慢但仍在出数据的链接（普通号单连接 30–90 KB/s）
/// 不受影响，不用总时长一刀切
const IDLE_READ_TIMEOUT: Duration = Duration::from_secs(15);
/// 单个子请求总时长上限（覆盖下载客户端默认的 120s）：1MB 按 10 KB/s 也够
const MAX_SUB_REQUEST_DURATION: Duration = Duration::from_secs(300);
/// 普通号子请求尺寸：单连接限速下整块缓冲 4MB 要一分多钟，缩小后数据更早到播放器
const NORMAL_SUB_REQUEST_SIZE: u64 = 1024 * 1024;

/// 一次播放请求的上游上下文
pub struct FetchCtx {
    pub uid: Uid,
    pub fs_id: u64,
    pub path: String,
    pub netdisk: Arc<NetdiskClient>,
    pub http: Client,
    pub links: Arc<LinkCache>,
    pub upstream_permits: Arc<Semaphore>,
    pub sub_size: u64,
    pub prefetch_depth: usize,
    /// 起始链接下标偏移，每个播放请求不同：不让所有请求的首块都打到同一个 CDN 节点
    pub link_offset: usize,
}

impl FetchCtx {
    pub fn key(&self) -> LinkKey {
        (self.uid, self.fs_id)
    }
}

/// 子请求尺寸：会员 Range 上限，且不超过百度单 Range 硬上限；普通号进一步缩小
pub fn sub_request_size(vip: VipType) -> u64 {
    let limit = (vip.max_chunk_size_mb() * 1024 * 1024).min(MAX_RANGE_REQUEST_SIZE);
    match vip {
        VipType::Normal => limit.min(NORMAL_SUB_REQUEST_SIZE),
        _ => limit,
    }
}

/// 把闭区间 `[start, end]` 拆成子区间：第一个不超过 `first`，之后不超过 `sub`
pub fn split_range(start: u64, end: u64, first: u64, sub: u64) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    let mut pos = start;
    let mut limit = first.min(sub).max(1);
    while pos <= end {
        let stop = end.min(pos.saturating_add(limit - 1));
        out.push((pos, stop));
        if stop == u64::MAX {
            break;
        }
        pos = stop + 1;
        limit = sub.max(1);
    }
    out
}

/// 按顺序输出 `[start, end]` 的字节流，同时最多 `prefetch_depth` 个子请求在途
pub fn fetch_range_stream(
    ctx: Arc<FetchCtx>,
    start: u64,
    end: u64,
) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    let ranges = split_range(start, end, FIRST_SUB_REQUEST_SIZE, ctx.sub_size);
    let depth = ctx.prefetch_depth.max(1);
    futures::stream::iter(ranges.into_iter().enumerate())
        .map(move |(seq, (s, e))| {
            let ctx = ctx.clone();
            async move { fetch_one(&ctx, seq, s, e).await }
        })
        .buffered(depth)
        .map(|r| {
            r.map_err(|e| {
                warn!("播放上游拉取失败，中断响应: {:#}", e);
                std::io::Error::other(format!("{:#}", e))
            })
        })
}

/// 子请求失败的处置
enum Failure {
    /// 网络错误 / 超时：同一链接可重试
    Transient(anyhow::Error),
    /// 链接不可用（403、Range 被忽略等）：换链接
    BadLink(anyhow::Error),
    /// 代码问题（Range 过大），重试无意义
    Fatal(anyhow::Error),
}

/// 拉取一个子区间：网络错误同链接退避重试，链接失效换下一条，整批失效刷新一次链接
async fn fetch_one(ctx: &FetchCtx, seq: usize, start: u64, end: u64) -> Result<Bytes> {
    let key = ctx.key();
    let mut stale_generation = None;
    let mut refreshed = false;

    loop {
        let snapshot = ctx
            .links
            .get(key, &ctx.netdisk, &ctx.path, stale_generation)
            .await?;
        let usable = ctx.links.usable_indices(key, &snapshot).await;
        if usable.is_empty() {
            if refreshed {
                anyhow::bail!("刷新后所有下载链接仍不可用");
            }
            refreshed = true;
            stale_generation = Some(snapshot.generation);
            continue;
        }
        // 相邻子请求轮流用不同链接，预读并发时分散到多个 CDN 节点；起点按请求错开
        let idx = usable[(ctx.link_offset + seq) % usable.len()];
        let url = &snapshot.urls[idx];

        let mut attempt = 0;
        let failure = loop {
            match request_range(ctx, url, start, end).await {
                Ok((bytes, elapsed)) => {
                    let len = bytes.len() as f64;
                    let secs = elapsed.as_secs_f64().max(1e-3);
                    info!(
                        "播放子请求 #{}: uid={}, fs_id={}, bytes={}-{} ({:.0} KB), 链接#{}, 耗时 {:.0} ms, 速度 {:.2} MB/s",
                        seq,
                        ctx.uid,
                        ctx.fs_id,
                        start,
                        end,
                        len / 1024.0,
                        idx,
                        secs * 1000.0,
                        len / secs / 1024.0 / 1024.0
                    );
                    return Ok(bytes);
                }
                Err(Failure::Transient(e)) if attempt < SAME_URL_RETRIES => {
                    attempt += 1;
                    let backoff = Duration::from_millis(500 << attempt);
                    debug!(
                        "播放子请求 #{} 链接#{} 第 {} 次重试（{:?} 后）: {:#}",
                        seq, idx, attempt, backoff, e
                    );
                    tokio::time::sleep(backoff).await;
                }
                Err(Failure::Transient(e)) | Err(Failure::BadLink(e)) => break e,
                Err(Failure::Fatal(e)) => return Err(e),
            }
        };

        warn!(
            "播放子请求 #{} 链接#{} 不可用，切换链接: {:#}",
            seq, idx, failure
        );
        if ctx.links.mark_bad(key, snapshot.generation, idx).await {
            if refreshed {
                return Err(failure.context("刷新后所有下载链接仍不可用"));
            }
            refreshed = true;
            stale_generation = Some(snapshot.generation);
        }
    }
}

async fn request_range(
    ctx: &FetchCtx,
    url: &str,
    start: u64,
    end: u64,
) -> Result<(Bytes, Duration), Failure> {
    let _permit = ctx
        .upstream_permits
        .acquire()
        .await
        .map_err(|e| Failure::Fatal(e.into()))?;
    let began = Instant::now();
    let send = ctx
        .http
        .get(url)
        .header("Cookie", format!("BDUSS={}", ctx.netdisk.bduss()))
        .header("Range", format!("bytes={}-{}", start, end))
        .timeout(MAX_SUB_REQUEST_DURATION)
        .send();
    let mut resp = tokio::time::timeout(RESPONSE_HEADER_TIMEOUT, send)
        .await
        .map_err(|_| Failure::Transient(anyhow::anyhow!("等待上游响应头超时")))?
        .map_err(|e| Failure::Transient(anyhow::Error::new(e).context("发送上游请求失败")))?;

    let status = resp.status();
    if status != StatusCode::PARTIAL_CONTENT {
        let body = resp.text().await.unwrap_or_default();
        let body = body.chars().take(200).collect::<String>();
        let err = anyhow::anyhow!("上游返回 {}（期望 206）: {}", status, body);
        // errno 31326 + hitcode 104 = Range 跨度过大，属于代码问题
        if body.contains("hitcode:104") {
            return Err(Failure::Fatal(err.context("Range 超过上游上限")));
        }
        return Err(if status.is_server_error() {
            Failure::Transient(err)
        } else {
            Failure::BadLink(err)
        });
    }

    let content_range = resp
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let expected_prefix = format!("bytes {}-{}/", start, end);
    if !content_range.starts_with(&expected_prefix) {
        return Err(Failure::BadLink(anyhow::anyhow!(
            "Content-Range 不匹配: 期望 '{}…'，实际 '{}'",
            expected_prefix,
            content_range
        )));
    }

    let expected_len = end - start + 1;
    let mut buf = Vec::with_capacity(expected_len as usize);
    loop {
        let chunk = tokio::time::timeout(IDLE_READ_TIMEOUT, resp.chunk())
            .await
            .map_err(|_| {
                Failure::Transient(anyhow::anyhow!(
                    "上游 {:?} 内无数据（已收 {} / {} bytes）",
                    IDLE_READ_TIMEOUT,
                    buf.len(),
                    expected_len
                ))
            })?
            .context("读取上游响应失败")
            .map_err(Failure::Transient)?;
        match chunk {
            Some(chunk) => buf.extend_from_slice(&chunk),
            None => break,
        }
    }
    let bytes = Bytes::from(buf);
    if bytes.len() as u64 != expected_len {
        return Err(Failure::Transient(anyhow::anyhow!(
            "上游返回长度不符: 实际 {} bytes，期望 {} bytes",
            bytes.len(),
            expected_len
        )));
    }
    Ok((bytes, began.elapsed()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_split_range_first_smaller() {
        assert_eq!(split_range(0, 9, 3, 4), vec![(0, 2), (3, 6), (7, 9)]);
        assert_eq!(split_range(5, 5, 3, 4), vec![(5, 5)]);
        // 首块上限大于 sub 时以 sub 为准
        assert_eq!(split_range(0, 7, 10, 4), vec![(0, 3), (4, 7)]);
    }

    #[test]
    fn test_split_range_covers_exactly() {
        let ranges = split_range(100, 100 + 13 * 1024 * 1024, 512 * 1024, 4 * 1024 * 1024);
        assert_eq!(ranges.first().unwrap().0, 100);
        assert_eq!(ranges.last().unwrap().1, 100 + 13 * 1024 * 1024);
        for w in ranges.windows(2) {
            assert_eq!(w[0].1 + 1, w[1].0);
        }
        assert!(ranges.iter().all(|(s, e)| e - s < 4 * 1024 * 1024));
    }

    #[test]
    fn test_sub_request_size_respects_hard_limit() {
        assert_eq!(sub_request_size(VipType::Normal), 1024 * 1024);
        assert_eq!(sub_request_size(VipType::Vip), 4 * 1024 * 1024);
        assert_eq!(sub_request_size(VipType::Svip), MAX_RANGE_REQUEST_SIZE);
    }
}
