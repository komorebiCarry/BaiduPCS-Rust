//! 上游拉取：把请求区间拆成 ≤ 会员 Range 上限的子请求，有序预读后按顺序输出
//!
//! 首个子请求（512KB）边收边转发以降低首字节延迟；之后的子请求（会员 4–5MB、普通号 1MB）
//! 整块读进内存再产出。
//! 预读子请求在 `AbortOnDropHandle` 任务里跑：浏览器 seek / 关闭时 axum drop 响应体，
//! 首块的 reqwest future 和全部预读任务随之取消，上游连接自然关闭。

use std::future::Future;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::body::Bytes;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use reqwest::{Client, StatusCode};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::task::AbortOnDropHandle;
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

/// 按顺序输出 `[start, end]` 的字节流
///
/// 首个子请求边收边转发（播放器尽快拿到文件头 / moov），期间后续子请求照常预读；
/// 之后的子请求在独立任务里整块拉完后按顺序输出，同时最多 `prefetch_depth` 个在途。
pub fn fetch_range_stream(
    ctx: Arc<FetchCtx>,
    start: u64,
    end: u64,
) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    let mut ranges = split_range(start, end, FIRST_SUB_REQUEST_SIZE, ctx.sub_size);
    let (first_start, first_end) = ranges.remove(0);
    let depth = ctx.prefetch_depth.max(1);

    let mut first = Some(first_passthrough(ctx.clone(), first_start, first_end));
    let mut rest = Box::pin(
        futures::stream::iter(ranges.into_iter().enumerate())
            .map(move |(i, (s, e))| {
                // 预读块在独立任务里跑完：请求一结束就释放上游许可证，不依赖响应体是否被继续消费。
                // 不能直接把 future 放进 buffered——peek 槽占满或浏览器缓冲满了停止读取时，
                // 在途的 future 不再被 poll，会一直攥着许可证，几个暂停的播放就能耗尽许可证、卡死其它播放。
                // 句柄随流 drop 时中止任务（seek / 关闭弹窗）
                let ctx = ctx.clone();
                let task = AbortOnDropHandle::new(tokio::spawn(async move {
                    fetch_one(&ctx, i + 1, s, e).await
                }));
                async move {
                    task.await
                        .unwrap_or_else(|e| Err(anyhow::anyhow!("预读任务异常结束: {}", e)))
                }
            })
            .buffered(depth)
            .boxed()
            .peekable(),
    );
    let mut failed = false;

    futures::stream::poll_fn(move |cx| {
        if failed {
            return Poll::Ready(None);
        }
        let item = match first.as_mut() {
            // 先 poll 首块、再推动预读：上游许可证和链接缓存的 key 锁都按排队顺序分配，
            // 预读块先排队会让 512KB 首块排在 4–5MB 的预读块后面，抵消低首字节延迟
            Some(f) => match f.poll_next_unpin(cx) {
                Poll::Ready(None) => {
                    first = None;
                    rest.as_mut().poll_next(cx)
                }
                other => {
                    // 首块透传期间也推动后续子请求的预读（结果暂存在 peek 槽里）
                    let _ = rest.as_mut().poll_peek(cx);
                    other
                }
            },
            None => rest.as_mut().poll_next(cx),
        };
        // 出错后结束整个流：不能跳过缺口继续输出后面的数据
        if let Poll::Ready(Some(Err(_))) = &item {
            failed = true;
        }
        item
    })
    .map(|r| {
        r.map_err(|e| {
            warn!("播放上游拉取失败，中断响应: {:#}", e);
            std::io::Error::other(format!("{:#}", e))
        })
    })
}

/// 首个子请求的透传状态
enum FirstState {
    Open,
    Body {
        resp: reqwest::Response,
        permit: OwnedSemaphorePermit,
        pos: u64,
        idx: usize,
        began: Instant,
    },
    Done,
}

/// 首个子请求：拿到响应头后逐块转发；中途断流时剩余部分改走 [`fetch_one`] 整块重拉，
/// 播放器看不到中断
fn first_passthrough(
    ctx: Arc<FetchCtx>,
    start: u64,
    end: u64,
) -> BoxStream<'static, Result<Bytes>> {
    futures::stream::unfold(FirstState::Open, move |state| {
        let ctx = ctx.clone();
        async move {
            let (mut resp, permit, pos, idx, began) = match state {
                FirstState::Done => return None,
                FirstState::Open => {
                    let began = Instant::now();
                    match with_links(&ctx, 0, |url| open_range(&ctx, url, start, end)).await {
                        Ok(((resp, permit), idx)) => (resp, permit, start, idx, began),
                        Err(e) => return Some((Err(e), FirstState::Done)),
                    }
                }
                FirstState::Body {
                    resp,
                    permit,
                    pos,
                    idx,
                    began,
                } => (resp, permit, pos, idx, began),
            };

            let failure = match read_chunk(&mut resp).await {
                Ok(Some(chunk)) => {
                    let remaining = (end + 1 - pos) as usize;
                    let chunk = if chunk.len() > remaining {
                        chunk.slice(..remaining)
                    } else {
                        chunk
                    };
                    let next = pos + chunk.len() as u64;
                    if next > end {
                        log_sub_request(&ctx, 0, start, end, idx, began.elapsed());
                        return Some((Ok(chunk), FirstState::Done));
                    }
                    return Some((
                        Ok(chunk),
                        FirstState::Body {
                            resp,
                            permit,
                            pos: next,
                            idx,
                            began,
                        },
                    ));
                }
                Ok(None) => anyhow::anyhow!("上游提前结束"),
                Err(Failure::Transient(e) | Failure::BadLink(e) | Failure::Fatal(e)) => e,
            };

            drop(resp);
            drop(permit);
            warn!(
                "播放首块透传在 {}（{}-{}）中断，剩余部分整块重拉: {:#}",
                pos, start, end, failure
            );
            Some((fetch_one(&ctx, 0, pos, end).await, FirstState::Done))
        }
    })
    .boxed()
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

/// 拉取一个子区间（整块缓冲）
async fn fetch_one(ctx: &FetchCtx, seq: usize, start: u64, end: u64) -> Result<Bytes> {
    let ((bytes, elapsed), idx) =
        with_links(ctx, seq, |url| request_range(ctx, url, start, end)).await?;
    log_sub_request(ctx, seq, start, end, idx, elapsed);
    Ok(bytes)
}

fn log_sub_request(
    ctx: &FetchCtx,
    seq: usize,
    start: u64,
    end: u64,
    idx: usize,
    elapsed: Duration,
) {
    let len = (end - start + 1) as f64;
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
}

/// 按链接执行 `op`：网络错误同链接退避重试，链接失效换下一条，整批失效刷新一次链接。
/// 返回结果和所用链接下标
async fn with_links<T, F, Fut>(ctx: &FetchCtx, seq: usize, mut op: F) -> Result<(T, usize)>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = Result<T, Failure>>,
{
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
            match op(url.clone()).await {
                Ok(value) => return Ok((value, idx)),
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

/// 发出 Range 请求并校验响应头；返回的许可证要持有到响应体读完
async fn open_range(
    ctx: &FetchCtx,
    url: String,
    start: u64,
    end: u64,
) -> Result<(reqwest::Response, OwnedSemaphorePermit), Failure> {
    let permit = ctx
        .upstream_permits
        .clone()
        .acquire_owned()
        .await
        .map_err(|e| Failure::Fatal(e.into()))?;
    let send = ctx
        .http
        .get(&url)
        .header("Cookie", format!("BDUSS={}", ctx.netdisk.bduss()))
        .header("Range", format!("bytes={}-{}", start, end))
        .timeout(MAX_SUB_REQUEST_DURATION)
        .send();
    let resp = tokio::time::timeout(RESPONSE_HEADER_TIMEOUT, send)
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
    Ok((resp, permit))
}

/// 读下一块响应体；连续 [`IDLE_READ_TIMEOUT`] 收不到数据判定卡死
async fn read_chunk(resp: &mut reqwest::Response) -> Result<Option<Bytes>, Failure> {
    tokio::time::timeout(IDLE_READ_TIMEOUT, resp.chunk())
        .await
        .map_err(|_| Failure::Transient(anyhow::anyhow!("上游 {:?} 内无数据", IDLE_READ_TIMEOUT)))?
        .context("读取上游响应失败")
        .map_err(Failure::Transient)
}

/// 发出 Range 请求并整块读完响应体
async fn request_range(
    ctx: &FetchCtx,
    url: String,
    start: u64,
    end: u64,
) -> Result<(Bytes, Duration), Failure> {
    let began = Instant::now();
    let (mut resp, _permit) = open_range(ctx, url, start, end).await?;
    let expected_len = end - start + 1;
    let mut buf = Vec::with_capacity(expected_len as usize);
    while let Some(chunk) = read_chunk(&mut resp).await? {
        buf.extend_from_slice(&chunk);
    }
    if buf.len() as u64 != expected_len {
        return Err(Failure::Transient(anyhow::anyhow!(
            "上游返回长度不符: 实际 {} bytes，期望 {} bytes",
            buf.len(),
            expected_len
        )));
    }
    Ok((Bytes::from(buf), began.elapsed()))
}

/// 测试共用：本地模拟 CDN 与指向它的上游上下文
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    /// 按到达顺序记录的 Range 起点
    pub(crate) type RangeStarts = Arc<std::sync::Mutex<Vec<u64>>>;

    /// 本地模拟 CDN：`/good` 正常响应 Range；`/flaky` 第一次请求只发一部分就断开，之后正常
    /// 返回 (地址, flaky 命中次数, Range 起点记录)
    pub(crate) async fn spawn_fake_cdn(
        payload: Arc<Vec<u8>>,
    ) -> (String, Arc<std::sync::atomic::AtomicUsize>, RangeStarts) {
        use axum::extract::{Path, State};
        use axum::http::{header, HeaderMap};
        use axum::response::Response;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let flaky_hits = Arc::new(AtomicUsize::new(0));
        let range_starts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let app = axum::Router::new()
            .route(
                "/:name",
                axum::routing::get(
                    |State((payload, flaky_hits, range_starts)): State<(
                        Arc<Vec<u8>>,
                        Arc<AtomicUsize>,
                        RangeStarts,
                    )>,
                     Path(name): Path<String>,
                     headers: HeaderMap| async move {
                        let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
                        let crate::stream::range::RangeSpec::Partial { start, end } =
                            crate::stream::range::parse_range(range, payload.len() as u64)
                        else {
                            panic!("测试只发单区间 Range: {:?}", range);
                        };
                        range_starts.lock().unwrap().push(start);
                        let body = payload[start as usize..=end as usize].to_vec();
                        let truncate =
                            name == "flaky" && flaky_hits.fetch_add(1, Ordering::SeqCst) == 0;
                        let builder = Response::builder()
                            .status(206)
                            .header(header::CONTENT_LENGTH, body.len())
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {}-{}/{}", start, end, payload.len()),
                            );
                        if truncate {
                            // 声明完整长度，只发前 100KB 就结束：客户端读到提前 EOF
                            let part = Bytes::from(body[..100 * 1024].to_vec());
                            let stream = futures::stream::iter(vec![
                                Ok::<_, std::io::Error>(part),
                                Err(std::io::Error::other("cut")),
                            ]);
                            builder.body(axum::body::Body::from_stream(stream)).unwrap()
                        } else {
                            builder.body(axum::body::Body::from(body)).unwrap()
                        }
                    },
                ),
            )
            .with_state((payload, flaky_hits.clone(), range_starts.clone()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{}", addr), flaky_hits, range_starts)
    }

    pub(crate) fn test_ctx(base: &str, names: &[&str]) -> Arc<FetchCtx> {
        test_ctx_with_permits(base, names, 8)
    }

    pub(crate) fn test_ctx_with_permits(
        base: &str,
        names: &[&str],
        permits: usize,
    ) -> Arc<FetchCtx> {
        let uid = Uid::new(1);
        let links = Arc::new(LinkCache::new(10));
        links.seed_for_test(
            (uid, 7),
            names.iter().map(|n| format!("{}/{}", base, n)).collect(),
        );
        Arc::new(FetchCtx {
            uid,
            fs_id: 7,
            path: "/a.mp4".into(),
            netdisk: Arc::new(
                NetdiskClient::new(crate::auth::UserAuth::new(1, "u".into(), "bduss".into()))
                    .unwrap(),
            ),
            http: Client::new(),
            links,
            upstream_permits: Arc::new(Semaphore::new(permits)),
            sub_size: 1024 * 1024,
            prefetch_depth: 2,
            link_offset: 0,
        })
    }

    pub(crate) async fn collect(ctx: Arc<FetchCtx>, start: u64, end: u64) -> Vec<u8> {
        let mut out = Vec::new();
        let mut stream = Box::pin(fetch_range_stream(ctx, start, end));
        while let Some(chunk) = stream.next().await {
            out.extend_from_slice(&chunk.unwrap());
        }
        out
    }

    pub(crate) fn payload() -> Arc<Vec<u8>> {
        Arc::new(
            (0..3 * 1024 * 1024 + 123)
                .map(|i| (i % 251) as u8)
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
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

    #[tokio::test]
    async fn test_stream_full_and_partial_ranges() {
        let payload = payload();
        let (base, _, _) = spawn_fake_cdn(payload.clone()).await;
        let ctx = test_ctx(&base, &["good"]);

        let len = payload.len() as u64;
        assert_eq!(collect(ctx.clone(), 0, len - 1).await, *payload);
        // 首块之后还有多个子请求，且起点不对齐
        let (s, e) = (300_000u64, 2_900_000u64);
        assert_eq!(
            collect(ctx.clone(), s, e).await,
            payload[s as usize..=e as usize]
        );
        // 小于首块的区间：只有透传部分
        assert_eq!(collect(ctx, 10, 20).await, payload[10..=20]);
    }

    /// 首块透传中途断开：剩余部分整块重拉，输出仍与原文件逐字节一致
    #[tokio::test]
    async fn test_first_passthrough_recovers_from_mid_stream_cut() {
        let payload = payload();
        let (base, flaky_hits, _) = spawn_fake_cdn(payload.clone()).await;
        let ctx = test_ctx(&base, &["flaky", "good"]);

        let len = payload.len() as u64;
        assert_eq!(collect(ctx, 0, len - 1).await, *payload);
        // 首块确实走了一次被截断的请求，随后又从断点重拉
        assert!(flaky_hits.load(std::sync::atomic::Ordering::SeqCst) >= 2);
    }

    /// 上游许可证只有 1 个时，首块必须先拿到许可证：CDN 收到的第一个请求是首块
    #[tokio::test]
    async fn test_first_chunk_gets_permit_before_prefetch() {
        let payload = payload();
        let (base, _, range_starts) = spawn_fake_cdn(payload.clone()).await;
        let ctx = test_ctx_with_permits(&base, &["good"], 1);

        let (s, e) = (1000u64, payload.len() as u64 - 1);
        assert_eq!(collect(ctx, s, e).await, payload[s as usize..]);
        let starts = range_starts.lock().unwrap().clone();
        assert_eq!(starts.first(), Some(&s), "请求顺序: {starts:?}");
    }

    /// 一个播放读完首块后不再读取（浏览器缓冲满 / 暂停）：它的预读不能攥着许可证，
    /// 另一个播放仍要能拿到许可证并完成
    #[tokio::test]
    async fn test_stalled_consumer_does_not_starve_other_streams() {
        let payload = payload();
        let (base, _, _) = spawn_fake_cdn(payload.clone()).await;
        let ctx = test_ctx_with_permits(&base, &["good"], 1);

        let len = payload.len() as u64;
        let mut stalled = Box::pin(fetch_range_stream(ctx.clone(), 0, len - 1));
        let mut received = 0usize;
        while received < FIRST_SUB_REQUEST_SIZE as usize {
            received += stalled.next().await.unwrap().unwrap().len();
        }

        let other = tokio::time::timeout(Duration::from_secs(10), collect(ctx, 0, len - 1))
            .await
            .expect("另一个播放被暂停的播放卡死");
        assert_eq!(other, *payload);
        drop(stalled);
    }
}
