use crate::auth::UserAuth;
use crate::autobackup::events::{BackupTransferNotification, TransferTaskType};
use crate::common::{ProxyConfig, RefreshCoordinator, RefreshCoordinatorConfig};
use crate::config::{DownloadConfig, VipType};
use crate::downloader::{ChunkManager, DownloadTask, SpeedCalculator};
use crate::netdisk::NetdiskClient;
use crate::server::events::{DownloadEvent, ProgressThrottler, TaskEvent};
use crate::server::websocket::WebSocketManager;
use anyhow::{Context, Result};
use dashmap::DashMap;
use futures::future::join_all;
use reqwest::Client;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use std::time::Duration;
use tokio::fs::OpenOptions;
use tokio::sync::{broadcast, mpsc, Mutex, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// 重试指数退避初始延迟（毫秒）
const INITIAL_BACKOFF_MS: u64 = 100;

/// 重试指数退避最大延迟（毫秒）
const MAX_BACKOFF_MS: u64 = 5000;

/// 最少保留链接数
const MIN_AVAILABLE_LINKS: usize = 2;

/// 「部分数据」续传一轮算作有效进展的最小净增字节数（issue #156）
///
/// 分片上限是百度的 5MB Range 硬限，正常断流续传一轮少说也有几百 KB；
/// 低于这个阈值说明链接已经烂到只能挤出零头，不该再算作"有进展"。
const PARTIAL_RESUME_PROGRESS_THRESHOLD: u64 = 256 * 1024;

/// 同一条链接上允许连续多少轮「有数据但没进展」的续传，超过就强制换链接
///
/// 取 10 是因为每轮之间固定 sleep 500ms，10 轮 = 5 秒，既给了限速账号喘息的余地，
/// 又不至于像修复前那样无限期黏在坏链接上（issue #156：retries 永远到不了上限）。
const MAX_UNPRODUCTIVE_PARTIAL_RESUMES: u32 = 10;

/// 短期速度窗口大小（用于 score 判定）
/// 推荐值：5-10，避免早期高速持续影响后期判定
const SPEED_WINDOW_SIZE: usize = 7;

/// 窗口最小样本数（开始评分的阈值）
/// 只有窗口积累了这么多样本，才开始使用窗口 median 进行 score 判定
/// 避免前期数据不足导致误判
const MIN_WINDOW_SAMPLES: usize = 5;

/// 加权链接选择用的黄金比例常数（≈ 2^64 / φ）
///
/// 用于把 `chunk_index` 映射成权重空间里的低差异（low-discrepancy）位置，
/// 见 [`UrlHealthManager::get_url_hybrid`]。
const GOLDEN_RATIO_U64: u64 = 0x9E37_79B9_7F4A_7C15;

/// 下载临时文件后缀
/// 下载过程中使用此后缀，完成后 rename 去掉后缀
/// 避免未完成的文件被文件监听器误触发上传
pub const DOWNLOADING_EXTENSION: &str = ".downloading";

/// 普通文件的大小；不存在或不是普通文件时为 None
fn regular_file_len(path: &Path) -> Option<u64> {
    std::fs::metadata(path)
        .ok()
        .filter(|m| m.is_file())
        .map(|m| m.len())
}

/// 任务专属下载临时文件：`<目标>.<任务标识>.downloading`
///
/// 与目标同目录（同一文件系统，保证完成时 rename 原子替换），并带任务标识，
/// 删除任务时只清理能确认归属于本任务的临时文件。
///
/// 文件名超过 255 字节（常见文件系统的单个文件名上限）时截短原文件名部分，
/// 结果仍由 (目标路径, 任务 ID) 唯一确定。
pub fn build_download_temp_path(final_path: &Path, task_id: &str) -> PathBuf {
    const MAX_FILE_NAME_BYTES: usize = 255;

    let tag: String = task_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(8)
        .collect();
    let tag = if tag.is_empty() {
        "task".to_string()
    } else {
        tag
    };
    let suffix = format!(".{}{}", tag, DOWNLOADING_EXTENSION);
    let name = final_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();

    let budget = MAX_FILE_NAME_BYTES.saturating_sub(suffix.len());
    let mut end = name.len().min(budget);
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    final_path.with_file_name(format!("{}{}", &name[..end], suffix))
}

/// 旧版本的下载临时文件：`<目标>.downloading`
///
/// 旧版本会把已存在的正式文件直接改名成这个路径再覆盖写入，因此它可能是
/// 用户原文件的副本，归属无法确认，除断点续传接管外一律不删除。
pub fn build_legacy_download_temp_path(final_path: &Path) -> PathBuf {
    let mut temp = final_path.as_os_str().to_os_string();
    temp.push(DOWNLOADING_EXTENSION);
    PathBuf::from(temp)
}

/// 🔥 HTTP/2 降级冷却时长（秒）
///
/// 一旦累计满足降级条件（连续 3 次零字节失败，不要求是 HTTP/2 frame error），
/// 全局强制使用 HTTP/1.1 多长时间。
/// 期间所有新下载客户端都走 HTTP/1.1，避免频繁降级抖动。
/// 冷却到期后由后台任务自动恢复 HTTP/2。
const HTTP11_DOWNGRADE_COOLDOWN_SECS: u64 = 600; // 10 分钟

/// 🔥 连续零字节失败触发 HTTP/1.1 降级的阈值
///
/// 与原始设计保持一致：必须"连续 3 次零字节失败"才触发降级，
/// 单次失败不触发，避免偶发抖动误降级。
///
/// 零字节失败包含：HTTP/2 frame error、连接/握手失败、服务端未发数据即断流等；
/// 只要 `download_chunk_with_retry` 本轮尝试未收到任何字节即累计 +1。
/// 本轮收到任意字节即重置为 0。
const HTTP2_ZERO_FAILURE_THRESHOLD: u32 = 3;

/// 🔥 HTTP/2 降级信号
///
/// 由 `download_chunk_with_retry` 通过 `http11_trigger` 闭包向 [`DownloadEngine`] 上报：
/// - `ZeroFailureFrameError` → 累加"连续零字节失败"计数，达到阈值时触发降级
/// - `DataReceived`           → 重置连续计数（包括分片下载成功 / 收到部分字节）
///
/// 判定规则（与设计方案一致）：
/// 本次尝试**零字节结束**即累加，不限定于 HTTP/2 frame error。
/// 这样能涵盖 H/2 frame error、连接失败、SSL 握手失败、服务端未发数据即断流等所有零字节类失败。
///
/// 变体名保留 `ZeroFailureFrameError` 以保持向后兼容；语义上现在等价于"零字节失败"。
#[derive(Debug, Clone, Copy)]
pub enum H2DowngradeSignal {
    /// 本次尝试零字节结束（任意失败原因，包含但不限于 HTTP/2 frame error）
    ZeroFailureFrameError,
    /// 本次尝试收到任意字节数据（链接正常）
    DataReceived,
}

/// 🔥 HTTP/2 降级触发器类型
///
/// 由 [`DownloadManager`] 创建闭包 → 桥接到 [`DownloadEngine::report_h2_zero_failure`] /
/// [`DownloadEngine::reset_h2_zero_failure_counter`]，传入 [`download_chunk_with_retry`] 使用。
pub type H2DowngradeTrigger = Arc<dyn Fn(H2DowngradeSignal) + Send + Sync>;

/// 🔥 分片下载失败的精细化分类
///
/// 由 download_chunk_with_retry 返回，scheduler 据此决定重试策略
#[derive(Debug)]
pub enum ChunkDownloadFailure {
    /// 可立即重试（瞬时错误：零数据超时、网络抖动）
    ///
    /// scheduler 应走冷却 100ms→200ms→...→5s 路径，不标 deferred
    Transient(anyhow::Error),
    /// 建议加长退避（服务端限速/429/503）
    ///
    /// scheduler 应走冷却 1s→2s→...→10s 路径
    ServerThrottled(anyhow::Error),
    /// 推荐提前放弃本轮调度（所有链接全挂或全部 4xx）
    ///
    /// scheduler 直接 mark_deferred，等其他活跃分片完成后解冻
    Fatal(anyhow::Error),
    /// 🔥 R25: 任务被外部取消/暂停（用户操作或文件夹级停止）
    ///
    /// 调用方（scheduler）应**短路返回**：
    /// - **不**计入零字节降级累计（不触发 `H2DowngradeSignal::ZeroFailureFrameError`）
    /// - **不**计入连续 chunk 失败计数（不触发 auto_requeue）
    /// - **不**走 Cooldown / Deferred 重试路径
    /// - **不**视为 HTTP/2 协议层故障（避免误把全局 client 打到 HTTP/1.1）
    ///
    /// 触发场景：
    /// - 任务级暂停 (`pause_task` / `cancel_task`) → cancellation_token 翻 cancelled
    /// - 文件夹级暂停 (`cancel_tasks_by_group`) → 通过同一 token 传播
    /// - 解密期间暂停 → 上层 epoch 协议接管，本变体仅作分类
    ///
    /// 区别于 `Fatal`：Fatal 是"链接全挂、所有 URL 都试过"等真实故障，本变体
    /// 是"用户主动停止"的非故障性中断，语义完全不同。
    Cancelled,
}

impl ChunkDownloadFailure {
    /// 获取内部 anyhow::Error 的引用
    ///
    /// **R25 改为 Option**：`Cancelled` 变体没有内部 error，返回 `None`。
    /// 历史调用方需要显式处理 `None` 分支或 `.map(...)` 链式操作。
    pub fn as_error(&self) -> Option<&anyhow::Error> {
        match self {
            Self::Transient(e) | Self::ServerThrottled(e) | Self::Fatal(e) => Some(e),
            Self::Cancelled => None,
        }
    }

    /// 消费并返回 anyhow::Error
    ///
    /// **R25**：`Cancelled` 没有 inner error，合成一个语义明确的 anyhow 错误返回，
    /// 让 independent 模式等不关心分类的调用方仍可用 `.map_err(|e| e.into_error())`
    /// 平铺到 `anyhow::Error`。
    pub fn into_error(self) -> anyhow::Error {
        match self {
            Self::Transient(e) | Self::ServerThrottled(e) | Self::Fatal(e) => e,
            Self::Cancelled => anyhow::anyhow!("分片下载被取消"),
        }
    }
}

impl std::fmt::Display for ChunkDownloadFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transient(e) => write!(f, "Transient: {}", e),
            Self::ServerThrottled(e) => write!(f, "ServerThrottled: {}", e),
            Self::Fatal(e) => write!(f, "Fatal: {}", e),
            Self::Cancelled => write!(f, "Cancelled"),
        }
    }
}

impl std::error::Error for ChunkDownloadFailure {}

/// 从 anyhow::Error 默认转换为 Fatal（用于 `?` 操作符的兜底路径）
///
/// 细粒度分类请手动用 `ChunkDownloadFailure::Transient/ServerThrottled/Fatal`
impl From<anyhow::Error> for ChunkDownloadFailure {
    fn from(e: anyhow::Error) -> Self {
        Self::Fatal(e)
    }
}

/// 🔥 识别 HTTP/2 frame error，仅用于诊断日志分类（**不**作为降级门槛条件）
///
/// 用途：在 `download_chunk_with_retry` 的失败分支里，对零字节失败的 `anyhow::Error`
/// 做一次模式匹配，命中时打印更醒目的 `warn!` 日志，方便事后定位是 HTTP/2 协议层
/// 故障还是其他类型的零字节失败（连接失败 / SSL 握手失败 / 服务端未发数据即断流等）。
///
/// **不影响计数与降级触发**：当前 HTTP/1.1 全局降级的真正门槛是
/// 「连续 N 次零字节失败累计达到 [`HTTP2_ZERO_FAILURE_THRESHOLD`]」，
/// 任意失败原因导致的零字节结束都会通过 `H2DowngradeSignal::ZeroFailureFrameError`
/// 上报到 [`DownloadEngine::report_h2_zero_failure`] 累加，与本函数返回值无关。
/// 旧设计中它曾是降级门槛条件，现已改为纯诊断辅助。
///
/// 常见命中模式：
/// - `http2 error: protocol error: invalid frame`
/// - `h2 protocol error`
/// - `GOAWAY`
/// - `frame size exceeded`
fn is_http2_frame_error(err: &anyhow::Error) -> bool {
    let msg = format!("{:#}", err).to_lowercase();
    msg.contains("http2") && (msg.contains("frame") || msg.contains("protocol error"))
        || msg.contains("h2 protocol")
        || msg.contains("goaway")
}

/// 🔥 判断错误是否为服务端限流类（429/503/Retry-After）
fn is_server_throttled_error(err: &anyhow::Error) -> bool {
    let msg = format!("{:#}", err).to_lowercase();
    msg.contains("429")
        || msg.contains("503")
        || msg.contains("too many requests")
        || msg.contains("service unavailable")
        || msg.contains("retry-after")
}

/// 🔥 判断是否为「该链接对本文件永久拒绝」的 HTTP 错误
///
/// 403/404/410 不是网络抖动，重试同一个链接不可能变好。此前分类只看「链接是否用尽」
/// （`tried_urls.len() >= available_count`），没用尽就一律判 `Transient`，于是 403 会以
/// 100ms 退避被反复轰炸，直到连续 6 次 chunk 失败才触发 auto_requeue。
///
/// 实测中一个 CDN 节点对某文件持续 403，任务因此卡了 8 分钟才靠换链接自愈。
fn is_permanent_http_error(err: &anyhow::Error) -> bool {
    let msg = format!("{:#}", err);
    msg.contains("HTTP错误: 403") || msg.contains("HTTP错误: 404") || msg.contains("HTTP错误: 410")
}

/// 🔥 计算指数退避延迟
///
/// # 延迟序列
/// - retry_count=0: 100ms
/// - retry_count=1: 200ms
/// - retry_count=2: 400ms
/// - retry_count=3: 800ms
/// - ...
/// - 最大: 5000ms
fn calculate_backoff_delay(retry_count: u32) -> u64 {
    let delay = INITIAL_BACKOFF_MS * 2u64.pow(retry_count);
    delay.min(MAX_BACKOFF_MS)
}

/// URL 健康状态管理器
///
/// 用于追踪下载链接的可用性，支持动态权重调整
/// - 权重 > 0：链接可用
/// - 权重 = 0：链接被淘汰（因慢速或失败）
///
/// 使用 score 评分机制 (0-100):
/// - score <= 10: 降权
/// - score >= 30: 恢复
/// - 慢速扣分2，正常加分3
///
/// 速度追踪双轨制：
/// - 短期窗口 median（N=7）：用于 score 判定，避免早期高速影响
/// - EWMA（α=0.85）：用于 timeout 计算和长期统计
///
/// 🔥 并发优化：使用 DashMap + AtomicU64，消除 Mutex 瓶颈
/// 🔥 CDN刷新支持：通过 additional_urls 支持动态添加新链接
#[derive(Debug, Clone)]
pub struct UrlHealthManager {
    /// 所有链接列表（包括已淘汰的）- 不可变，无需同步
    all_urls: Vec<String>,

    /// 🔥 新增：动态添加的链接（刷新时获取的新链接）
    /// 使用 DashMap 支持并发安全的动态添加
    /// value: 是否已初始化
    additional_urls: Arc<DashMap<String, bool>>,

    // 🔥 HashMap → DashMap（无锁并发）
    /// 链接权重（URL -> 权重，>0可用，=0不可用）
    weights: Arc<DashMap<String, u32>>,
    /// URL速度映射（URL -> 探测速度KB/s）
    url_speeds: Arc<DashMap<String, f64>>,
    /// URL评分 (0-100), 低于10降权, 高于30恢复
    url_scores: Arc<DashMap<String, i32>>,
    /// 链接下次探测时间 (URL -> Instant)
    next_probe_time: Arc<DashMap<String, std::time::Instant>>,
    /// 链接cooldown时长 (URL -> 秒数), 指数退避
    cooldown_secs: Arc<DashMap<String, u64>>,
    /// 单链接历史平均速度（URL -> 移动平均速度KB/s）
    /// 用于 timeout 计算，使用 EWMA（α=0.85）
    url_avg_speeds: Arc<DashMap<String, f64>>,
    /// 单链接采样计数（URL -> 采样次数）
    url_sample_counts: Arc<DashMap<String, u64>>,
    /// 🔥 新增：短期速度窗口（URL -> 最近 N 个分片速度的队列）
    /// 用于 score 判定，避免早期高速持续影响后期判定
    /// 注意：VecDeque 需要互斥访问，但每个 URL 的窗口独立
    url_recent_speeds: Arc<DashMap<String, StdMutex<VecDeque<f64>>>>,
    /// 🔥 CDN 节点身份 -> 该节点当前生效的 URL
    ///
    /// 百度每次 Locate 返回的链接主机、路径、节点编号都不变，只有 `sign` / `time` /
    /// `r` / `dp-logid` 这些签名参数会变。按完整 URL 字符串去重会把每次刷新拿到的
    /// 链接全部当成"新节点"，链接池无限膨胀，同一个物理节点还会占据多个权重槽位、
    /// 稀释加权分流。这张表按 [`stable_url_identity`](Self::stable_url_identity)
    /// 算出的稳定身份索引，刷新时用于识别"同一节点的新签名"。
    url_identity: Arc<DashMap<String, String>>,

    // 🔥 简单类型 → 原子操作
    /// 全局平均速度（KB/s），用于判断慢速（存储为 f64.to_bits()）
    global_avg_speed: Arc<AtomicU64>,
    /// 已完成的分片总数（用于计算平均速度）
    total_chunks: Arc<AtomicU64>,
}

impl UrlHealthManager {
    /// 创建新的 URL 健康管理器
    ///
    /// # 参数
    /// * `urls` - URL列表
    /// * `speeds` - 对应的探测速度列表（KB/s）
    pub fn new(urls: Vec<String>, speeds: Vec<f64>) -> Self {
        // 🔥 使用 DashMap 构建
        let weights = Arc::new(DashMap::new());
        let url_speeds = Arc::new(DashMap::new());
        let url_avg_speeds = Arc::new(DashMap::new());
        let url_sample_counts = Arc::new(DashMap::new());
        let url_scores = Arc::new(DashMap::new());
        let cooldown_secs = Arc::new(DashMap::new());
        let url_recent_speeds = Arc::new(DashMap::new());
        let url_identity = Arc::new(DashMap::new());
        let mut total_speed = 0.0;

        for (url, speed) in urls.iter().zip(speeds.iter()) {
            weights.insert(url.clone(), 1); // 初始权重为1（可用）
            url_speeds.insert(url.clone(), *speed);
            // 初始化单链接平均速度为探测速度
            url_avg_speeds.insert(url.clone(), *speed);
            // 🔧 修复：sample_count 初始化为 0，探测不计入采样
            // 第一次 record_chunk_speed 时会设置为真实下载速度
            url_sample_counts.insert(url.clone(), 0);
            // 初始化score=50(中等)
            url_scores.insert(url.clone(), 50);
            // 初始化cooldown=10秒
            cooldown_secs.insert(url.clone(), 10);
            // 🔥 初始化短期速度窗口为空 StdMutex<VecDeque>
            url_recent_speeds.insert(url.clone(), StdMutex::new(VecDeque::new()));
            url_identity.insert(Self::stable_url_identity(url), url.clone());
            total_speed += speed;
        }

        // 计算初始平均速度
        let global_avg_speed = if !urls.is_empty() {
            total_speed / urls.len() as f64
        } else {
            0.0
        };

        Self {
            all_urls: urls,
            additional_urls: Arc::new(DashMap::new()), // 🔥 新增：动态链接存储
            weights,
            url_speeds,
            url_scores,
            next_probe_time: Arc::new(DashMap::new()), // 初始化时不设置(只有禁用时才设置)
            cooldown_secs,
            global_avg_speed: Arc::new(AtomicU64::new(global_avg_speed.to_bits())),
            total_chunks: Arc::new(AtomicU64::new(0)),
            url_avg_speeds,
            url_sample_counts,
            url_recent_speeds,
            url_identity,
        }
    }

    /// 🔥 计算一条下载链接的「CDN 节点身份」
    ///
    /// 稳定部分：主机名 + 路径（文件哈希）+ `to=` 参数（百度 PCS 的节点编号，
    /// 同一主机会以不同 `to` 值出现多条链接）。
    /// 易变部分：`sign` / `time` / `r` / `dp-logid` 等签名参数，每次 Locate 都不同。
    ///
    /// scheme 一并剥掉：同一个节点可能同时以 http 和 https 出现。
    fn stable_url_identity(url: &str) -> String {
        let without_scheme = url
            .strip_prefix("https://")
            .or_else(|| url.strip_prefix("http://"))
            .unwrap_or(url);

        let (host_and_path, query) = match without_scheme.split_once('?') {
            Some((hp, q)) => (hp, Some(q)),
            None => (without_scheme, None),
        };

        let node = query
            .and_then(|q| q.split('&').find_map(|kv| kv.strip_prefix("to=")))
            .unwrap_or("");

        format!("{host_and_path}#to={node}")
    }

    /// 获取可用的链接数量（权重>0的链接，包括原始和动态添加的）
    ///
    /// `weights` 表本身就同时收录原始链接和 [`add_refreshed_urls`](Self::add_refreshed_urls)
    /// 动态加入的链接，直接数它即可。
    ///
    /// 历史实现数完 `weights` 之后又把 `additional_urls` 单独数了一遍，刷新来的链接
    /// 被计入两次 —— 实测 5 条原始 + 5 条刷新报成 15。这个虚高的数字会让
    /// [`get_warm_url`](Self::get_warm_url)、[`try_restore_links`](Self::try_restore_links)
    /// 的「链接不足 5 条」判断提前失效，本该做的链接自愈被跳过。
    pub fn available_count(&self) -> usize {
        self.weights
            .iter()
            .filter(|entry| *entry.value() > 0)
            .count()
    }

    /// 根据索引获取可用链接（跳过权重=0的链接）
    pub fn get_url(&self, index: usize) -> Option<&String> {
        let available: Vec<&String> = self
            .all_urls
            .iter()
            .filter(|url| self.weights.get(*url).map(|w| *w > 0).unwrap_or(false))
            .collect();

        if available.is_empty() {
            return None;
        }

        let url_index = index % available.len();
        available.get(url_index).copied()
    }

    /// 🔥 混合加权选择：权重 = 速度 × (score/100)
    ///
    /// 高速链接自动获得更多分片，性能提升 +10-33%（速度差异大时）
    /// 🔥 已支持动态添加的链接
    ///
    /// # 参数
    /// * `chunk_index` - 分片索引，用于加权轮询
    ///
    /// # 返回
    /// 选中的 URL（克隆），如果无可用链接则返回 None
    pub fn get_url_hybrid(&self, chunk_index: usize) -> Option<String> {
        // 1. 获取所有可用链接及其综合权重（包括原始和动态添加的）
        let mut available: Vec<(String, f64)> = self
            .all_urls
            .iter()
            .filter_map(|url| {
                let weight = self.weights.get(url).map(|w| *w)?;
                if weight == 0 {
                    return None;
                }

                // 速度：优先使用 EWMA，兜底使用探测速度
                let speed = self
                    .url_avg_speeds
                    .get(url)
                    .map(|v| *v)
                    .or_else(|| self.url_speeds.get(url).map(|v| *v))
                    .unwrap_or(0.0);
                if speed <= 0.0 {
                    return None;
                }

                // 评分
                let score = self.url_scores.get(url).map(|s| *s).unwrap_or(50);

                // 综合权重 = 速度 × 评分因子
                // score=100 → 1.0, score=50 → 0.5, score=10 → 0.1
                let combined_weight = speed * (score as f64 / 100.0);

                Some((url.clone(), combined_weight))
            })
            .collect();

        // 🔥 添加动态链接
        for entry in self.additional_urls.iter() {
            let url = entry.key();
            let weight = self.weights.get(url).map(|w| *w).unwrap_or(0);
            if weight == 0 {
                continue;
            }

            let speed = self
                .url_avg_speeds
                .get(url)
                .map(|v| *v)
                .or_else(|| self.url_speeds.get(url).map(|v| *v))
                .unwrap_or(0.0);
            if speed <= 0.0 {
                continue;
            }

            let score = self.url_scores.get(url).map(|s| *s).unwrap_or(50);
            let combined_weight = speed * (score as f64 / 100.0);

            available.push((url.clone(), combined_weight));
        }

        if available.is_empty() {
            return None;
        }

        // 2. 加权轮询选择
        let total_weight: f64 = available.iter().map(|(_, w)| w).sum();
        if total_weight <= 0.0 {
            // 权重都是0，退回简单轮询
            return available
                .get(chunk_index % available.len())
                .map(|(url, _)| url.clone());
        }

        // 🔥 用黄金比例序列把 chunk_index 映射到权重空间的 [0, total_weight)
        //
        // 旧实现是 `position = chunk_index % total_weight`，把「分片序号」直接当成
        // 「权重坐标」用 —— 两者量纲完全不同：权重是 KB/s 量级（EWMA 预热后单条链接
        // 就有几千），而同一时刻在跑的十几个分片，chunk_index 只相差几十。结果这十几个
        // 分片的 position 全部落在**第一条链接**的权重区间里，任务的所有连接都压在同一个
        // CDN 节点上，要下完上千个分片才会挪到下一条链接。
        //
        // 现在先把 chunk_index 过一遍 Weyl 序列（乘黄金比例取小数部分）得到 [0,1) 的
        // 低差异位置，再乘 total_weight。两个性质：
        // - 相邻 chunk_index 的位置相距约 0.618（模 1），必然落到不同链接 → 并发分片散开
        // - 低差异序列，长期占比仍严格收敛到各链接的权重比例 → 加权语义不变
        // - 与 total_weight 的绝对量级无关，彻底消除上面的量纲错配
        //
        // 取高 53 位再除以 2^53：f64 能精确表示 53 位整数，保证 frac 严格落在 [0, 1)，
        // 不会因为浮点进位取到 1.0 而漏出下面的累加循环。
        let frac = ((chunk_index as u64).wrapping_mul(GOLDEN_RATIO_U64) >> 11) as f64
            / (1u64 << 53) as f64;
        let position = frac * total_weight;

        let mut accumulated = 0.0;
        for (url, weight) in &available {
            accumulated += weight;
            if position < accumulated {
                return Some(url.clone());
            }
        }

        // 兜底：返回第一个
        available.first().map(|(url, _)| url.clone())
    }

    /// 🔧 Warm 模式：获取一个被禁用的链接用于低负载探测
    ///
    /// 当可用链接 < 5 时，返回一个被禁用的链接，给它分配少量流量（1个分片）
    /// 让链接在真实下载中自我恢复，无需额外探测
    ///
    /// # 返回
    /// - Some(url): 返回 score 最高的被禁用链接
    /// - None: 链接充足（>=5）或无被禁用链接
    pub fn get_warm_url(&self) -> Option<&String> {
        // 条件1：可用链接数是否不足5个
        if self.available_count() >= 5 {
            return None; // 链接充足，不需要 warm 链路
        }

        // 条件2：找到所有被禁用的链接，按 score 降序排列
        let mut disabled: Vec<(&String, i32)> = self
            .all_urls
            .iter()
            // 注意 unwrap_or(false)：weights 里没有条目 = 该 URL 已退休（换签名被替换），
            // 不是"被禁用待恢复"，不能拿去探测
            .filter(|url| self.weights.get(*url).map(|w| *w == 0).unwrap_or(false))
            .map(|url| {
                let score = self.url_scores.get(url).map(|s| *s).unwrap_or(0);
                (url, score)
            })
            .collect();

        if disabled.is_empty() {
            return None;
        }

        // 按 score 降序排序，优先选择恢复潜力大的链接
        disabled.sort_by(|a, b| b.1.cmp(&a.1));

        let (url, score) = disabled.first()?;
        debug!(
            "🌡️ Warm 模式：选择被禁用链接 {} (score={}) 进行低负载探测",
            url, score
        );

        Some(*url)
    }

    /// 记录分片下载速度，使用score评分机制判断是否需要降权
    ///
    /// 🔥 速度追踪双轨制：
    /// - 短期窗口 median（N=7）：用于 score 判定，避免早期高速影响
    /// - EWMA（α=0.85）：用于 timeout 计算和长期统计
    ///
    /// 使用**中位数阈值**替代平均值，避免极端值影响
    /// 使用**score累积评分**替代连续计数，提高稳定性
    ///
    /// # 参数
    /// * `url` - 下载链接
    /// * `chunk_size` - 分片大小（字节）
    /// * `duration_ms` - 下载耗时（毫秒）
    ///
    /// # 返回
    /// 本次下载速度（KB/s）
    pub fn record_chunk_speed(&self, url: &str, chunk_size: u64, duration_ms: u64) -> f64 {
        // 1. 计算本次速度（防止异常 duration_ms）
        let speed_kbps = if duration_ms > 0 && duration_ms < 1_000_000 {
            (chunk_size as f64) / (duration_ms as f64) * 1000.0 / 1024.0
        } else {
            // 🔧 修复数据混用：使用该链接的 EWMA，而非 global_avg_speed
            let url_string = url.to_string();
            self.url_avg_speeds
                .get(&url_string)
                .map(|v| *v)
                .or_else(|| self.url_speeds.get(&url_string).map(|v| *v))
                .unwrap_or(500.0) // 极端情况兜底
        };

        let url_string = url.to_string();

        // 🔥 链接已退休（换签名后被替换）：此时可能还有分片正用着旧签名跑完最后一段。
        // 这些结果不能再记账 —— 下面几处用的都是 `entry().or_insert()`，会把已经摘干净
        // 的旧 URL 重新插回各张表，留下永远不会被选中、也不会被清理的僵尸条目。
        if !self.weights.contains_key(&url_string) {
            debug!("跳过已退休链接的速度记账: {} ({:.2} KB/s)", url, speed_kbps);
            return speed_kbps;
        }

        // 2. 🔥 先用旧窗口计算阈值（在加入新速度之前）
        // 阈值 = 该链接历史窗口median * 0.6
        // 这样可以判断"新速度是否相对历史表现异常"
        let slow_threshold_opt = self
            .calculate_window_median(&url_string)
            .map(|window_median| {
                // 允许速度降低到窗口中位数的60%
                // 窗口median 10 MB/s → 阈值 6 MB/s
                // 窗口median 700 KB/s → 阈值 420 KB/s
                window_median * 0.6
            });

        // 3. 🔥 判断新速度是否异常（在加入窗口之前）
        // 只有在样本充足时才进行评分，避免前期误判
        if let Some(slow_threshold) = slow_threshold_opt {
            // 窗口样本充足，可以进行评分
            // 用新分片速度跟历史窗口阈值比较
            let mut current_score_ref = self.url_scores.entry(url_string.clone()).or_insert(50);
            let current_score = *current_score_ref;
            let new_score = if speed_kbps < slow_threshold {
                (current_score - 2).max(0) // 新速度慢于历史表现，扣分
            } else {
                (current_score + 3).min(100) // 新速度正常，加分
            };
            *current_score_ref = new_score;
            drop(current_score_ref); // 释放锁

            // 4. 根据score调整权重
            if new_score <= 10 {
                // score太低，降权
                let available = self.available_count();
                if let Some(mut weight) = self.weights.get_mut(&url_string) {
                    if *weight > 0 && available > MIN_AVAILABLE_LINKS {
                        *weight = 0;
                        drop(weight); // 释放锁

                        // 设置下次探测时间 (当前时间 + cooldown)
                        let cooldown = self
                            .cooldown_secs
                            .get(&url_string)
                            .map(|v| *v)
                            .unwrap_or(10);
                        let next_time =
                            std::time::Instant::now() + std::time::Duration::from_secs(cooldown);
                        self.next_probe_time.insert(url_string.clone(), next_time);

                        warn!(
                            "🚫 链接降权: {} (score={}, 新速度 {:.2} KB/s < 阈值 {:.2} KB/s, 下次探测: {}秒后)",
                            url, new_score, speed_kbps, slow_threshold, cooldown
                        );
                    }
                }
            } else if new_score >= 30 {
                // score恢复，启用
                if let Some(mut weight) = self.weights.get_mut(&url_string) {
                    if *weight == 0 {
                        *weight = 1;
                        info!("✅ 链接恢复: {} (score={})", url, new_score);
                    }
                }
            }
        } else {
            // 窗口样本不足，跳过评分（前期保护）
            debug!(
                "⏸️ 链接 {} 窗口样本不足，跳过评分（速度 {:.2} KB/s）",
                url, speed_kbps
            );
        }

        // 5. 🔥 更新短期速度窗口（在判断之后加入新速度）
        {
            // 确保窗口存在
            if !self.url_recent_speeds.contains_key(&url_string) {
                self.url_recent_speeds
                    .insert(url_string.clone(), StdMutex::new(VecDeque::new()));
            }

            // 获取窗口引用并更新
            if let Some(window_entry) = self.url_recent_speeds.get(&url_string) {
                if let Ok(mut window) = window_entry.value().try_lock() {
                    window.push_back(speed_kbps);

                    // 保持窗口大小为 SPEED_WINDOW_SIZE
                    if window.len() > SPEED_WINDOW_SIZE {
                        window.pop_front();
                    }
                }
            }
        }

        // 6. 更新单链接 EWMA 速度（用于 timeout 计算，α=0.85）
        {
            let mut sample_count_ref = self
                .url_sample_counts
                .entry(url_string.clone())
                .or_insert(0);
            *sample_count_ref += 1;
            let sample_count = *sample_count_ref;
            drop(sample_count_ref);

            let mut avg_ref = self
                .url_avg_speeds
                .entry(url_string.clone())
                .or_insert(speed_kbps);
            if sample_count == 1 {
                *avg_ref = speed_kbps;
            } else {
                // 🔧 α=0.85，平衡响应速度和抗干扰能力
                *avg_ref = *avg_ref * 0.85 + speed_kbps * 0.15;
            }
        }

        // 7. 更新全局平均速度（仅用于兜底，不参与阈值计算）
        let total = self.total_chunks.fetch_add(1, Ordering::SeqCst) + 1;
        let current_global_avg = f64::from_bits(self.global_avg_speed.load(Ordering::SeqCst));
        let new_global_avg = if total == 1 {
            speed_kbps
        } else {
            current_global_avg * 0.9 + speed_kbps * 0.1
        };
        self.global_avg_speed
            .store(new_global_avg.to_bits(), Ordering::SeqCst);

        speed_kbps
    }

    /// 🔥 计算单个 URL 的短期窗口 median
    ///
    /// 用于 score 判定，避免早期高速持续影响后期判定
    ///
    /// # 参数
    /// * `url` - URL 字符串
    ///
    /// # 返回
    /// - Some(median): 窗口样本充足（>= MIN_WINDOW_SAMPLES），返回中位数
    /// - None: 窗口样本不足，不应参与评分
    fn calculate_window_median(&self, url: &str) -> Option<f64> {
        let window_entry = self.url_recent_speeds.get(url)?;

        // 获取 Mutex 锁
        let window = window_entry.value().try_lock().ok()?;

        // 🔧 关键修复：窗口样本不足时返回 None，避免前期误判
        if window.len() < MIN_WINDOW_SAMPLES {
            return None;
        }

        let mut speeds: Vec<f64> = window.iter().copied().collect();
        speeds.sort_by(|a, b| a.partial_cmp(b).unwrap());

        let mid = speeds.len() / 2;
        let median = if speeds.len().is_multiple_of(2) {
            (speeds[mid - 1] + speeds[mid]) / 2.0
        } else {
            speeds[mid]
        };

        Some(median)
    }

    /// 🔥 计算慢速阈值（基于所有 URL 的短期窗口 median）
    ///
    /// 使用双层中位数：
    /// 1. 计算每个 URL 的短期窗口 median（只包括样本充足的链接）
    /// 2. 再计算所有 URL 的 median
    /// 3. 阈值 = 全局 median * 0.6
    ///
    /// 无需 clamp，中位数本身就抗干扰，阈值会自适应网络环境
    ///
    /// # 返回
    /// - Some(threshold): 有足够的样本可以计算阈值
    /// - None: 样本不足，不应进行评分（前期保护）
    fn calculate_slow_threshold(&self) -> Option<f64> {
        // 计算所有链接的短期窗口 median（只包括样本充足的）
        let medians: Vec<f64> = self
            .all_urls
            .iter()
            .filter_map(|url| self.calculate_window_median(url))
            .collect();

        // 🔧 关键：如果样本充足的链接少于 3 个，不进行评分（前期保护）
        if medians.len() < 3 {
            return None;
        }

        // 对所有链接的窗口 median 再求中位数
        let mut sorted_medians = medians;
        sorted_medians.sort_by(|a, b| a.partial_cmp(b).unwrap());

        let mid = sorted_medians.len() / 2;
        let global_median = if sorted_medians.len().is_multiple_of(2) {
            (sorted_medians[mid - 1] + sorted_medians[mid]) / 2.0
        } else {
            sorted_medians[mid]
        };

        // ✅ 直接返回中位数 * 0.6，不做 clamp
        // 自适应各种网络环境：千兆宽带和低速网络都能正确工作
        Some(global_median * 0.6)
    }

    /// 尝试恢复被淘汰的链接 (逐个探测模型)
    ///
    /// 只在以下条件满足时才尝试恢复:
    /// 1. 可用链接数 < 5
    /// 2. 存在已禁用且探测时间已到期的链接
    ///
    /// # 返回
    /// 需要探测的URL (只返回一个最早到期的!)
    pub fn try_restore_links(&self) -> Option<String> {
        // 条件1: 可用链接数是否不足5个
        let available = self.available_count();
        if available >= 5 {
            return None;
        }

        // 条件2: 找到所有已禁用且到期的链接
        let now = std::time::Instant::now();
        let mut candidates: Vec<(String, std::time::Instant)> = Vec::new();

        for url in &self.all_urls {
            // 没有 weights 条目 = 已退休（换签名被替换），不是待恢复的降权链接
            let Some(weight) = self.weights.get(url).map(|w| *w) else {
                continue;
            };
            if weight == 0 {
                if let Some(probe_time_ref) = self.next_probe_time.get(url) {
                    let probe_time = *probe_time_ref;
                    if now >= probe_time {
                        candidates.push((url.clone(), probe_time));
                    }
                }
            }
        }

        if candidates.is_empty() {
            return None;
        }

        // 按 next_probe_time 排序,选择最早到期的那个
        candidates.sort_by_key(|a| a.1);

        let url_to_restore = candidates[0].0.clone();
        info!(
            "🔄 可用链接不足({}<5),准备探测最早到期的链接: {}",
            available, url_to_restore
        );

        Some(url_to_restore)
    }

    /// 重置所有链接的短期速度窗口（任务数变化时调用）
    ///
    /// 当全局并发任务数增加时，带宽会被重新分配，导致单链接速度下降
    /// 此时应清空旧窗口数据，重新进入前期保护期（MIN_WINDOW_SAMPLES），避免误判降权
    ///
    /// 调用时机：ChunkScheduler 检测到活跃任务数增加
    pub fn reset_speed_windows(&self) {
        for entry in self.url_recent_speeds.iter() {
            if let Ok(mut window) = entry.value().try_lock() {
                window.clear();
            }
        }
        info!("🔄 已重置所有链接的速度窗口（任务数变化，带宽重新分配）");
    }

    /// 🔥 清空「在旧并发环境下学到的」链接判断，回到刚探测完的中立状态
    ///
    /// [`reset_speed_windows`](Self::reset_speed_windows) 只清短期窗口，而真正决定
    /// [`get_url_hybrid`](Self::get_url_hybrid) 分流比例的是 `url_avg_speeds`（EWMA）
    /// 和 `url_scores` —— 这两个在并发任务退出后仍然停留在被压低的值上，导致剩下的任务
    /// 继续按「竞争期测出来的相对快慢」分配分片。
    ///
    /// 调用时机：ChunkScheduler 检测到活跃任务数**减少**（兄弟子任务完成 / 另一个任务
    /// 暂停或结束），此时带宽格局已变，之前学到的东西全部作废。
    ///
    /// 只处理当前可用（weight > 0）的链接：已被降权的链接交给
    /// [`try_restore_links`](Self::try_restore_links) 的探测流程，避免在这里把真正失效
    /// 的链接（403/404/挂死）无条件复活。
    pub fn reset_learned_state(&self) {
        let mut reset_count = 0usize;

        // 原始链接 + 刷新期间动态添加的链接
        let mut urls: Vec<String> = self.all_urls.clone();
        urls.extend(self.additional_urls.iter().map(|e| e.key().clone()));

        for url in &urls {
            if self.weights.get(url).map(|w| *w == 0).unwrap_or(true) {
                continue;
            }

            // score 回到中立值，不再带着竞争期的加减分
            self.url_scores.insert(url.clone(), 50);

            // EWMA 回落到探测速度，采样计数清零（下次 record 会直接赋值而非混合）
            if let Some(probe_speed) = self.url_speeds.get(url).map(|v| *v) {
                self.url_avg_speeds.insert(url.clone(), probe_speed);
            }
            self.url_sample_counts.insert(url.clone(), 0);

            // 短期窗口清空，重新进入前期保护期
            if let Some(window_entry) = self.url_recent_speeds.get(url) {
                if let Ok(mut window) = window_entry.value().try_lock() {
                    window.clear();
                }
            }

            reset_count += 1;
        }

        info!(
            "🔄 已重置 {} 条可用链接的学习状态（score/EWMA/窗口），并发环境已变化",
            reset_count
        );
    }

    /// 处理探测失败 (指数退避)
    ///
    /// 当探测失败时,使用指数退避策略增加cooldown时间
    /// cooldown: 10s -> 20s -> 40s (最大)
    pub fn handle_probe_failure(&self, url: &str) {
        let url_string = url.to_string();

        // 获取当前cooldown
        let current_cooldown = self
            .cooldown_secs
            .get(&url_string)
            .map(|v| *v)
            .unwrap_or(10);

        // 指数退避: cooldown * 2, 最大40秒
        let new_cooldown = (current_cooldown * 2).min(40);
        self.cooldown_secs.insert(url_string.clone(), new_cooldown);

        // 设置下次探测时间
        let next_time = std::time::Instant::now() + std::time::Duration::from_secs(new_cooldown);
        self.next_probe_time.insert(url_string.clone(), next_time);

        warn!(
            "⚠️ 链接探测失败: {}, cooldown: {}s -> {}s, 下次探测: {}秒后",
            url, current_cooldown, new_cooldown, new_cooldown
        );
    }

    /// 恢复链接权重（探测成功后调用）
    ///
    /// 恢复链接时重置所有相关状态
    pub fn restore_link(&self, url: &str, new_speed: f64) {
        let url_string = url.to_string();

        // 恢复权重
        if let Some(mut weight) = self.weights.get_mut(&url_string) {
            *weight = 1;
        }

        // 重置score为50(中等)
        self.url_scores.insert(url_string.clone(), 50);

        // 重置cooldown为10秒
        self.cooldown_secs.insert(url_string.clone(), 10);

        // 移除next_probe_time
        self.next_probe_time.remove(&url_string);

        // 更新速度
        self.url_speeds.insert(url_string.clone(), new_speed);
        self.url_avg_speeds.insert(url_string.clone(), new_speed);
        self.url_sample_counts.insert(url_string.clone(), 1);

        // 🔥 清空短期速度窗口，让链接重新积累数据
        self.url_recent_speeds
            .insert(url_string.clone(), StdMutex::new(VecDeque::new()));

        info!(
            "✅ 链接恢复: {} (新速度 {:.2} KB/s, score=50, 当前可用 {} 个链接)",
            url,
            new_speed,
            self.available_count()
        );
    }

    /// 根据URL和分片大小计算动态超时时间（秒）
    ///
    /// 🔧 修复：基于**实时EWMA速度**而非探测速度，更准确反映当前网络状况
    /// 公式：timeout = (chunk_size_kb / ewma_speed) × safety_factor
    ///
    /// # 参数
    /// * `url` - 下载链接
    /// * `chunk_size` - 分片大小（字节）
    ///
    /// # 返回
    /// 超时时间（秒），范围在 [30, 180] 之间
    pub fn calculate_timeout(&self, url: &str, chunk_size: u64) -> u64 {
        const SAFETY_FACTOR: f64 = 3.0; // 🔧 提高到3倍，减少超时噪声
        const MIN_TIMEOUT: u64 = 30; // 🔧 提高最小值到30秒
        const MAX_TIMEOUT: u64 = 180; // 最大3分钟

        // 🔧 优先使用 EWMA 速度，兜底使用探测速度
        let speed_kbps = self
            .url_avg_speeds
            .get(url)
            .map(|v| *v)
            .or_else(|| self.url_speeds.get(url).map(|v| *v))
            .unwrap_or(500.0); // 保守兜底值

        if speed_kbps > 0.0 {
            // 转换分片大小为KB
            let chunk_size_kb = chunk_size as f64 / 1024.0;

            // 计算理论时间（秒）
            let theoretical_time = chunk_size_kb / speed_kbps;

            // 应用安全系数
            let timeout = (theoretical_time * SAFETY_FACTOR) as u64;

            // 限制在合理范围内
            return timeout.clamp(MIN_TIMEOUT, MAX_TIMEOUT);
        }

        // 如果速度<=0，使用默认超时
        60
    }

    /// 🔥 添加刷新获取的新链接
    ///
    /// CDN链接刷新机制的核心方法，用于动态添加新链接
    ///
    /// # 参数
    /// * `new_urls` - 新链接列表
    /// * `new_speeds` - 对应的探测速度 (KB/s)
    pub fn add_refreshed_urls(&self, new_urls: Vec<String>, new_speeds: Vec<f64>) {
        for (url, speed) in new_urls.iter().zip(new_speeds.iter()) {
            let identity = Self::stable_url_identity(url);
            let known = self.url_identity.get(&identity).map(|e| e.value().clone());

            match known {
                // 同一节点、URL 字符串也没变：只刷新探测速度
                Some(ref existing) if existing == url => {
                    self.url_speeds.insert(url.clone(), *speed);
                    debug!("更新已存在链接速度: {} ({:.2} KB/s)", url, speed);
                    continue;
                }
                // 同一节点的新签名 URL：换用新的、退休旧的，健康状态整体搬过去。
                // 这正是定时刷新存在的意义 —— 赶在旧签名 expires 之前换上新的，
                // 同时不让链接池因为签名变化而膨胀。
                Some(stale) => {
                    self.adopt_resigned_url(&stale, url, *speed);
                    self.url_identity.insert(identity, url.clone());
                    continue;
                }
                None => {}
            }

            // 真正的新节点：初始化所有状态（与 new() 方法完全一致）
            self.additional_urls.insert(url.clone(), true);
            self.weights.insert(url.clone(), 1);
            self.url_speeds.insert(url.clone(), *speed);
            self.url_avg_speeds.insert(url.clone(), *speed);
            self.url_sample_counts.insert(url.clone(), 0);
            self.url_scores.insert(url.clone(), 50);
            self.cooldown_secs.insert(url.clone(), 10);
            // ⚠️ 修复问题2：使用 with_capacity(50) 与 new() 保持一致
            // 虽然 new() 中未显式使用 with_capacity，但保持一致性更安全
            self.url_recent_speeds
                .insert(url.clone(), StdMutex::new(VecDeque::with_capacity(50)));

            self.url_identity.insert(identity, url.clone());

            info!("🔗 添加新下载链接: {} (速度: {:.2} KB/s)", url, speed);
        }
    }

    /// 🔥 同一 CDN 节点换签名：启用新 URL，退休旧 URL，健康状态原样继承
    ///
    /// 物理节点没变，之前学到的 score / EWMA / 速度窗口依然适用，不该因为换了个
    /// 签名就清零重学。旧 URL 从所有表里彻底摘掉，这样：
    /// - [`get_url_hybrid`](Self::get_url_hybrid) / [`get_url`](Self::get_url) 不会再选中它
    /// - [`available_count`](Self::available_count) 不会把它算进可用数
    /// - warm / restore 流程也不会把这条已经作废的签名捡回来探测
    fn adopt_resigned_url(&self, stale: &str, fresh: &str, probe_speed: f64) {
        let score = self.url_scores.get(stale).map(|v| *v).unwrap_or(50);
        let avg_speed = self
            .url_avg_speeds
            .get(stale)
            .map(|v| *v)
            .unwrap_or(probe_speed);
        let samples = self.url_sample_counts.get(stale).map(|v| *v).unwrap_or(0);
        let cooldown = self.cooldown_secs.get(stale).map(|v| *v).unwrap_or(10);
        let window: VecDeque<f64> = self
            .url_recent_speeds
            .get(stale)
            .and_then(|e| e.value().try_lock().ok().map(|w| w.clone()))
            .unwrap_or_default();

        // 退休旧签名
        self.additional_urls.remove(stale);
        self.weights.remove(stale);
        self.url_speeds.remove(stale);
        self.url_avg_speeds.remove(stale);
        self.url_sample_counts.remove(stale);
        self.url_scores.remove(stale);
        self.cooldown_secs.remove(stale);
        self.next_probe_time.remove(stale);
        self.url_recent_speeds.remove(stale);

        // 启用新签名：探测刚刚成功，权重至少给到 1（旧签名若已降权，这里等于给节点
        // 一次重新证明自己的机会；score 原样继承，慢节点仍然只会分到很少的分片）
        self.additional_urls.insert(fresh.to_string(), true);
        self.weights.insert(fresh.to_string(), 1);
        self.url_speeds.insert(fresh.to_string(), probe_speed);
        self.url_avg_speeds.insert(fresh.to_string(), avg_speed);
        self.url_sample_counts.insert(fresh.to_string(), samples);
        self.url_scores.insert(fresh.to_string(), score);
        self.cooldown_secs.insert(fresh.to_string(), cooldown);
        self.url_recent_speeds
            .insert(fresh.to_string(), StdMutex::new(window));

        debug!(
            "🔁 链接换签名: 节点复用，继承 score={}, EWMA={:.2} KB/s, 采样={} 次",
            score, avg_speed, samples
        );
    }

    /// 🔥 获取所有可用链接（包括原始和刷新添加的）
    ///
    /// # 返回
    /// 所有可用链接列表（权重 > 0）
    pub fn all_available_urls(&self) -> Vec<String> {
        let mut urls: Vec<String> = self
            .all_urls
            .iter()
            .filter(|u| self.weights.get(*u).map(|w| *w > 0).unwrap_or(false))
            .cloned()
            .collect();

        for entry in self.additional_urls.iter() {
            if self
                .weights
                .get(entry.key())
                .map(|w| *w > 0)
                .unwrap_or(false)
            {
                urls.push(entry.key().clone());
            }
        }

        urls
    }
}

/// 下载引擎
#[derive(Debug, Clone)]
pub struct DownloadEngine {
    /// HTTP 客户端（基础客户端，未使用但保留以备将来使用）
    #[allow(dead_code)]
    client: Client,
    /// 网盘客户端（Arc<RwLock> 包装，支持代理热更新时重建）
    netdisk_client: Arc<StdRwLock<NetdiskClient>>,
    /// 用户 VIP 等级
    vip_type: VipType,
    /// 文件系统操作锁（保护目录创建，防止删除-创建竞态）
    fs_lock: Arc<Mutex<()>>,
    /// 共享代理配置（热更新时外部直接修改）
    proxy_config: Arc<StdRwLock<Option<ProxyConfig>>>,
    /// 共享下载客户端（热更新时重建替换）
    shared_download_client: Arc<StdRwLock<Client>>,
    /// 代理故障回退管理器
    pub(crate) fallback_mgr: Option<Arc<crate::common::ProxyFallbackManager>>,
    /// 🔥 HTTP/2 降级截止时间
    ///
    /// None = 正常 HTTP/2 模式
    /// Some(instant) = 在此时刻前所有新客户端走 HTTP/1.1
    http11_downgrade_until: Arc<StdRwLock<Option<std::time::Instant>>>,

    /// 🔥 连续零字节失败计数（全局共享）
    ///
    /// 任意分片下载成功或获得字节数据时被重置为 0；
    /// 出现「本次尝试零字节结束」时 +1（任意失败原因，HTTP/2 frame error 只是其中一种），
    /// 达到阈值触发降级并重置。字段名中的 `h2` 仅为历史命名，语义上
    /// 等价于「连续零字节失败计数」。
    consecutive_h2_zero_failures: Arc<AtomicU32>,
}

impl DownloadEngine {
    /// 创建新的下载引擎
    pub fn new(user_auth: UserAuth) -> Self {
        Self::new_with_proxy(user_auth, None, None)
    }

    /// 创建新的下载引擎（支持代理配置）
    pub fn new_with_proxy(
        user_auth: UserAuth,
        proxy_config: Option<&ProxyConfig>,
        fallback_mgr: Option<Arc<crate::common::ProxyFallbackManager>>,
    ) -> Self {
        // 基础HTTP客户端，使用较长的超时时间以支持大分片下载
        // 实际超时会在每个请求中根据分片大小动态调整
        let client = Client::builder()
            .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
            .timeout(std::time::Duration::from_secs(600)) // 10分钟基础超时（会被请求级别的超时覆盖）
            .build()
            .expect("Failed to build HTTP client");

        // 从 user_auth 中提取 VIP 等级
        let vip_type = VipType::from_u32(user_auth.vip_type.unwrap_or(0));

        let netdisk_client =
            NetdiskClient::new_with_proxy(user_auth, proxy_config, fallback_mgr.clone())
                .expect("Failed to create NetdiskClient");
        let netdisk_client = Arc::new(StdRwLock::new(netdisk_client));

        let proxy_config_shared = Arc::new(StdRwLock::new(proxy_config.cloned()));

        // 创建初始共享下载客户端（首次创建不强制 HTTP/1.1）
        let initial_download_client =
            Self::build_download_client(proxy_config, false).expect("初始创建下载客户端失败");
        let shared_download_client = Arc::new(StdRwLock::new(initial_download_client));

        Self {
            client,
            netdisk_client,
            vip_type,
            fs_lock: Arc::new(Mutex::new(())),
            proxy_config: proxy_config_shared,
            shared_download_client,
            fallback_mgr,
            http11_downgrade_until: Arc::new(StdRwLock::new(None)),
            consecutive_h2_zero_failures: Arc::new(AtomicU32::new(0)),
        }
    }

    /// 构建下载专用 HTTP 客户端（静态方法，可用于初始创建和热更新重建）
    ///
    /// # 参数
    /// - `proxy_config`: 代理配置
    /// - `force_http11`: 是否强制 HTTP/1.1（HTTP/2 降级期间为 true）
    pub(crate) fn build_download_client(
        proxy_config: Option<&ProxyConfig>,
        force_http11: bool,
    ) -> Result<Client> {
        // 使用 Android 客户端的 User-Agent（与 NetdiskClient 一致）
        let pan_ua = "netdisk;P2SP;3.0.0.8;netdisk;11.12.3;ANG-AN00;android-android;10.0;JSbridge4.4.0;jointBridge;1.1.0;";

        let mut builder = Client::builder()
            .user_agent(pan_ua)
            .timeout(std::time::Duration::from_secs(120)) // 2分钟超时
            .pool_max_idle_per_host(200) // 增大连接池：100 -> 200
            .pool_idle_timeout(std::time::Duration::from_secs(90)) // IdleConnTimeout: 90s
            .tcp_keepalive(std::time::Duration::from_secs(60)) // TCP Keep-Alive
            .tcp_nodelay(true) // 启用 TCP_NODELAY，减少延迟
            .redirect(reqwest::redirect::Policy::limited(10)); // 最多 10 次重定向

        if force_http11 {
            // 🔥 HTTP/2 降级：强制使用 HTTP/1.1（触发原因是「连续零字节失败」，不限于 frame error）
            builder = builder.http1_only();
            tracing::warn!("⚠ 下载客户端使用 HTTP/1.1 模式（HTTP/2 降级冷却期）");
        } else {
            // HTTP/2 极致优化：大幅增加窗口以消除慢启动影响
            builder = builder
                .http2_adaptive_window(true) // 启用HTTP/2自适应窗口
                .http2_initial_stream_window_size(Some(1024 * 1024 * 2)) // 2MB初始流窗口（默认65KB）
                .http2_initial_connection_window_size(Some(1024 * 1024 * 4)) // 4MB初始连接窗口（默认65KB）
                .http2_keep_alive_interval(Some(std::time::Duration::from_secs(10))) // HTTP/2 keep-alive
                .http2_keep_alive_timeout(std::time::Duration::from_secs(20)); // HTTP/2 keep-alive超时
        }

        if let Some(proxy) = proxy_config {
            builder = proxy
                .apply_to_builder(builder)
                .context("下载客户端应用代理配置失败")?;
        }

        builder.build().context("构建下载 HTTP 客户端失败")
    }

    /// 创建用于下载的 HTTP 客户端（从共享代理配置读取最新配置）
    ///
    /// 关键配置：
    /// - DisableKeepAlives: false (启用 Keep-Alive)
    /// - MaxIdleConns: 100
    /// - IdleConnTimeout: 90s
    /// - Timeout: 2min
    /// - CheckRedirect: 删除 Referer
    fn create_download_client(&self) -> Result<Client> {
        let proxy = self.proxy_config.read().unwrap();
        let force_http11 = self.is_http11_downgrade_active();
        Self::build_download_client(proxy.as_ref(), force_http11)
    }

    /// 🔥 判断当前是否处于 HTTP/2 降级冷却期
    fn is_http11_downgrade_active(&self) -> bool {
        self.http11_downgrade_until
            .read()
            .unwrap()
            .map(|t| std::time::Instant::now() < t)
            .unwrap_or(false)
    }

    /// 🔥 上报一次零字节失败（连续累计）
    ///
    /// 由 `download_chunk_with_retry` 在「本次尝试零字节结束」时调用，不限定于 HTTP/2 frame error：
    /// 连接失败、SSL 握手失败、服务端未发数据即断流等任何本轮零字节结束的失败都会调用。
    /// frame error 仅作为额外的诊断日志标签（见 [`is_http2_frame_error`]），不是入门门槛。
    ///
    /// 计数达到 [`HTTP2_ZERO_FAILURE_THRESHOLD`] 时返回 true，调用方据此触发全局降级。
    /// 任意分片获得字节数据或下载成功时应调用 [`reset_h2_zero_failure_counter`] 重置计数。
    pub fn report_h2_zero_failure(&self) -> bool {
        let prev = self
            .consecutive_h2_zero_failures
            .fetch_add(1, Ordering::SeqCst);
        let new_count = prev + 1;
        debug!(
            "HTTP/2 零字节失败连续计数: {}/{}",
            new_count, HTTP2_ZERO_FAILURE_THRESHOLD
        );
        if new_count >= HTTP2_ZERO_FAILURE_THRESHOLD {
            // 达到阈值，复位计数（避免下次再次累加进入二次降级）
            self.consecutive_h2_zero_failures.store(0, Ordering::SeqCst);
            true
        } else {
            false
        }
    }

    /// 🔥 重置连续零字节失败计数
    ///
    /// 由 `download_chunk_with_retry` 在「本次尝试收到任意字节」时调用（通过
    /// `H2DowngradeSignal::DataReceived` 闭包），表示链路本身并未失效。
    pub fn reset_h2_zero_failure_counter(&self) {
        let prev = self.consecutive_h2_zero_failures.swap(0, Ordering::SeqCst);
        if prev > 0 {
            debug!("HTTP/2 零字节失败计数从 {} 重置为 0", prev);
        }
    }

    /// 🔥 触发 HTTP/2 全局降级：置降级截止时间、立即重建共享客户端、安排自动恢复任务
    ///
    /// 幂等：降级期内重复调用仅刷新截止时间。
    /// 内部会 spawn 一个后台任务，到期后自动恢复 HTTP/2 客户端。
    pub fn trigger_http11_downgrade(&self) {
        let cooldown = std::time::Duration::from_secs(HTTP11_DOWNGRADE_COOLDOWN_SECS);
        let new_until = std::time::Instant::now() + cooldown;

        let was_inactive = {
            let mut guard = self.http11_downgrade_until.write().unwrap();
            let was_inactive = guard
                .map(|t| std::time::Instant::now() >= t)
                .unwrap_or(true);
            let should_log = match *guard {
                Some(existing) if existing > new_until => false, // 已有更长的降级期
                _ => true,
            };
            *guard = Some(new_until);
            if should_log {
                tracing::warn!(
                    "⚠ 触发 HTTP/2 降级：未来 {} 秒内所有下载客户端走 HTTP/1.1",
                    HTTP11_DOWNGRADE_COOLDOWN_SECS
                );
            }
            was_inactive
        };

        // 立即重建共享下载客户端
        let proxy = self.proxy_config.read().unwrap();
        match Self::build_download_client(proxy.as_ref(), true) {
            Ok(new_client) => {
                *self.shared_download_client.write().unwrap() = new_client;
                tracing::info!("✓ 下载客户端已重建为 HTTP/1.1 模式");
            }
            Err(e) => {
                tracing::warn!("HTTP/1.1 降级客户端重建失败，保留旧客户端: {}", e);
            }
        }
        drop(proxy); // 释放 proxy_config 读锁

        // 🔥 仅在首次进入冷却时启动恢复任务，避免重复 spawn
        if was_inactive {
            self.spawn_http2_recovery_task();
        }
    }

    /// 🔥 启动 HTTP/2 自动恢复后台任务
    ///
    /// 每 30s 检查一次 `http11_downgrade_until`，到期后清除冷却标志并重建 HTTP/2 客户端。
    /// 期间被 `trigger_http11_downgrade` 重新触发会继续等待新截止时间。
    fn spawn_http2_recovery_task(&self) {
        let downgrade_until = self.http11_downgrade_until.clone();
        let proxy_config = self.proxy_config.clone();
        let shared_client = self.shared_download_client.clone();
        let zero_counter = self.consecutive_h2_zero_failures.clone();

        tokio::spawn(async move {
            // 检查间隔：尽量短以减少恢复延迟，又不至于忙轮询
            let check_interval = std::time::Duration::from_secs(30);
            loop {
                let now = std::time::Instant::now();
                let until = { *downgrade_until.read().unwrap() };
                match until {
                    Some(t) if now < t => {
                        // 仍在冷却期，等到截止前后再检查
                        let wait_for = t.saturating_duration_since(now).min(check_interval);
                        tokio::time::sleep(wait_for).await;
                        continue;
                    }
                    Some(_) => {
                        // 冷却到期，清除标志并尝试恢复 HTTP/2
                        {
                            let mut guard = downgrade_until.write().unwrap();
                            *guard = None;
                        }
                        zero_counter.store(0, Ordering::SeqCst);

                        let proxy = proxy_config.read().unwrap();
                        match Self::build_download_client(proxy.as_ref(), false) {
                            Ok(new_client) => {
                                *shared_client.write().unwrap() = new_client;
                                tracing::info!("✓ HTTP/1.1 降级冷却到期，已恢复 HTTP/2 下载客户端");
                            }
                            Err(e) => {
                                tracing::warn!(
                                    "HTTP/2 恢复客户端重建失败，保留 HTTP/1.1 客户端: {}",
                                    e
                                );
                            }
                        }
                        // 恢复完成，退出后台任务
                        break;
                    }
                    None => {
                        // 在等待期间被外部清除（极少发生），直接退出
                        break;
                    }
                }
            }
        });
    }

    /// 获取当前共享下载客户端（分片下载时调用）
    /// 每个分片下载通过此方法获取客户端，开销仅为一次 StdRwLock::read()
    pub fn get_download_client(&self) -> Client {
        self.shared_download_client.read().unwrap().clone()
    }

    /// 获取当前网盘客户端快照（Locate 请求等场景使用）
    /// 克隆出来避免跨 await 持锁
    fn get_netdisk_client(&self) -> NetdiskClient {
        self.netdisk_client.read().unwrap().clone()
    }

    /// 热更新：更新代理配置并重建共享下载客户端和网盘客户端（代理变更时由 DownloadManager 调用）
    pub fn update_proxy_and_rebuild_client(&self, new_proxy: Option<&ProxyConfig>) {
        *self.proxy_config.write().unwrap() = new_proxy.cloned();
        // 重建分片下载客户端（自动复用当前 HTTP/2 降级状态）
        match self.create_download_client() {
            Ok(new_client) => {
                *self.shared_download_client.write().unwrap() = new_client;
                tracing::info!("✓ 下载客户端已重建（代理热更新）");
            }
            Err(e) => {
                tracing::warn!("下载客户端重建失败，保留旧客户端: {}", e);
            }
        }
        // 重建网盘客户端（用于 Locate 下载请求等）
        let user_auth = self.netdisk_client.read().unwrap().user_auth().clone();
        let fallback_mgr = self.fallback_mgr.clone();
        match NetdiskClient::new_with_proxy(user_auth, new_proxy, fallback_mgr) {
            Ok(new_netdisk_client) => {
                *self.netdisk_client.write().unwrap() = new_netdisk_client;
                tracing::info!("✓ DownloadEngine NetdiskClient 已重建（代理热更新）");
            }
            Err(e) => {
                tracing::warn!("DownloadEngine NetdiskClient 重建失败，保留旧客户端: {}", e);
            }
        }
    }

    /// 根据分片大小计算合理的超时时间（秒）
    ///
    /// 假设最低速度为 100KB/s，同时设置最小和最大超时限制
    /// - 最小超时：60秒
    /// - 最大超时：600秒（10分钟）
    fn calculate_timeout_secs(chunk_size: u64) -> u64 {
        const MIN_SPEED_KBPS: u64 = 100; // 最低速度 100KB/s
        const MIN_TIMEOUT: u64 = 60; // 最小超时 60秒
        const MAX_TIMEOUT: u64 = 600; // 最大超时 600秒（10分钟）

        // 计算预期时间：chunk_size / (MIN_SPEED_KBPS * 1024)
        // 再乘以 3 作为缓冲
        let expected_secs = (chunk_size / (MIN_SPEED_KBPS * 1024)) * 3;

        // 限制在合理范围内
        expected_secs.clamp(MIN_TIMEOUT, MAX_TIMEOUT)
    }

    /// 为调度器准备任务（返回所有下载所需的配置信息）
    ///
    /// 此方法执行以下步骤：
    /// 1. 计算自适应分片大小
    /// 2. 获取并探测下载链接
    /// 3. 准备本地文件
    /// 4. 创建分片管理器和速度计算器
    /// 5. 标记任务为下载中
    ///
    /// 返回所有调度器需要的信息
    pub async fn prepare_for_scheduling(
        &self,
        task: Arc<Mutex<DownloadTask>>,
        cancellation_token: CancellationToken,
    ) -> Result<(
        Arc<StdRwLock<Client>>,       // HTTP 客户端（共享引用，代理热更新时自动生效）
        String,                       // Cookie
        Option<String>,               // Referer 头
        Arc<Mutex<UrlHealthManager>>, // URL 健康管理器
        PathBuf,                      // 本地路径
        u64,                          // 分片大小
        Arc<Mutex<ChunkManager>>,     // 分片管理器
        Arc<Mutex<SpeedCalculator>>,  // 速度计算器
        bool,                         // 临时文件是否沿用已有数据（false 时须丢弃断点进度）
    )> {
        let (fs_id, remote_path, local_path, total_size, owner_uid, task_id, has_resume_progress) = {
            let t = task.lock().await;
            if cancellation_token.is_cancelled() || t.deletion_token.is_cancelled() {
                anyhow::bail!("任务已被取消");
            }
            (
                t.fs_id,
                t.remote_path.clone(),
                t.local_path.clone(),
                t.total_size,
                t.owner_uid,
                t.id.clone(),
                t.downloaded_size > 0,
            )
        };

        info!("准备任务调度: fs_id={}, 本地路径={:?}", fs_id, local_path);

        // 1. 计算自适应分片大小
        let chunk_size = DownloadConfig::calculate_adaptive_chunk_size(total_size, self.vip_type);
        info!(
            "自适应分片大小: {} bytes ({}), 文件大小: {} bytes, VIP等级: {:?}",
            chunk_size,
            Self::format_size(chunk_size),
            total_size,
            self.vip_type
        );

        // 2. 获取所有可用下载链接（Locate 8002 时回退 filemetas dlink）
        let all_urls = self
            .acquire_download_urls(&remote_path)
            .await
            .map_err(|e| {
                error!("获取下载链接列表失败: path={}, 错误: {}", remote_path, e);
                e
            })
            .context("获取下载链接列表失败")?;

        info!("获取到 {} 个下载链接", all_urls.len());

        // 3. 获取共享下载客户端引用（代理热更新时会替换内部 Client，后续重试自动生效）
        let download_client = self.shared_download_client.clone();
        let download_client_snapshot = self.get_download_client();

        // 4. 🔥 并行探测所有下载链接，过滤出可用的链接
        // 使用分批并行，每批最多 10 个，一般情况下可以一次性并行探测所有链接
        //
        // 🚀 海量小文件优化：当文件较小（< 5MB）时跳过链接探测，
        //    直接采用 acquire_download_urls 返回的所有链接。
        //    探测本身要并行 GET 8 个 64KB Range 请求（约 0.5~1s/文件），
        //    对于 5781 × 几百KB 的目录场景，累计开销极大；
        //    且小文件分片下载本身只要 0.5~1s，探测+下载几乎是 2x 开销。
        //    跳过探测后，UrlHealthManager 会基于真实下载速度自适应排序，
        //    挂起的链接由 read_timeout 与 url health 降权机制兜底剔除。
        let mut valid_urls = Vec::new();
        let mut url_speeds = Vec::new();
        let mut referer: Option<String> = None;
        // 🔥 从探测响应 Content-Range 解析的服务器实际文件大小
        // 用于校正 task.total_size 与服务器不一致的场景（例如文件列表 API 返回 size 与 Locate 不一致）
        let mut server_reported_total: Option<u64> = None;

        const SMALL_FILE_PROBE_SKIP_THRESHOLD: u64 = 5 * 1024 * 1024;
        let skip_probe = total_size > 0 && total_size <= SMALL_FILE_PROBE_SKIP_THRESHOLD;

        if skip_probe {
            info!(
                "🚀 小文件跳过链接探测: 文件大小 {} bytes <= {} bytes，直接采用 {} 条链接",
                total_size,
                SMALL_FILE_PROBE_SKIP_THRESHOLD,
                all_urls.len()
            );
            for url in &all_urls {
                valid_urls.push(url.clone());
                // 速度未知，初始化为 0；UrlHealthManager 会用 EWMA 接管
                url_speeds.push(0.0);
            }
        } else {
            info!("开始并行探测 {} 个下载链接（每批10个）...", all_urls.len());
            // 预先获取 bduss，避免在 async 闭包中借用 self
            let bduss = self.get_netdisk_client().bduss().to_string();

            const BATCH_SIZE: usize = 10; // 每批并行探测的链接数

            for batch_start in (0..all_urls.len()).step_by(BATCH_SIZE) {
                let batch_end = std::cmp::min(batch_start + BATCH_SIZE, all_urls.len());
                let batch_urls = &all_urls[batch_start..batch_end];

                // 创建并行探测任务
                let probe_futures: Vec<_> = batch_urls
                    .iter()
                    .enumerate()
                    .map(|(batch_idx, url)| {
                        let client = download_client_snapshot.clone();
                        let url = url.clone();
                        let bduss = bduss.clone();
                        let total_size = total_size;
                        let global_idx = batch_start + batch_idx;
                        async move {
                            let result = Self::probe_download_link_parallel(
                                &client, &bduss, &url, total_size,
                            )
                            .await;
                            (global_idx, url, result)
                        }
                    })
                    .collect();

                // 并行执行本批次的探测
                let batch_results = join_all(probe_futures).await;

                // 处理探测结果
                for (idx, url, result) in batch_results {
                    match result {
                        Ok((ref_url, speed, server_total)) => {
                            info!("✓ 链接 #{} 探测成功，速度: {:.2} KB/s", idx, speed);
                            valid_urls.push(url);
                            url_speeds.push(speed);

                            // 保存第一个成功链接的 Referer
                            if referer.is_none() {
                                referer = ref_url;
                            }

                            // 🔥 收集第一个解析到的服务器实际文件大小
                            if server_reported_total.is_none() {
                                server_reported_total = server_total;
                            }
                        }
                        Err(e) => {
                            warn!("✗ 链接 #{} 探测失败: {}", idx, e);
                        }
                    }
                }
            }
        }

        // 检查是否有可用链接
        if valid_urls.is_empty() {
            anyhow::bail!("所有下载链接探测失败，无可用链接");
        }

        info!(
            "探测完成: {}/{} 个链接可用",
            valid_urls.len(),
            all_urls.len()
        );

        // 🔥 淘汰慢速链接（使用中位数替代平均值）
        // skip_probe 时所有 speed=0，跳过淘汰，保留全部链接由 url_health 自适应
        if !skip_probe && url_speeds.len() > 1 {
            // 计算中位数速度
            let mut sorted_speeds = url_speeds.clone();
            sorted_speeds.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let mid = sorted_speeds.len() / 2;
            let median_speed = if sorted_speeds.len() % 2 == 0 {
                (sorted_speeds[mid - 1] + sorted_speeds[mid]) / 2.0
            } else {
                sorted_speeds[mid]
            };
            let threshold = median_speed * 0.6; // 使用中位数 * 0.6

            info!(
                "链接速度分析: 中位数 {:.2} KB/s, 淘汰阈值 {:.2} KB/s (中位数 * 0.6)",
                median_speed, threshold
            );

            let mut filtered_urls = Vec::new();
            let mut filtered_speeds = Vec::new();
            for (idx, (url, speed)) in valid_urls.iter().zip(url_speeds.iter()).enumerate() {
                if *speed >= threshold {
                    filtered_urls.push(url.clone());
                    filtered_speeds.push(*speed);
                    info!("✓ 保留链接 #{}: {:.2} KB/s", idx, speed);
                } else {
                    warn!(
                        "✗ 淘汰慢速链接 #{}: {:.2} KB/s (低于阈值 {:.2} KB/s)",
                        idx, speed, threshold
                    );
                }
            }

            if filtered_urls.is_empty() {
                warn!("所有链接都被淘汰，保留速度最快的链接");
                if let Some((idx, _)) = url_speeds
                    .iter()
                    .enumerate()
                    .max_by(|(_, a), (_, b)| a.partial_cmp(b).unwrap())
                {
                    filtered_urls.push(valid_urls[idx].clone());
                    filtered_speeds.push(url_speeds[idx]);
                }
            }

            info!(
                "链接过滤完成: 保留 {}/{} 个高速链接",
                filtered_urls.len(),
                valid_urls.len()
            );

            valid_urls = filtered_urls;
            url_speeds = filtered_speeds;
        }

        // 5. 创建 URL 健康管理器（传递speeds）
        let url_health = Arc::new(Mutex::new(UrlHealthManager::new(valid_urls, url_speeds)));

        // 🔥 校正 total_size：如果探测发现服务器实际大小与 task.total_size 不一致，
        // 用服务器值覆盖（防止最后一个分片 Content-Range 校验失败导致整个任务连续 6 次失败）。
        // 触发场景：文件列表 API 返回 size 与 Locate 实际 size 不一致。
        let (total_size, chunk_size) = match server_reported_total {
            Some(server_size) if server_size != total_size && server_size > 0 => {
                warn!(
                    "⚠️  文件大小校正: task.total_size={} 与服务器实际={}不一致，使用服务器值",
                    total_size, server_size
                );
                {
                    let mut t = task.lock().await;
                    t.total_size = server_size;
                }
                let new_chunk_size =
                    DownloadConfig::calculate_adaptive_chunk_size(server_size, self.vip_type);
                (server_size, new_chunk_size)
            }
            _ => (total_size, chunk_size),
        };

        // 持 output_lock 准备输出文件：与收尾协程的 rename 串行，output_finalized 与正式路径上的
        // 文件状态一致。接管（或放弃接管）后立即复位 output_finalized——接管后产物已回到临时路径；
        // 没接管时上一轮的收尾标记同样作废，后续任何失败都不能再让清理逻辑认领正式路径上的文件
        let (output_path, output_reused) = {
            let output_lock = task.lock().await.output_lock.clone();
            let _output_guard = output_lock.lock().await;
            let owns_encrypted_output = {
                let mut t = task.lock().await;
                let owns = t.output_finalized && t.is_encrypted;
                t.output_finalized = false;
                owns
            };
            if owns_encrypted_output {
                self.reclaim_finalized_output(&local_path, &task_id, total_size)
                    .await;
            }
            self.prepare_download_output_path(
                &local_path,
                &task_id,
                total_size,
                has_resume_progress,
                &cancellation_token,
            )
            .await
            .context("准备本地文件失败")?
        };

        // 7. 创建分片管理器
        let chunk_manager = Arc::new(Mutex::new(ChunkManager::new(
            total_size, chunk_size, owner_uid,
        )));

        // 8. 创建速度计算器
        let speed_calc = Arc::new(Mutex::new(SpeedCalculator::with_default_window()));

        // 9. 标记为下载中
        {
            let mut t = task.lock().await;
            if cancellation_token.is_cancelled() || t.deletion_token.is_cancelled() {
                anyhow::bail!("任务已被取消");
            }
            if !output_reused && t.downloaded_size > 0 {
                warn!(
                    "任务 {} 的下载临时文件不可续传，断点进度作废，从头下载: {:?}",
                    t.id, output_path
                );
                t.downloaded_size = 0;
            }
            t.mark_downloading();
        }

        // 10. 生成 Cookie
        let cookie = format!("BDUSS={}", self.get_netdisk_client().bduss());

        info!("任务准备完成，等待调度器调度");

        Ok((
            download_client,
            cookie,
            referer,
            url_health,
            output_path,
            chunk_size,
            chunk_manager,
            speed_calc,
            output_reused,
        ))
    }

    /// 获取下载链接（Locate）。
    ///
    /// Locate（pcs/file?method=locatedownload）对部分资源会偶发返回临时风控错误
    /// （errno=8002「参数异常,请更新最新版本客户端」、errno=9019「need verify」）。
    /// 这类错误的重试已下沉到 `NetdiskClient::get_locate_download_url` 内部
    /// （阶梯式退避 3s→8s→20s + 抖动，最多 3 次），此处只负责非空校验。
    ///
    /// 返回的链接列表保证非空，否则返回 Err。
    async fn acquire_download_urls(&self, remote_path: &str) -> Result<Vec<String>> {
        let urls = self
            .get_netdisk_client()
            .get_locate_download_url(remote_path)
            .await?;
        if urls.is_empty() {
            anyhow::bail!("未找到可用的下载链接");
        }
        Ok(urls)
    }

    /// 下载文件（自动计算最优分片大小）
    ///
    /// # 参数
    /// * `task` - 下载任务
    /// * `global_semaphore` - 全局线程池（所有任务共享）
    pub async fn download(
        &self,
        task: Arc<Mutex<DownloadTask>>,
        global_semaphore: Arc<Semaphore>,
        cancellation_token: CancellationToken,
    ) -> Result<()> {
        let (fs_id, remote_path, local_path, total_size) = {
            let t = task.lock().await;
            (
                t.fs_id,
                t.remote_path.clone(),
                t.local_path.clone(),
                t.total_size,
            )
        };

        info!("开始下载任务: fs_id={}, 本地路径={:?}", fs_id, local_path);

        // 检查任务是否已被取消
        if cancellation_token.is_cancelled() {
            warn!("任务在启动前已被取消");
            return Ok(());
        }

        // 1. 根据文件大小和 VIP 等级自动计算最优分片大小
        let chunk_size = DownloadConfig::calculate_adaptive_chunk_size(total_size, self.vip_type);
        info!(
            "自适应分片大小: {} bytes ({}), 文件大小: {} bytes, VIP等级: {:?}",
            chunk_size,
            Self::format_size(chunk_size),
            total_size,
            self.vip_type
        );

        // 2. 获取所有可用下载链接（用于失败时切换；Locate 8002 时回退 filemetas dlink）
        let all_urls = self
            .acquire_download_urls(&remote_path)
            .await
            .map_err(|e| {
                error!("获取下载链接列表失败: path={}, 错误: {}", remote_path, e);
                e
            })
            .context("获取下载链接列表失败")?;

        info!("获取到 {} 个下载链接", all_urls.len());

        // 检查任务是否已被取消
        if cancellation_token.is_cancelled() {
            warn!("任务在获取下载链接后被取消");
            return Ok(());
        }

        // 3. 尝试下载（URL 探测和链接管理已在 try_download_with_url 中实现）
        match self
            .try_download_with_url(
                task.clone(),
                global_semaphore.clone(),
                &remote_path,
                &all_urls,
                total_size,
                chunk_size,
                &local_path,
                cancellation_token.clone(),
            )
            .await
        {
            Ok(_) => {
                // 下载成功，标记任务完成
                let mut t = task.lock().await;
                t.mark_completed();
                info!("✓ 任务下载完成: {}", t.id);
                Ok(())
            }
            Err(e) => {
                // 检查是否是因为取消而失败
                if cancellation_token.is_cancelled() {
                    info!("任务已被用户取消");
                    return Ok(());
                }

                // 下载失败，标记任务失败
                let mut t = task.lock().await;
                let error_msg = e.to_string();
                t.mark_failed(error_msg.clone());
                error!("✗ 任务下载失败: {}, 错误: {}", t.id, error_msg);
                Err(e)
            }
        }
    }

    /// 使用指定URL列表尝试下载
    async fn try_download_with_url(
        &self,
        task: Arc<Mutex<DownloadTask>>,
        global_semaphore: Arc<Semaphore>,
        remote_path: &str, // 用于 CDN 链接刷新
        download_urls: &[String],
        total_size: u64,
        chunk_size: u64,
        local_path: &Path,
        cancellation_token: CancellationToken,
    ) -> Result<()> {
        // 1. 创建用于下载的专用 HTTP 客户端（所有请求复用同一个 client）
        // ⚠️ 关键：必须复用 client 以保持连接池和 session 一致
        let download_client = self.get_download_client();

        // 2. 探测所有下载链接，过滤出可用的链接
        info!("开始探测 {} 个下载链接...", download_urls.len());
        let mut valid_urls = Vec::new();
        let mut url_speeds = Vec::new();
        let mut referer: Option<String> = None;

        for (i, url) in download_urls.iter().enumerate() {
            // 检查任务是否已被取消
            if cancellation_token.is_cancelled() {
                warn!("任务在探测链接时被取消");
                anyhow::bail!("任务已被取消");
            }

            match self
                .probe_download_link_with_client(&download_client, url, total_size)
                .await
            {
                Ok((ref_url, speed)) => {
                    info!("✓ 链接 #{} 探测成功，速度: {:.2} KB/s", i, speed);
                    valid_urls.push(url.clone());
                    url_speeds.push(speed);

                    // 保存第一个成功链接的 Referer
                    if referer.is_none() {
                        referer = ref_url;
                    }
                }
                Err(e) => {
                    warn!("✗ 链接 #{} 探测失败: {}", i, e);
                }
            }
        }

        // 检查是否有可用链接
        if valid_urls.is_empty() {
            anyhow::bail!("所有下载链接探测失败，无可用链接");
        }

        info!(
            "探测完成: {}/{} 个链接可用",
            valid_urls.len(),
            download_urls.len()
        );

        // 🔥 淘汰慢速链接（使用中位数替代平均值）
        if url_speeds.len() > 1 {
            // 计算中位数速度
            let mut sorted_speeds = url_speeds.clone();
            sorted_speeds.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let mid = sorted_speeds.len() / 2;
            let median_speed = if sorted_speeds.len() % 2 == 0 {
                (sorted_speeds[mid - 1] + sorted_speeds[mid]) / 2.0
            } else {
                sorted_speeds[mid]
            };
            let threshold = median_speed * 0.6; // 使用中位数 * 0.6

            info!(
                "链接速度分析: 中位数 {:.2} KB/s, 淘汰阈值 {:.2} KB/s (中位数 * 0.6)",
                median_speed, threshold
            );

            let mut filtered_urls = Vec::new();
            let mut filtered_speeds = Vec::new();
            for (idx, (url, speed)) in valid_urls.iter().zip(url_speeds.iter()).enumerate() {
                if *speed >= threshold {
                    filtered_urls.push(url.clone());
                    filtered_speeds.push(*speed);
                    info!("✓ 保留链接 #{}: {:.2} KB/s", idx, speed);
                } else {
                    warn!(
                        "✗ 淘汰慢速链接 #{}: {:.2} KB/s (低于阈值 {:.2} KB/s)",
                        idx, speed, threshold
                    );
                }
            }

            if filtered_urls.is_empty() {
                warn!("所有链接都被淘汰，保留速度最快的链接");
                if let Some((idx, _)) = url_speeds
                    .iter()
                    .enumerate()
                    .max_by(|(_, a), (_, b)| a.partial_cmp(b).unwrap())
                {
                    filtered_urls.push(valid_urls[idx].clone());
                    filtered_speeds.push(url_speeds[idx]);
                }
            }

            info!(
                "链接过滤完成: 保留 {}/{} 个高速链接",
                filtered_urls.len(),
                valid_urls.len()
            );

            valid_urls = filtered_urls;
            url_speeds = filtered_speeds;
        }

        // 3. 创建 URL 健康管理器（传递speeds）
        let url_health = Arc::new(Mutex::new(UrlHealthManager::new(valid_urls, url_speeds)));

        // 3.1 创建刷新协调器（防止并发刷新）
        let refresh_coordinator =
            Arc::new(RefreshCoordinator::new(RefreshCoordinatorConfig::default()));

        // 3.2 启动定时刷新循环（10分钟间隔）
        // 使用 Arc 包装 self 以便在 spawn 的任务中使用
        let engine_arc = Arc::new(self.clone());
        let _periodic_refresh_handle = Self::start_periodic_refresh(
            engine_arc,
            remote_path.to_string(),
            total_size,
            url_health.clone(),
            download_client.clone(),
            refresh_coordinator.clone(),
            cancellation_token.clone(),
            10, // 10分钟刷新间隔
        );

        // 独立下载模式不恢复断点进度，临时文件即使存在也会被完整重写
        let task_id = { task.lock().await.id.clone() };
        let (temp_path, _) = self
            .prepare_download_output_path(
                local_path,
                &task_id,
                total_size,
                false,
                &cancellation_token,
            )
            .await
            .context("准备本地文件失败")?;

        // 6. 创建分片管理器（使用自适应计算的 chunk_size）
        let owner_uid = { task.lock().await.owner_uid };
        let chunk_manager = Arc::new(Mutex::new(ChunkManager::new(
            total_size, chunk_size, owner_uid,
        )));

        // 7. 创建速度计算器
        let speed_calc = Arc::new(Mutex::new(SpeedCalculator::with_default_window()));

        // 8. 标记为下载中
        {
            let mut t = task.lock().await;
            t.mark_downloading();
        }

        // 9. 启动链接健康检查循环（用于恢复被降权的链接）
        {
            let url_health_clone = url_health.clone();
            let download_client_clone = download_client.clone();
            let bduss = self.get_netdisk_client().bduss().to_string();
            let cookie = format!("BDUSS={}", bduss);
            let cancellation_token_clone = cancellation_token.clone();

            tokio::spawn(async move {
                let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(1));

                loop {
                    // 检查是否已取消
                    if cancellation_token_clone.is_cancelled() {
                        debug!("健康检查循环已停止（任务已取消）");
                        break;
                    }

                    interval.tick().await;

                    // 检查是否需要探测恢复链接
                    let url_to_restore = {
                        let health = url_health_clone.lock().await;
                        health.try_restore_links()
                    };

                    if let Some(url) = url_to_restore {
                        // 异步探测该链接（不阻塞健康检查循环）
                        let health_clone = url_health_clone.clone();
                        let client_clone = download_client_clone.clone();
                        let cookie_clone = cookie.clone();

                        tokio::spawn(async move {
                            debug!("🔄 开始异步探测恢复链接: {}", url);

                            // 执行探测
                            match DownloadEngine::probe_for_restore(
                                &client_clone,
                                &cookie_clone,
                                &url,
                                total_size,
                            )
                            .await
                            {
                                Ok(speed) => {
                                    let health = health_clone.lock().await;
                                    let threshold_opt = health.calculate_slow_threshold();

                                    // 如果有阈值，检查速度；否则直接恢复（说明还在前期）
                                    if let Some(threshold) = threshold_opt {
                                        if speed >= threshold {
                                            // 速度合格，恢复链接
                                            health.restore_link(&url, speed);
                                        } else {
                                            debug!(
                                                "🚫 探测速度不合格: {} ({:.2} KB/s < 阈值 {:.2} KB/s)",
                                                url, speed, threshold
                                            );
                                            health.handle_probe_failure(&url);
                                        }
                                    } else {
                                        // 前期没有阈值，直接恢复
                                        debug!("⏸️ 前期阶段，直接恢复链接: {}", url);
                                        health.restore_link(&url, speed);
                                    }
                                }
                                Err(e) => {
                                    let health = health_clone.lock().await;
                                    health.handle_probe_failure(&url);
                                    debug!("⚠️ 探测失败: {} - {:?}", url, e);
                                }
                            }
                        });
                    }
                }

                info!("健康检查循环已结束");
            });
        }

        // 🔥 独立下载模式不经过 ChunkScheduler，没有它的速度刷新循环兜底，
        //    这里自带一个：否则网络停滞时 task.speed 会冻在最后一个值不动。
        let speed_refresh_handle = {
            let task = task.clone();
            let speed_calc = speed_calc.clone();
            let cancellation_token = cancellation_token.clone();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_millis(500));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = cancellation_token.cancelled() => break,
                        _ = interval.tick() => {
                            let mut t = task.lock().await;
                            if t.status != crate::downloader::TaskStatus::Downloading {
                                t.speed = 0;
                                continue;
                            }
                            // 与下载回调保持一致的加锁顺序：task -> speed_calc
                            t.speed = speed_calc.lock().await.refresh();
                        }
                    }
                }
            })
        };

        // 10. 并发下载分片（使用全局 Semaphore 和复用的 download_client，使用 URL 健康管理器）
        let download_result = self
            .download_chunks(
                task.clone(),
                chunk_manager.clone(),
                speed_calc.clone(),
                global_semaphore,
                &download_client,   // 传递复用的 client
                url_health,         // 传递 URL 健康管理器
                &temp_path,         // 使用临时路径
                chunk_size,         // 传递分片大小用于计算超时
                total_size,         // 传递文件总大小用于计算延迟
                referer.as_deref(), // 传递 Referer 头（如果存在）
                cancellation_token, // 传递取消令牌
            )
            .await;
        // 无论成功失败都要停掉刷新协程，避免它挂在已结束的任务上空转
        speed_refresh_handle.abort();
        download_result.context("下载分片失败")?;

        // 11. 校验临时文件大小
        self.verify_file_size(&temp_path, total_size)
            .await
            .context("文件大小校验失败")?;

        // 12. 下载完成，将临时文件重命名为最终文件名
        tokio::fs::rename(&temp_path, local_path)
            .await
            .context("重命名临时下载文件失败")?;
        info!("✅ 临时文件已重命名: {:?} -> {:?}", temp_path, local_path);

        Ok(())
    }

    /// 探测下载链接（发送 32KB Range 请求验证）
    ///
    /// 通过小体积的 Range 请求快速验证：
    /// 1. 下载链接是否有效
    /// 2. 服务器是否支持 Range 请求
    /// 3. 文件大小是否匹配
    /// 4. 是否有重定向或其他问题
    /// 5. 测量链接速度（用于淘汰慢速链接）
    ///
    /// # 参数
    /// * `client` - 复用的 HTTP 客户端（确保与后续分片下载使用同一个 client）
    /// * `url` - 下载链接
    /// * `expected_size` - 预期文件大小
    ///
    /// # 返回值
    /// 返回 (Referer, 下载速度KB/s)：
    /// - Referer: 如果有重定向返回原始URL，否则返回None
    /// - 速度: 探测阶段的下载速度（KB/s），用于评估链接质量
    async fn probe_download_link_with_client(
        &self,
        client: &Client,
        url: &str,
        expected_size: u64,
    ) -> Result<(Option<String>, f64)> {
        const PROBE_SIZE: u64 = 64 * 1024; // 64KB (缩小探测块以加快探测速度)

        let probe_end = if expected_size > 0 {
            (PROBE_SIZE - 1).min(expected_size - 1)
        } else {
            PROBE_SIZE - 1
        };

        info!(
            "🔍 探测下载链接: Range 0-{} ({} bytes)",
            probe_end,
            probe_end + 1
        );

        // 记录开始时间
        let start_time = std::time::Instant::now();

        // 使用传入的复用 client（与后续分片下载使用同一个 client）
        let bduss = self.get_netdisk_client().bduss().to_string();

        let response = client
            .get(url)
            .header("Cookie", format!("BDUSS={}", bduss))
            .header("Range", format!("bytes=0-{}", probe_end))
            .timeout(std::time::Duration::from_secs(5)) // 探测超时5秒
            .send()
            .await
            .context("发送探测请求失败")?;

        let status = response.status();
        info!("📡 探测响应状态: {}", status);

        // 检查状态码（应该是 206 Partial Content）
        if status != reqwest::StatusCode::PARTIAL_CONTENT && status != reqwest::StatusCode::OK {
            anyhow::bail!(
                "探测失败: 服务器返回异常状态码 {} (期望 206 或 200)",
                status
            );
        }

        // 检查是否支持 Range
        let accept_ranges = response
            .headers()
            .get("accept-ranges")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("none");

        if accept_ranges == "none" && status != reqwest::StatusCode::PARTIAL_CONTENT {
            warn!(
                "⚠️  服务器可能不支持 Range 请求 (Accept-Ranges: {})",
                accept_ranges
            );
        } else {
            info!(
                "✅ 服务器支持 Range 请求 (Accept-Ranges: {})",
                accept_ranges
            );
        }

        // 检查 Content-Length 或 Content-Range
        if let Some(content_range) = response.headers().get("content-range") {
            if let Ok(range_str) = content_range.to_str() {
                info!("📦 Content-Range: {}", range_str);

                // 解析 Content-Range: bytes 0-32767/1234567
                if let Some(total_str) = range_str.split('/').nth(1) {
                    if let Ok(total_size) = total_str.parse::<u64>() {
                        if expected_size > 0 && total_size != expected_size {
                            warn!(
                                "⚠️  文件大小不匹配: 服务器报告 {} bytes, 期望 {} bytes",
                                total_size, expected_size
                            );
                        } else {
                            info!("✅ 文件大小验证通过: {} bytes", total_size);
                        }
                    }
                }
            }
        }

        // 获取最终的 URL（如果有重定向，这将是重定向后的 URL）
        let final_url = response.url().to_string();

        // 如果 URL 发生了变化（有重定向），使用原始 URL 作为 Referer
        // 如果没有重定向，不设置 Referer（返回 None）
        let referer = if final_url != url {
            info!("📋 检测到重定向: {} -> {}", url, final_url);
            info!("📋 将使用原始 URL 作为 Referer");
            Some(url.to_string())
        } else {
            info!("📋 无重定向，不设置 Referer 请求头");
            None
        };

        // 读取探测数据（但不保存，只是为了验证连接）
        let probe_data = response.bytes().await.context("读取探测数据失败")?;

        // 计算下载速度
        let elapsed = start_time.elapsed().as_secs_f64();
        let speed_kbps = if elapsed > 0.0 {
            (probe_data.len() as f64) / 1024.0 / elapsed
        } else {
            0.0
        };

        info!(
            "✅ 探测成功: 收到 {} bytes 数据，耗时 {:.2}s，速度 {:.2} KB/s",
            probe_data.len(),
            elapsed,
            speed_kbps
        );

        Ok((referer, speed_kbps))
    }

    /// 🔥 用于并行探测的静态方法
    ///
    /// 与 probe_download_link_with_client 功能相同，但不需要 &self
    /// 用于 prepare_for_scheduling 中的并行探测
    ///
    /// 返回 `(referer, speed_kbps, server_total_size)`：
    /// - `server_total_size`：从 `Content-Range: bytes a-b/TOTAL` 解析出的服务器实际文件大小。
    ///   `None` 表示响应缺失 Content-Range 或解析失败。调用方应在收集到多个探测结果时
    ///   选择第一个 `Some(_)` 作为权威值，与本地 `task.total_size` 比对并修正不一致。
    ///   修正可避免「文件列表 API 返回 size 与 Locate 实际 size 不一致」导致最后一个
    ///   分片 Content-Range 不匹配而失败的问题。
    async fn probe_download_link_parallel(
        client: &Client,
        bduss: &str,
        url: &str,
        expected_size: u64,
    ) -> Result<(Option<String>, f64, Option<u64>)> {
        const PROBE_SIZE: u64 = 64 * 1024; // 64KB

        let probe_end = if expected_size > 0 {
            (PROBE_SIZE - 1).min(expected_size - 1)
        } else {
            PROBE_SIZE - 1
        };

        debug!(
            "🔍 探测下载链接: Range 0-{} ({} bytes)",
            probe_end,
            probe_end + 1
        );

        let start_time = std::time::Instant::now();

        let response = client
            .get(url)
            .header("Cookie", format!("BDUSS={}", bduss))
            .header("Range", format!("bytes=0-{}", probe_end))
            .timeout(std::time::Duration::from_secs(5)) // 探测超时5秒
            .send()
            .await
            .context("发送探测请求失败")?;

        let status = response.status();
        debug!("📡 探测响应状态: {}", status);

        if status != reqwest::StatusCode::PARTIAL_CONTENT && status != reqwest::StatusCode::OK {
            anyhow::bail!(
                "探测失败: 服务器返回异常状态码 {} (期望 206 或 200)",
                status
            );
        }

        // 解析 Content-Range 拿服务器实际文件总大小（用于校正 task.total_size）
        let server_total_size = response
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split('/').nth(1))
            .and_then(|s| s.parse::<u64>().ok());

        // 获取最终的 URL（如果有重定向，这将是重定向后的 URL）
        let final_url = response.url().to_string();

        // 如果 URL 发生了变化（有重定向），使用原始 URL 作为 Referer
        let referer = if final_url != url {
            Some(url.to_string())
        } else {
            None
        };

        // 读取探测数据
        let probe_data = response.bytes().await.context("读取探测数据失败")?;

        // 计算下载速度
        let elapsed = start_time.elapsed().as_secs_f64();
        let speed_kbps = if elapsed > 0.0 {
            (probe_data.len() as f64) / 1024.0 / elapsed
        } else {
            0.0
        };

        debug!(
            "✅ 探测成功: 收到 {} bytes 数据，耗时 {:.2}s，速度 {:.2} KB/s, 服务器总大小: {:?}",
            probe_data.len(),
            elapsed,
            speed_kbps,
            server_total_size
        );

        Ok((referer, speed_kbps, server_total_size))
    }

    /// 用于恢复链接的简化探测函数（静态方法）
    ///
    /// 与 probe_download_link_with_client 类似，但不需要 self，只返回速度
    /// 用于健康检查循环
    async fn probe_for_restore(
        client: &Client,
        cookie: &str,
        url: &str,
        expected_size: u64,
    ) -> Result<f64> {
        const PROBE_SIZE: u64 = 64 * 1024; // 64KB

        let probe_end = if expected_size > 0 {
            (PROBE_SIZE - 1).min(expected_size - 1)
        } else {
            PROBE_SIZE - 1
        };

        debug!(
            "🔍 恢复探测链接: Range 0-{} ({} bytes)",
            probe_end,
            probe_end + 1
        );

        let start_time = std::time::Instant::now();

        let response = client
            .get(url)
            .header("Cookie", cookie)
            .header("Range", format!("bytes=0-{}", probe_end))
            .timeout(std::time::Duration::from_secs(5)) // 探测超时5秒
            .send()
            .await
            .context("恢复探测请求失败")?;

        let status = response.status();
        if status != reqwest::StatusCode::PARTIAL_CONTENT && status != reqwest::StatusCode::OK {
            anyhow::bail!("恢复探测失败: 状态码 {}", status);
        }

        // 读取探测数据
        let probe_data = response.bytes().await.context("读取恢复探测数据失败")?;

        // 计算下载速度
        let elapsed = start_time.elapsed().as_secs_f64();
        let speed_kbps = if elapsed > 0.0 {
            (probe_data.len() as f64) / 1024.0 / elapsed
        } else {
            0.0
        };

        debug!(
            "✅ 恢复探测成功: 收到 {} bytes，耗时 {:.2}s，速度 {:.2} KB/s",
            probe_data.len(),
            elapsed,
            speed_kbps
        );

        Ok(speed_kbps)
    }

    // ========================================
    // CDN 链接刷新机制 - 阶段二
    // ========================================

    /// 刷新下载链接
    ///
    /// ⚠️ 修复问题1：使用 join_all 并行探测所有链接，避免串行阻塞
    ///
    /// # 流程
    /// 1. 重新调用 get_locate_download_url 获取新链接
    /// 2. **并行**探测每个新链接（使用 futures::future::join_all）
    /// 3. 筛选高速链接（中位数 × 0.6 阈值）
    /// 4. 添加到 UrlHealthManager
    ///
    /// # 参数
    /// * `remote_path` - 远程文件路径
    /// * `total_size` - 文件总大小
    /// * `url_health` - URL 健康管理器
    /// * `download_client` - HTTP 客户端
    ///
    /// # 返回
    /// 成功添加的新链接数量
    pub async fn refresh_download_links(
        &self,
        remote_path: &str,
        total_size: u64,
        url_health: &Arc<Mutex<UrlHealthManager>>,
        download_client: &Client,
    ) -> Result<usize> {
        info!("🔄 开始刷新下载链接: {}", remote_path);

        // 1. 获取新链接
        let all_urls = self
            .get_netdisk_client()
            .get_locate_download_url(remote_path)
            .await
            .context("刷新时获取下载链接失败")?;

        if all_urls.is_empty() {
            warn!("刷新链接: 获取到空列表，跳过");
            return Ok(0);
        }

        info!("刷新链接: 获取到 {} 个链接，开始并行探测", all_urls.len());

        // 2. ⚠️ 并行探测所有链接（修复问题1）
        let bduss = self.get_netdisk_client().bduss().to_string();
        let cookie = format!("BDUSS={}", bduss);

        let probe_futures: Vec<_> = all_urls
            .iter()
            .enumerate()
            .map(|(i, url)| {
                let client = download_client.clone();
                let url = url.clone();
                let cookie = cookie.clone();
                async move {
                    let result = Self::probe_for_restore(&client, &cookie, &url, total_size).await;
                    (i, url, result)
                }
            })
            .collect();

        // 并行执行所有探测
        let probe_results = join_all(probe_futures).await;

        // 3. 收集探测成功的链接
        let mut valid_urls = Vec::new();
        let mut url_speeds = Vec::new();

        for (i, url, result) in probe_results {
            match result {
                Ok(speed) => {
                    info!("✓ 刷新链接 #{} 探测成功，速度: {:.2} KB/s", i, speed);
                    valid_urls.push(url);
                    url_speeds.push(speed);
                }
                Err(e) => {
                    warn!("✗ 刷新链接 #{} 探测失败: {}", i, e);
                }
            }
        }

        if valid_urls.is_empty() {
            warn!("所有刷新链接探测失败，保留现有链接");
            return Ok(0);
        }

        info!(
            "并行探测完成: {}/{} 个链接可用",
            valid_urls.len(),
            all_urls.len()
        );

        // 4. 筛选高速链接（复用现有逻辑）
        let (filtered_urls, filtered_speeds) = Self::filter_fast_urls(valid_urls, url_speeds);

        // 5. 添加到健康管理器
        let added_count = filtered_urls.len();
        {
            let health = url_health.lock().await;
            health.add_refreshed_urls(filtered_urls, filtered_speeds);
            info!(
                "🔗 链接刷新完成，新增/更新 {} 个链接，当前可用: {}",
                added_count,
                health.available_count()
            );
        }

        Ok(added_count)
    }

    /// 筛选高速链接（中位数 × 0.6 阈值）
    ///
    /// 复用 prepare_for_scheduling 中的筛选逻辑
    ///
    /// # 参数
    /// * `valid_urls` - 有效的 URL 列表
    /// * `url_speeds` - 对应的速度列表（KB/s）
    ///
    /// # 返回
    /// (筛选后的 URL 列表, 筛选后的速度列表)
    fn filter_fast_urls(valid_urls: Vec<String>, url_speeds: Vec<f64>) -> (Vec<String>, Vec<f64>) {
        if url_speeds.len() <= 1 {
            return (valid_urls, url_speeds);
        }

        // 计算中位数
        let mut sorted_speeds = url_speeds.clone();
        sorted_speeds.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let mid = sorted_speeds.len() / 2;
        let median_speed = if sorted_speeds.len().is_multiple_of(2) {
            (sorted_speeds[mid - 1] + sorted_speeds[mid]) / 2.0
        } else {
            sorted_speeds[mid]
        };
        let threshold = median_speed * 0.6;

        info!(
            "刷新链接速度分析: 中位数 {:.2} KB/s, 淘汰阈值 {:.2} KB/s",
            median_speed, threshold
        );

        let mut filtered_urls = Vec::new();
        let mut filtered_speeds = Vec::new();

        for (url, speed) in valid_urls.iter().zip(url_speeds.iter()) {
            if *speed >= threshold {
                filtered_urls.push(url.clone());
                filtered_speeds.push(*speed);
            } else {
                debug!("淘汰刷新慢速链接: {:.2} KB/s", speed);
            }
        }

        // 确保至少保留一个链接
        if filtered_urls.is_empty() {
            if let Some((idx, _)) = url_speeds
                .iter()
                .enumerate()
                .max_by(|(_, a), (_, b)| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
            {
                filtered_urls.push(valid_urls[idx].clone());
                filtered_speeds.push(url_speeds[idx]);
                info!(
                    "所有刷新链接被淘汰，保留最快链接: {:.2} KB/s",
                    url_speeds[idx]
                );
            }
        }

        (filtered_urls, filtered_speeds)
    }

    /// 启动定时刷新循环
    ///
    /// 在下载过程中定期刷新 CDN 链接，防止链接过期
    ///
    /// # 参数
    /// * `engine` - 下载引擎（Arc 包装）
    /// * `remote_path` - 远程文件路径
    /// * `total_size` - 文件总大小
    /// * `url_health` - URL 健康管理器
    /// * `download_client` - HTTP 客户端
    /// * `refresh_coordinator` - 刷新协调器（防止并发刷新）
    /// * `cancellation_token` - 取消令牌
    /// * `refresh_interval_minutes` - 刷新间隔（分钟）
    ///
    /// # 返回
    /// tokio task handle
    pub fn start_periodic_refresh(
        engine: Arc<DownloadEngine>,
        remote_path: String,
        total_size: u64,
        url_health: Arc<Mutex<UrlHealthManager>>,
        download_client: Client,
        refresh_coordinator: Arc<RefreshCoordinator>,
        cancellation_token: CancellationToken,
        refresh_interval_minutes: u64,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let interval = Duration::from_secs(refresh_interval_minutes * 60);
            let mut timer = tokio::time::interval(interval);

            // 跳过第一次立即触发
            timer.tick().await;

            info!(
                "⏰ 定时刷新循环已启动: 每 {} 分钟刷新一次",
                refresh_interval_minutes
            );

            loop {
                timer.tick().await;

                if cancellation_token.is_cancelled() {
                    info!("定时刷新循环: 任务已取消，退出");
                    break;
                }

                // 尝试获取刷新锁（使用 force_acquire，因为定时器已保证间隔）
                if let Some(_guard) = refresh_coordinator.force_acquire() {
                    info!("⏰ 定时刷新: 开始刷新下载链接");

                    match engine
                        .refresh_download_links(
                            &remote_path,
                            total_size,
                            &url_health,
                            &download_client,
                        )
                        .await
                    {
                        Ok(count) => {
                            info!("⏰ 定时刷新完成: 新增/更新 {} 个链接", count);
                        }
                        Err(e) => {
                            error!("⏰ 定时刷新失败: {}", e);
                        }
                    }
                } else {
                    debug!("定时刷新: 跳过（另一个刷新正在进行）");
                }
            }

            info!("定时刷新循环已结束");
        })
    }

    /// 启动速度异常检测循环
    ///
    /// 按本任务的单线程平均速度（总速度 / 活跃线程数）判断，而不是全局总速度：
    /// - 全局总速度下，一个任务正常、另一个卡住的情况看不出来，卡住的任务永远不会刷新链接；
    /// - 用单线程平均而非任务总速度，任务尾段剩余分片变少、线程被重新分配时的合法降速不会误判；
    /// - 新任务加入分流带宽导致的降速，由并发变化事件重建基线处理。
    ///
    /// # 参数
    /// * `engine` - 下载引擎（Arc 包装）
    /// * `task_id` - 本任务 ID（只检测本任务）
    /// * `remote_path` - 远程文件路径
    /// * `total_size` - 文件总大小
    /// * `url_health` - URL 健康管理器
    /// * `chunk_scheduler` - 分片调度器（用于获取本任务速度和活跃线程数）
    /// * `download_client` - HTTP 客户端
    /// * `refresh_coordinator` - 刷新协调器（防止并发刷新）
    /// * `cancellation_token` - 取消令牌
    /// * `config` - 速度异常检测配置
    ///
    /// # 返回
    /// tokio task handle
    pub fn start_speed_anomaly_detection(
        engine: Arc<DownloadEngine>,
        task_id: String,
        remote_path: String,
        total_size: u64,
        url_health: Arc<Mutex<UrlHealthManager>>,
        chunk_scheduler: Arc<crate::downloader::ChunkScheduler>,
        download_client: Client,
        refresh_coordinator: Arc<RefreshCoordinator>,
        cancellation_token: CancellationToken,
        config: crate::common::SpeedAnomalyConfig,
        concurrency_rx: broadcast::Receiver<crate::downloader::ConcurrencyChange>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut detector = crate::common::SpeedAnomalyDetector::new(config.clone());
            let check_interval = Duration::from_secs(config.check_interval_secs);
            let mut timer = tokio::time::interval(check_interval);
            // 刷新链接可能耗时超过检查间隔；默认 Burst 会在返回后连发积压的 tick，
            // 每次 check 都给 slow_duration_secs 加一个间隔，几毫秒内就再次达阈值
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Closed 之后置为 None，避免 recv() 立即返回导致 select! 空转
            let mut concurrency_rx = Some(concurrency_rx);

            info!(
                "📈 速度异常检测循环已启动: 检查间隔 {}秒, 基线建立时间 {}秒",
                config.check_interval_secs, config.baseline_establish_secs
            );

            // 本轮循环被什么唤醒
            enum Wakeup {
                /// 到了定时检查点，走正常的速度异常判定
                Timer,
                /// 并发环境变化；`None` 表示事件积压被丢弃，只知道变过、不知道方向
                Concurrency(Option<crate::downloader::ConcurrencyChange>),
            }

            loop {
                // 🔥 同时等待「定时检查」和「并发环境变化」
                //
                // 基线速度是在任务启动 N 秒后一次性采样的，它只对采样当时的并发环境有效：
                // - 任务在竞争中启动 → 基线记的是被压低的值，之后再也不会觉得自己慢
                // - 任务独自启动后别人加入 → 速度合法腰斩会被误判成异常，白刷一次链接
                // 所以任务数一变就必须重建基线。
                let wakeup = tokio::select! {
                    biased;

                    _ = cancellation_token.cancelled() => {
                        debug!("速度异常检测: 任务已取消，退出");
                        break;
                    }

                    result = async {
                        // 分支守卫：通道已关闭时永久挂起，交给其它分支
                        match concurrency_rx.as_mut() {
                            Some(rx) => rx.recv().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        match result {
                            Ok(change) => Wakeup::Concurrency(Some(change)),
                            // 事件积压丢失：并发环境确实变过，方向未知，按最保守的方式处理
                            Err(broadcast::error::RecvError::Lagged(n)) => {
                                warn!("速度异常检测: 并发变化事件积压丢弃 {} 条，按未知方向处理", n);
                                Wakeup::Concurrency(None)
                            }
                            Err(broadcast::error::RecvError::Closed) => {
                                concurrency_rx = None;
                                continue;
                            }
                        }
                    }

                    _ = timer.tick() => Wakeup::Timer,
                };

                if cancellation_token.is_cancelled() {
                    debug!("速度异常检测: 任务已取消，退出");
                    break;
                }

                if let Wakeup::Concurrency(change) = wakeup {
                    detector.reset();
                    info!("📊 并发环境变化 {:?}，速度基线已重置，将重新建立", change);

                    // 任务数减少 = 带宽被释放，但当前链接集合和它们的健康状态都是在
                    // 更拥挤的环境下定下来的（探测被压低、慢链接被淘汰）。
                    // 主动重新拉一批链接，让任务能用上释放出来的带宽 ——
                    // 这正是用户手动「暂停再开始」时发生的事，现在自动做掉。
                    //
                    // 方向未知（事件积压）时也刷一次：可能丢掉的正是一个「减少」事件。
                    // 刷新本身被 RefreshCoordinator 按 min_refresh_interval_secs 节流，
                    // 多刷一次不会造成风暴。
                    if !matches!(
                        change,
                        Some(crate::downloader::ConcurrencyChange::Increased { .. })
                    ) {
                        if let Some(_guard) = refresh_coordinator.try_acquire() {
                            info!("🔄 活跃任务减少，主动刷新下载链接");
                            match engine
                                .refresh_download_links(
                                    &remote_path,
                                    total_size,
                                    &url_health,
                                    &download_client,
                                )
                                .await
                            {
                                Ok(count) => {
                                    info!("🔄 任务数减少触发刷新完成: 新增/更新 {} 个链接", count)
                                }
                                Err(e) => error!("🔄 任务数减少触发刷新失败: {}", e),
                            }
                        } else {
                            debug!("任务数减少: 跳过刷新（另一个刷新正在进行）");
                        }
                    }

                    continue;
                }

                // 按本任务的单线程平均速度判断（原因见函数文档）。
                // 任务不在下载中（暂停 / 已下完等），或没有线程在下载
                // （等待预算许可 / 全局线程 / 分片冷却中）时没有可判断的对象，跳过本轮
                let Some((task_speed, active_threads)) =
                    chunk_scheduler.get_task_speed_and_threads(&task_id).await
                else {
                    continue;
                };
                if active_threads == 0 {
                    continue;
                }
                let per_thread_speed = task_speed / active_threads as u64;

                // 检测异常
                if detector.check(per_thread_speed) {
                    if let Some(_guard) = refresh_coordinator.try_acquire() {
                        info!("⚠️ 任务 {} 速度异常下降，触发链接刷新", task_id);

                        match engine
                            .refresh_download_links(
                                &remote_path,
                                total_size,
                                &url_health,
                                &download_client,
                            )
                            .await
                        {
                            Ok(count) => {
                                info!("📈 速度异常触发刷新完成: 新增/更新 {} 个链接", count);
                            }
                            Err(e) => {
                                error!("📈 速度异常触发刷新失败: {}", e);
                            }
                        }
                    } else {
                        debug!("速度异常检测: 跳过刷新（另一个刷新正在进行）");
                    }
                }
            }

            info!("速度异常检测循环已结束");
        })
    }

    /// 启动线程停滞检测循环
    ///
    /// 核心逻辑：
    /// 1. 每5秒对本任务各下载线程（进行中分片）的实时进度取一次快照
    /// 2. 用前后两次快照的差值算出每个线程的速度，统计低于阈值（默认 10KB/s）的线程数
    /// 3. 当停滞线程比例超过阈值（默认 80%）时，触发链接刷新
    ///    （线程数少于 min_threads 时要求全部停滞，见 `ThreadStagnationDetector::check`）
    ///
    /// 任务暂停 / 已下完时跳过检测；两次快照中都在下载的线程才参与统计。
    ///
    /// # 参数
    /// * `engine` - 下载引擎（Arc 包装）
    /// * `task_id` - 本任务 ID（只检测本任务的线程）
    /// * `remote_path` - 远程文件路径
    /// * `total_size` - 文件总大小
    /// * `url_health` - URL 健康管理器
    /// * `download_client` - HTTP 客户端
    /// * `chunk_scheduler` - 分片调度器（用于获取线程级实时进度）
    /// * `refresh_coordinator` - 刷新协调器（防止并发刷新）
    /// * `cancellation_token` - 取消令牌
    /// * `config` - 线程停滞检测配置
    ///
    /// # 返回
    /// tokio task handle
    pub fn start_stagnation_detection(
        engine: Arc<DownloadEngine>,
        task_id: String,
        remote_path: String,
        total_size: u64,
        url_health: Arc<Mutex<UrlHealthManager>>,
        download_client: Client,
        chunk_scheduler: Arc<crate::downloader::ChunkScheduler>,
        refresh_coordinator: Arc<RefreshCoordinator>,
        cancellation_token: CancellationToken,
        config: crate::common::StagnationConfig,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let detector = crate::common::ThreadStagnationDetector::new(config.clone());
            let check_interval = Duration::from_secs(5); // 每5秒检查一次

            // 启动延迟：等待配置的延迟时间后再开始检测
            // 这样可以避免任务刚启动时因为速度还没上来而误判
            tokio::time::sleep(Duration::from_secs(config.startup_delay_secs)).await;

            // timer 必须在启动延迟之后创建，并且不能用默认的 Burst：
            // 否则睡醒后会立即连发积压的 tick，两次取样只隔几十微秒、几乎没有进度，
            // 线程速度全为 0 → 必然误判停滞；刷新链接耗时超过间隔后同理
            let mut timer = tokio::time::interval(check_interval);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

            info!(
                "🔍 线程停滞检测循环已启动: 停滞阈值 {} KB/s, 停滞比例 {:.0}%, 最小线程数 {}",
                config.near_zero_threshold_kbps,
                config.stagnation_ratio * 100.0,
                config.min_threads
            );

            // 上一次快照（取样时刻, 线程进度）
            let mut previous: Option<(
                std::time::Instant,
                crate::downloader::chunk::ThreadProgressSnapshot,
            )> = None;
            // 连续判定为停滞的窗口数（小样本需要连续两个窗口才确认）
            let mut stagnant_streak: u32 = 0;

            loop {
                timer.tick().await;

                if cancellation_token.is_cancelled() {
                    debug!("线程停滞检测: 任务已取消，退出");
                    break;
                }

                // 任务不在下载中（暂停 / 已下完等）：跳过并丢弃旧快照，恢复后重新建立观测窗口
                let Some(current) = chunk_scheduler.get_task_thread_progress(&task_id).await else {
                    previous = None;
                    stagnant_streak = 0;
                    continue;
                };
                let now = std::time::Instant::now();
                let Some((previous_at, previous_snapshot)) = previous.as_ref() else {
                    previous = Some((now, current));
                    continue;
                };
                // 兜底：取样间隔过短时差值几乎必然为 0，速度不可信，保留旧快照等下一轮
                let elapsed = now.duration_since(*previous_at);
                if elapsed < check_interval / 2 {
                    continue;
                }
                let thread_speeds = crate::downloader::chunk::thread_speeds_between(
                    previous_snapshot,
                    &current,
                    elapsed,
                );
                previous = Some((now, current));

                // 检测停滞
                // 线程数不足 min_threads 时 detector 已要求全部停滞，这里再要求连续两个窗口都停滞，
                // 过滤单次链接级退避 / 慢首包造成的一个窗口的瞬时 0 速
                let stagnant = detector.check(&thread_speeds);
                stagnant_streak = if stagnant { stagnant_streak + 1 } else { 0 };
                let confirmed =
                    stagnant && (thread_speeds.len() >= config.min_threads || stagnant_streak >= 2);
                if confirmed {
                    stagnant_streak = 0;
                    if let Some(_guard) = refresh_coordinator.try_acquire() {
                        info!("⚠️ 任务 {} 线程大面积停滞，触发链接刷新", task_id);

                        match engine
                            .refresh_download_links(
                                &remote_path,
                                total_size,
                                &url_health,
                                &download_client,
                            )
                            .await
                        {
                            Ok(count) => {
                                info!("🔍 线程停滞触发刷新完成: 新增/更新 {} 个链接", count);
                            }
                            Err(e) => {
                                error!("🔍 线程停滞触发刷新失败: {}", e);
                            }
                        }
                    } else {
                        debug!("线程停滞检测: 跳过刷新（另一个刷新正在进行）");
                    }
                }
            }

            info!("线程停滞检测循环已结束");
        })
    }

    /// 格式化文件大小为人类可读格式
    fn format_size(bytes: u64) -> String {
        const KB: u64 = 1024;
        const MB: u64 = 1024 * KB;
        const GB: u64 = 1024 * MB;

        if bytes >= GB {
            format!("{:.2} GB", bytes as f64 / GB as f64)
        } else if bytes >= MB {
            format!("{:.2} MB", bytes as f64 / MB as f64)
        } else if bytes >= KB {
            format!("{:.2} KB", bytes as f64 / KB as f64)
        } else {
            format!("{} B", bytes)
        }
    }

    /// 准备本地文件（预分配空间）
    ///
    /// # 参数
    /// * `path` - 文件路径
    /// * `size` - 文件大小
    /// * `cancellation_token` - 取消令牌
    ///
    /// # 并发安全
    /// 使用 fs_lock 保护"检查取消状态+创建父目录"的原子操作，防止：
    /// 1. 删除文件夹与创建目录的竞态条件
    /// 2. 多个任务重复创建同一目录
    async fn prepare_file(
        &self,
        path: &Path,
        size: u64,
        cancellation_token: &CancellationToken,
    ) -> Result<()> {
        // 🔒 加锁保护：检查取消状态 + 创建父目录
        {
            let _guard = self.fs_lock.lock().await;

            // 检查是否被取消
            if cancellation_token.is_cancelled() {
                debug!("准备文件时发现任务已取消: {:?}", path);
                anyhow::bail!("任务已被取消");
            }

            // 创建父目录
            if let Some(parent) = path.parent() {
                tokio::fs::create_dir_all(parent)
                    .await
                    .context("创建父目录失败")?;
            }

            // 锁在此处自动释放
        }

        let existed = path.exists();
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(path)
            .await
            .context("创建文件失败")?;

        let current_size = file.metadata().await.context("获取文件元数据失败")?.len();
        if current_size != size {
            file.set_len(size).await.context("预分配文件空间失败")?;
        }

        if existed {
            info!(
                "文件准备完成: {:?}, 大小: {} bytes (复用已有文件)",
                path, size
            );
        } else {
            info!("文件准备完成: {:?}, 大小: {} bytes", path, size);
        }
        Ok(())
    }

    /// 接管本任务已收尾到正式路径的加密产物
    ///
    /// 加密任务收尾后正式路径上是本任务下载的密文，解密失败后重试时把它改名回临时路径，
    /// 断点进度随之沿用，不必整份重新下载。仅在调用方确认归属（`output_finalized` 且为
    /// 加密任务）、持 `output_lock` 时调用；文件名不是加密文件名、临时文件已存在或大小不符时
    /// 不动正式路径上的文件。接管失败只告警，回退为常规准备流程（重新下载）。
    async fn reclaim_finalized_output(&self, final_path: &Path, task_id: &str, size: u64) {
        let is_encrypted_name = final_path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(crate::encryption::EncryptionService::is_encrypted_filename);
        if !is_encrypted_name {
            return;
        }

        let temp_path = build_download_temp_path(final_path, task_id);
        let _guard = self.fs_lock.lock().await;
        if regular_file_len(&temp_path).is_some() || regular_file_len(final_path) != Some(size) {
            return;
        }
        match tokio::fs::rename(final_path, &temp_path).await {
            Ok(()) => info!(
                "接管已收尾的加密下载产物以续传: {:?} -> {:?}",
                final_path, temp_path
            ),
            Err(e) => warn!(
                "接管已收尾的加密下载产物失败，将重新下载: {:?}, 错误: {}",
                final_path, e
            ),
        }
    }

    /// 准备任务专属的下载临时文件
    ///
    /// 正式文件 `final_path` 在下载期间绝不改名、截断或删除：新内容只写入
    /// 与目标同目录的任务专属临时文件，校验通过后再由收尾逻辑原子 rename 替换。
    ///
    /// `has_resume_progress` 表示任务带着断点进度进来。返回值第二项为
    /// `output_reused`：临时文件是否沿用了已有数据。为 false 时调用方必须丢弃
    /// 断点进度，否则已完成分片会对应到全新（全零）的文件区域。
    async fn prepare_download_output_path(
        &self,
        final_path: &Path,
        task_id: &str,
        size: u64,
        has_resume_progress: bool,
        cancellation_token: &CancellationToken,
    ) -> Result<(PathBuf, bool)> {
        let temp_path = build_download_temp_path(final_path, task_id);
        let output_reused;

        {
            let _guard = self.fs_lock.lock().await;

            if cancellation_token.is_cancelled() {
                debug!("准备下载输出路径时发现任务已取消: {:?}", final_path);
                anyhow::bail!("任务已被取消");
            }

            // prepare_file 首次创建临时文件时就 set_len(size)，完好的临时文件大小必然等于
            // size；大小不符说明被截断/改动过，沿用断点进度会让已完成分片落在补零区域
            let temp_len = regular_file_len(&temp_path);
            if temp_len == Some(size) {
                output_reused = true;
            } else {
                if let Some(len) = temp_len {
                    warn!(
                        "下载临时文件大小异常（{} bytes，期望 {} bytes），断点进度作废: {:?}",
                        len, size, temp_path
                    );
                }
                let legacy_path = build_legacy_download_temp_path(final_path);
                let legacy_len = regular_file_len(&legacy_path);
                if temp_len.is_none() && has_resume_progress && legacy_len == Some(size) {
                    // 旧版本按 `<目标>.downloading` 命名临时文件；任务带断点进度时
                    // 这份文件承载着它的已下载数据，接管（改名，不复制不删除）以续传。
                    tokio::fs::rename(&legacy_path, &temp_path)
                        .await
                        .context("接管旧版下载临时文件失败")?;
                    warn!(
                        "接管旧版下载临时文件以续传: {:?} -> {:?}",
                        legacy_path, temp_path
                    );
                    output_reused = true;
                } else {
                    if legacy_len.is_some() {
                        // 无法确认归属（可能是旧版本把原文件改名而来），或大小不符无法续传，
                        // 保持原样
                        warn!(
                            "检测到旧版遗留的下载临时文件，无法接管续传，保持不动: {:?}",
                            legacy_path
                        );
                    }
                    output_reused = false;
                }
            }
        }

        self.prepare_file(&temp_path, size, cancellation_token)
            .await
            .context("准备下载输出文件失败")?;

        Ok((temp_path, output_reused))
    }

    /// 校验文件大小
    ///
    /// 如果文件大小不匹配，返回错误，触发链接切换
    async fn verify_file_size(&self, path: &Path, expected_size: u64) -> Result<()> {
        let metadata = tokio::fs::metadata(path)
            .await
            .context("获取文件元数据失败")?;

        let actual_size = metadata.len();

        if actual_size != expected_size {
            anyhow::bail!(
                "文件大小不匹配: 实际 {} bytes, 期望 {} bytes (差异: {} bytes)",
                actual_size,
                expected_size,
                actual_size as i64 - expected_size as i64
            );
        }

        info!("✅ 文件大小校验通过: {} bytes", actual_size);
        Ok(())
    }

    /// 并发下载所有分片
    ///
    /// 使用全局 Semaphore 控制并发，实现优雅的线程分配：
    /// - 单文件下载：可以使用全部可用线程
    /// - 多文件下载：自动平衡分配，不会强制中断已开始的分片
    ///
    /// # 参数
    /// * `client` - 复用的 HTTP 客户端（确保所有分片使用同一个 client）
    /// * `chunk_size` - 分片大小（用于计算超时）
    /// * `total_size` - 文件总大小（用于判断是否大文件，调整延迟）
    /// * `referer` - Referer 头（如果存在），用于 Range 请求避免 403 Forbidden
    /// * `cancellation_token` - 取消令牌（用于中断下载）
    async fn download_chunks(
        &self,
        task: Arc<Mutex<DownloadTask>>,
        chunk_manager: Arc<Mutex<ChunkManager>>,
        speed_calc: Arc<Mutex<SpeedCalculator>>,
        global_semaphore: Arc<Semaphore>,
        client: &Client,
        url_health: Arc<Mutex<UrlHealthManager>>,
        output_path: &Path,
        chunk_size: u64,
        total_size: u64,
        referer: Option<&str>,
        cancellation_token: CancellationToken,
    ) -> Result<()> {
        // 获取所有待下载的分片
        let chunks_to_download: Vec<usize> = {
            let manager = chunk_manager.lock().await;
            (0..manager.chunk_count()).collect()
        };

        // 根据分片大小计算超时时间
        let timeout_secs = Self::calculate_timeout_secs(chunk_size);

        let available_urls_count = {
            let health = url_health.lock().await;
            health.available_count()
        };

        info!(
            "开始并发下载 {} 个分片 (每个分片超时: {}秒, {} 个可用链接)",
            chunks_to_download.len(),
            timeout_secs,
            available_urls_count
        );

        // 创建下载专用的 Cookie
        let bduss = self.get_netdisk_client().bduss().to_string();
        let cookie = format!("BDUSS={}", bduss);

        // 将 Referer 转换为 String（如果存在）
        let referer = referer.map(|s| s.to_string());

        // 使用 JoinSet 管理并发任务，支持统一取消
        let mut join_set: JoinSet<Result<()>> = JoinSet::new();

        for chunk_index in chunks_to_download {
            // 检查任务是否已被取消
            if cancellation_token.is_cancelled() {
                warn!("任务在创建分片任务时被取消，停止创建新的分片任务");
                // 取消所有已创建的任务
                join_set.abort_all();
                break;
            }

            // 🔥 关键：立即 spawn 所有分片任务（真正的并发）
            // - 所有分片任务立即创建，不会因为 semaphore 而阻塞循环
            // - 每个任务在内部等待 permit，实现公平调度
            // - 多任务场景下，不同任务的分片会交替获得 permit，避免单任务霸占线程池
            let global_semaphore = global_semaphore.clone();

            // ⚠️ 关键：使用引用传递 client，所有分片共享同一个 client
            // 这样可以复用 TCP 连接，避免被百度检测为多个独立连接
            let client = client.clone(); // 克隆 Arc，不是创建新 client
            let cookie = cookie.clone();
            let referer = referer.clone(); // 克隆 Referer
            let url_health = url_health.clone();
            let output_path = output_path.to_path_buf();
            let chunk_manager = chunk_manager.clone();
            let speed_calc = speed_calc.clone();
            let task = task.clone();
            let cancellation_token = cancellation_token.clone();

            join_set.spawn(async move {
                // ✅ 在任务内部获取 permit（不会阻塞循环，实现真正的并发启动）
                // - 如果有空闲线程，立即获取并开始下载
                // - 如果线程池满了，在这里等待（不影响其他分片任务的创建）
                // - 当其他分片完成后，会自动释放 permit，这个分片就能继续
                debug!("分片 #{} 等待获取线程资源...", chunk_index);

                let permit = match global_semaphore.acquire_owned().await {
                    Ok(p) => p,
                    Err(_) => {
                        error!(
                            "分片 #{} 获取 semaphore permit 失败（semaphore 可能已关闭）",
                            chunk_index
                        );
                        return Err(anyhow::anyhow!("获取线程池资源失败"));
                    }
                };

                let thread_id = std::thread::current().id();
                let thread_name = std::thread::current()
                    .name()
                    .unwrap_or("unnamed")
                    .to_string();

                info!(
                    "[线程: {}/{}] 分片 #{} 获得线程资源，开始下载",
                    thread_name,
                    format!("{:?}", thread_id),
                    chunk_index
                );

                let result = Self::download_chunk_with_retry(
                    chunk_index,
                    client,
                    &cookie,
                    referer.as_deref(), // 传递 Referer
                    url_health,
                    &output_path,
                    chunk_manager.clone(),
                    speed_calc.clone(),
                    task.clone(),
                    timeout_secs,
                    total_size,
                    cancellation_token,
                    "usize".parse()?,
                    None,          // ws_manager（独立模式不需要）
                    None,          // progress_throttler（独立模式不需要）
                    String::new(), // task_id（独立模式不需要）
                    None,          // folder_progress_tx（独立模式不需要）
                    None,          // backup_notification_tx（独立模式不需要）
                    None,          // slot_touch_throttler（独立模式不需要）
                    3,             // max_retries（独立模式使用默认值）
                    None,          // fallback_mgr（独立模式不需要）
                    None,          // http11_trigger（独立模式不需要）
                    None,          // chunk_progress（独立模式不做停滞检测）
                )
                .await
                // 🔥 独立模式不关心失败分类，解包为 anyhow::Error
                .map_err(|e| e.into_error());

                drop(permit); // 🔥 释放 permit，其他等待的分片可以使用

                info!(
                    "[线程: {}/{}] 分片 #{} 释放线程资源",
                    thread_name,
                    format!("{:?}", thread_id),
                    chunk_index
                );

                result
            });
        }

        // 等待所有分片完成，使用 JoinSet 支持统一取消
        let mut first_error: Option<anyhow::Error> = None;

        while let Some(result) = join_set.join_next().await {
            // 检查任务是否被取消
            if cancellation_token.is_cancelled() {
                warn!("任务在下载过程中被取消，取消所有剩余分片任务");
                join_set.abort_all();
                anyhow::bail!("任务已被取消");
            }

            match result {
                Ok(Ok(_)) => {} // 分片下载成功
                Ok(Err(e)) => {
                    if cancellation_token.is_cancelled() {
                        warn!("分片下载因任务取消而失败");
                        join_set.abort_all();
                        anyhow::bail!("任务已被取消");
                    }
                    // 记录首个错误，但不 abort 其他分片，让它们继续完成
                    error!("分片下载失败（其他分片继续）: {}", e);
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                }
                Err(e) => {
                    if e.is_cancelled() {
                        debug!("分片任务被取消");
                        continue;
                    }
                    // JoinError（panic）是严重问题，仍然 abort
                    error!("分片任务异常: {}", e);
                    join_set.abort_all();
                    anyhow::bail!("分片任务异常: {}", e);
                }
            }
        }

        // 检查任务是否在下载过程中被取消
        if cancellation_token.is_cancelled() {
            warn!("任务在下载过程中被取消");
            anyhow::bail!("任务已被取消");
        }

        // 验证所有分片是否完成
        let manager = chunk_manager.lock().await;
        if !manager.is_completed() {
            // 优先返回实际的分片错误信息，而非泛化的"部分分片下载失败"
            if let Some(e) = first_error {
                return Err(e);
            }
            anyhow::bail!("部分分片下载失败");
        }

        Ok(())
    }

    /// 下载单个分片（带重试和智能链接切换）
    ///
    /// # 功能
    /// - 使用轮询策略选择初始下载链接
    /// - 下载失败时自动切换到其他可用链接
    /// - 记录链接失败次数，失败过多时自动剔除
    /// - 成功下载后记录链接成功，给链接"恢复"的机会
    ///
    /// # 参数
    /// * `chunk_index` - 分片索引
    /// * `client` - HTTP 客户端
    /// * `cookie` - Cookie 字符串
    /// * `referer` - Referer 头（如果存在），用于 Range 请求避免 403 Forbidden
    /// * `url_health` - URL 健康管理器，用于动态管理可用链接
    /// * `output_path` - 输出文件路径
    /// * `chunk_manager` - 分片管理器
    /// * `speed_calc` - 速度计算器
    /// * `task` - 下载任务
    /// * `chunk_size` - 分片大小（用于动态计算超时）
    /// * `total_size` - 文件总大小（用于探测恢复链接）
    /// * `cancellation_token` - 取消令牌（用于中断下载）
    /// * `chunk_thread_id` - 分片线程ID（用于日志）
    /// * `ws_manager` - WebSocket 管理器（可选，用于发布进度事件）
    /// * `progress_throttler` - 进度节流器（可选，200ms 间隔）
    /// * `task_id` - 任务 ID（用于进度事件）
    /// * `folder_progress_tx` - 文件夹进度通知发送器（可选，仅文件夹子任务需要）
    /// * `backup_notification_tx` - 备份任务统一通知发送器（可选，仅备份任务需要）
    #[allow(clippy::too_many_arguments)]
    pub async fn download_chunk_with_retry(
        chunk_index: usize,
        client: Client,
        cookie: &str,
        referer: Option<&str>,
        url_health: Arc<Mutex<UrlHealthManager>>,
        output_path: &Path,
        chunk_manager: Arc<Mutex<ChunkManager>>,
        speed_calc: Arc<Mutex<SpeedCalculator>>,
        task: Arc<Mutex<DownloadTask>>,
        chunk_size: u64,
        total_size: u64,
        cancellation_token: CancellationToken,
        chunk_thread_id: usize,
        ws_manager: Option<Arc<WebSocketManager>>,
        progress_throttler: Option<Arc<ProgressThrottler>>,
        task_id: String,
        folder_progress_tx: Option<mpsc::UnboundedSender<String>>,
        backup_notification_tx: Option<mpsc::UnboundedSender<BackupTransferNotification>>,
        slot_touch_throttler: Option<Arc<crate::task_slot_pool::SlotTouchThrottler>>,
        max_retries: u32,
        fallback_mgr: Option<Arc<crate::common::ProxyFallbackManager>>,
        // 🔥 HTTP/2 降级触发器（由 scheduler 传入；接收 H2DowngradeSignal）
        // 调用方需在本轮尝试收到任意字节时发送 DataReceived；在本轮尝试零字节结束时发送
        // ZeroFailureFrameError（任意失败原因都计数，不要求是 frame error；变体名是历史命名兼容）。
        // 累计阈值由 DownloadEngine 内部维护。
        http11_trigger: Option<H2DowngradeTrigger>,
        // 🔥 线程级实时进度（scheduler 传入，供线程级停滞检测使用；独立模式为 None）
        chunk_progress: Option<Arc<crate::downloader::ChunkProgressTracker>>,
    ) -> std::result::Result<(), ChunkDownloadFailure> {
        // 整个重试循环期间都算同一个下载线程：守卫在函数返回（任意路径）时注销
        let _chunk_progress_guard = chunk_progress.as_ref().map(|t| t.track(chunk_index));
        // 记录尝试过的链接（避免在同一次重试循环中重复尝试同一个链接）
        let mut tried_urls = std::collections::HashSet::new();
        let mut retries = 0;
        // 🔥 同一条链接上「有数据但几乎没进展」的续传次数（issue #156）
        //
        // 「部分数据」分支不递增 retries、也不换链接，这在断流后能接着下是对的；
        // 但百度 CDN 抽风时每次只吐几 KB 就断，净进展逼近 0，分片会以 500ms 一轮的
        // 节奏永远黏在同一条坏链接上磨（用户观感 = 卡死，且 retries 永远到不了上限）。
        // 这里按「净进展是否达标」计数：达标就清零（正常续传不受影响），
        // 连续 MAX_UNPRODUCTIVE_PARTIAL_RESUMES 次不达标就强制换链接。
        let mut unproductive_partial_resumes: u32 = 0;
        #[allow(unused_assignments)]
        let mut last_error = None;

        loop {
            // 检查任务是否已被取消
            //
            // 🔥 R25: 取消/暂停归类为 Cancelled，**不**归为 Fatal
            //
            // 历史归 Fatal 会让 scheduler 把任务计入 deferred + 失败计数累加，
            // 更严重的是：在循环 Err(e) 分支里若 bytes_this_attempt==0，曾经
            // 的 Fatal 路径会触发 ZeroFailureFrameError 累计，连续 3 次后把
            // **全局 HTTP/2 client 降级到 HTTP/1.1 600 秒**——纯属用户手动暂停
            // 误伤其它任务的吞吐。Cancelled 变体让 scheduler 显式短路。
            if cancellation_token.is_cancelled() {
                warn!(
                    "[分片线程{}] 分片 #{} 下载被取消",
                    chunk_thread_id, chunk_index
                );
                return Err(ChunkDownloadFailure::Cancelled);
            }

            // 检查是否还有可用链接
            let (available_count, current_url, timeout_secs) = {
                let health = url_health.lock().await;
                let count = health.available_count();
                if count == 0 {
                    // 🔥 所有链接全挂 → Fatal（scheduler 将 mark_deferred 等其他活跃分片）
                    return Err(ChunkDownloadFailure::Fatal(anyhow::anyhow!(
                        "所有下载链接都不可用"
                    )));
                }

                // 🔧 Warm 模式集成：
                // 当可用链接<5时，每10个分片给warm链接分配1个
                // 这样warm链接可以在真实下载中自我恢复
                let use_warm = count < 5 && chunk_index.is_multiple_of(10);

                let url = if use_warm {
                    // 尝试获取 warm 链接
                    if let Some(warm_url) = health.get_warm_url() {
                        info!(
                            "[分片线程{}] 🌡️ Warm模式：分片 #{} 使用被禁用链接进行低负载探测",
                            chunk_thread_id, chunk_index
                        );
                        warm_url.clone()
                    } else {
                        // 没有 warm 链接，使用加权选择
                        health
                            .get_url_hybrid(chunk_index)
                            .or_else(|| {
                                let url_index = chunk_index % count;
                                health.get_url(url_index).cloned()
                            })
                            .ok_or_else(|| anyhow::anyhow!("无法获取 URL"))?
                    }
                } else {
                    // 🔥 动态加权 URL 选择策略：
                    // 1. 首次尝试：使用 get_url_hybrid() 加权选择（高速链接获得更多分片）
                    // 2. 重试时：尝试下一个未尝试过的链接
                    if retries == 0 {
                        // 🔥 使用加权选择，兜底使用简单轮询
                        health
                            .get_url_hybrid(chunk_index)
                            .or_else(|| {
                                let url_index = chunk_index % count;
                                health.get_url(url_index).cloned()
                            })
                            .ok_or_else(|| anyhow::anyhow!("无法获取 URL"))?
                    } else {
                        // 重试时，找到一个还没尝试过的链接
                        let mut found_url: Option<String> = None;
                        for i in 0..count {
                            let index = (chunk_index + i) % count;
                            if let Some(url) = health.get_url(index) {
                                if !tried_urls.contains(url.as_str()) {
                                    found_url = Some(url.clone());
                                    break;
                                }
                            }
                        }
                        found_url.ok_or_else(|| anyhow::anyhow!("无法获取 URL"))?
                    }
                };

                // 🔥 动态计算超时时间（基于 EWMA 速度和分片大小）
                let timeout = health.calculate_timeout(&url, chunk_size);

                (count, url, timeout)
            };

            // 记录该链接已尝试
            tried_urls.insert(current_url.clone());

            debug!(
                "[分片线程{}] 分片 #{} 使用链接: {} (可用链接数: {}, 重试次数: {}, 超时: {}s)",
                chunk_thread_id, chunk_index, current_url, available_count, retries, timeout_secs
            );

            // 获取分片信息（含已下载偏移，支持分片内断点续传）
            let mut chunk = {
                let manager = chunk_manager.lock().await;
                manager.chunks()[chunk_index].clone()
            };
            let bytes_before = chunk.bytes_downloaded;

            // 创建进度回调闭包（实时更新任务进度和速度，发布带节流的进度事件）
            let task_clone = task.clone();
            let speed_calc_clone = speed_calc.clone();
            let ws_manager_clone = ws_manager.clone();
            let throttler_clone = progress_throttler.clone();
            let task_id_clone = task_id.clone();
            let total_size_clone = total_size;
            let folder_progress_tx_clone = folder_progress_tx.clone();
            let backup_notification_tx_clone = backup_notification_tx.clone();
            // 🔥 使用任务级共享槽位刷新节流器（由调用方传入，所有分片共享同一实例）
            let slot_touch_throttler_clone = slot_touch_throttler.clone();
            let chunk_progress_clone = chunk_progress.clone();
            let progress_callback = move |bytes: u64| {
                if let Some(ref tracker) = chunk_progress_clone {
                    tracker.add(chunk_index, bytes);
                }
                // 使用 tokio::task::block_in_place 在同步闭包中执行异步操作
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(async {
                        // 更新任务已下载大小，并获取 group_id 和 is_backup
                        // 🔥 同时取出 owner_uid
                        let (downloaded_size, speed, group_id, is_backup, owner_uid_raw) = {
                            let mut t = task_clone.lock().await;
                            // 🔥 修复：限制 downloaded_size 不超过 total_size，防止断点续传时重复累加
                            let new_size = t.downloaded_size.saturating_add(bytes);
                            t.downloaded_size = std::cmp::min(new_size, t.total_size);
                            let downloaded = t.downloaded_size;

                            // 更新速度计算器
                            let mut calc = speed_calc_clone.lock().await;
                            calc.add_sample(bytes);
                            t.speed = calc.speed();

                            (
                                downloaded,
                                t.speed,
                                t.group_id.clone(),
                                t.is_backup,
                                t.owner_uid.raw(),
                            )
                        };

                        // 🔧 克隆一个临时变量用于 send
                        let group_id_for_ws = group_id.clone();

                        // 🔥 刷新槽位时间戳（带节流，防止槽位超时释放）
                        if let Some(ref throttler) = slot_touch_throttler_clone {
                            throttler.try_touch().await;
                        }
                        // 🔥 发布带节流的进度事件（每 200ms 最多发布一次）
                        if let Some(ref ws) = ws_manager_clone {
                            let should_emit = throttler_clone
                                .as_ref()
                                .map(|t| t.should_emit())
                                .unwrap_or(true);

                            if should_emit {
                                let progress = if total_size_clone > 0 {
                                    (downloaded_size as f64 / total_size_clone as f64) * 100.0
                                } else {
                                    0.0
                                };

                                // 🔥 如果是文件夹子任务（有 group_id），发送到 download:folder:{group_id} 订阅
                                if !is_backup {
                                    ws.send_if_subscribed(
                                        TaskEvent::Download(DownloadEvent::Progress {
                                            task_id: task_id_clone.clone(),
                                            downloaded_size,
                                            total_size: total_size_clone,
                                            speed,
                                            progress,
                                            group_id: group_id.clone(),
                                            is_backup,

                                            owner_uid: Some(owner_uid_raw),
                                        }),
                                        group_id_for_ws,
                                    );
                                }

                                // 🔥 如果是文件夹子任务，通知文件夹管理器发送聚合进度
                                if let Some(ref group_id) = group_id {
                                    if let Some(ref tx) = folder_progress_tx_clone {
                                        let _ = tx.send(group_id.clone());
                                    }
                                }

                                // 🔥 如果是备份任务，发送进度通知到 AutoBackupManager
                                if is_backup {
                                    if let Some(ref tx) = backup_notification_tx_clone {
                                        let notification = BackupTransferNotification::Progress {
                                            task_id: task_id_clone.clone(),
                                            task_type: TransferTaskType::Download,
                                            transferred_bytes: downloaded_size,
                                            total_bytes: total_size_clone,
                                        };
                                        let _ = tx.send(notification);
                                    }
                                }
                            }
                        }
                    })
                });
            };

            // 记录下载开始时间（用于计算速度）
            let download_start = std::time::Instant::now();

            // 尝试下载
            // 读取超时：取连接超时的一半，钳位范围按分片大小自适应
            // timeout_secs（30-180s）是整个分片的连接+传输超时，
            // 但 read_timeout 针对的是"单次 stream.next() 零字节到达"的场景，
            // 不需要那么长，否则挂起的 CDN 连接要等很久才能被发现。
            //
            // 🔥 海量小文件场景优化：
            //   单分片 < 1MB（典型小文件场景）使用更激进的 [5, 20]s 区间，
            //   单分片 < 8MB（中等分片）使用 [15, 45]s，其他保持 [30, 90]s。
            //   这样 CDN 卡死时小文件能在数秒内切换到下一条链接，
            //   而不是占着 task slot 等 30~90s。
            let read_timeout = if chunk_size < 1024 * 1024 {
                (timeout_secs / 2).clamp(5, 20)
            } else if chunk_size < 8 * 1024 * 1024 {
                (timeout_secs / 2).clamp(15, 45)
            } else {
                (timeout_secs / 2).clamp(30, 90)
            };

            match chunk
                .download(
                    &client,
                    cookie,
                    referer,
                    &current_url,
                    output_path,
                    timeout_secs,
                    chunk_thread_id,
                    read_timeout,
                    &cancellation_token,
                    progress_callback,
                )
                .await
            {
                Ok(bytes_downloaded) => {
                    // ✅ 下载成功

                    // 计算下载耗时
                    let duration_ms = download_start.elapsed().as_millis() as u64;

                    // 记录分片速度（动态权重调整,使用score机制）
                    {
                        let health = url_health.lock().await;

                        // 记录分片速度，可能触发链接降权或恢复
                        let speed =
                            health.record_chunk_speed(&current_url, bytes_downloaded, duration_ms);
                        debug!(
                            "[分片线程{}] 分片 #{} 速度: {:.2} KB/s (耗时 {}ms)",
                            chunk_thread_id, chunk_index, speed, duration_ms
                        );
                    }

                    // 更新分片状态
                    {
                        let mut manager = chunk_manager.lock().await;
                        manager.mark_completed(chunk_index);
                    }

                    // 注意：进度和速度已经在 progress_callback 中实时更新，无需再次更新

                    // 🔥 代理回退：下载成功时记录成功（仅在使用代理且未回退时）
                    if let Some(ref mgr) = fallback_mgr {
                        if !mgr.is_fallen_back() {
                            mgr.record_success();
                        }
                    }

                    // 🔥 任意分片下载成功 → 视为链接稳定，重置 HTTP/2 零字节计数
                    if let Some(ref trigger) = http11_trigger {
                        trigger(H2DowngradeSignal::DataReceived);
                    }

                    info!(
                        "[分片线程{}] ✓ 分片 #{} 下载成功",
                        chunk_thread_id, chunk_index
                    );
                    return Ok(());
                }
                Err(e) => {
                    // ❌ 下载失败

                    // 🔥 分片内断点续传：检查本次是否有部分数据写入
                    // 🔥 必须用 saturating_sub：chunk.download() 的续传安全校验
                    //    （见 ChunkData::download，目标文件缺失/长度不足时）会把
                    //    self.bytes_downloaded 重置为 0，本轮结束后可能**小于** bytes_before。
                    //    裸减法在 release（overflow-checks 默认关闭）下会回绕成天文数字，
                    //    让一次**零字节失败**被误判成"下到了部分数据"，进而既不计重试也不
                    //    换链接，还会从分片头重下已下过的区间——issue #156 的流量黑洞。
                    let bytes_this_attempt = chunk.bytes_downloaded.saturating_sub(bytes_before);

                    // 🔥 将本轮进度同步回 ChunkManager（下次循环 clone 时可继承）
                    //
                    //    条件必须是 `!=` 而不是 `> 0`：download() 的续传安全校验会把
                    //    chunk.bytes_downloaded 重置为 0，本轮结束值可能**小于** bytes_before。
                    //    这种"进度回退"同样必须写回，否则下一轮从 manager clone 到的还是那个
                    //    过大的旧偏移，resume_start 再次超过文件真实长度 → 再次重置 → 本轮下
                    //    的字节全部作废，分片会一直从头重下直到 max_retries 耗尽。
                    //    （改用 saturating_sub 之前，回绕出的天文数字歪打正着满足了 `> 0`。）
                    if chunk.bytes_downloaded != bytes_before {
                        let mut manager = chunk_manager.lock().await;
                        manager.update_bytes_downloaded(chunk_index, chunk.bytes_downloaded);
                    }

                    // 🔥 R25: 取消/暂停优先短路——必须在任何 H2 降级触发 / 代理回退记录
                    //         / 重试归类之前判定，否则手动暂停的零字节失败会被误算成
                    //         "服务端故障"，触发：
                    //           - H2DowngradeSignal::ZeroFailureFrameError 累计
                    //             → 连续 3 次后把**全局 HTTP/2 client 降级到 HTTP/1.1 600 秒**
                    //             → 暂停操作误伤其它正在下载的任务
                    //           - 代理 fallback_mgr.record_failure() 累计
                    //             → 暂停操作可能错误地把代理判成不可用
                    //
                    //         判定逻辑：用户暂停后，cancellation_token 已翻 cancelled，
                    //         chunk.download() 会通过 `tokio::select! cancelled() => bail!`
                    //         返回错误（错误内容为"分片 #{} 下载被取消"）。这里捕获
                    //         所有"token 已 cancelled 状态下的 Err"，分类为 Cancelled
                    //         立即返回，跳过所有副作用。
                    //
                    //         note: bytes_this_attempt 已在上面同步给 ChunkManager（断点续传），
                    //         这部分进度对恢复路径有用，不丢弃。
                    if cancellation_token.is_cancelled() {
                        info!(
                            "[分片线程{}] 分片 #{} 失败时检测到 cancellation_token 已取消，\
                             分类为 Cancelled 短路返回（本次 {} bytes，错误: {}）",
                            chunk_thread_id, chunk_index, bytes_this_attempt, e
                        );
                        return Err(ChunkDownloadFailure::Cancelled);
                    }

                    // 🔥 代理回退：下载失败时检测是否为代理/连接错误
                    if let Some(ref mgr) = fallback_mgr {
                        if !mgr.is_fallen_back()
                            && crate::common::proxy_fallback::is_proxy_or_connection_error(&e)
                        {
                            let should_fallback = mgr.record_failure();
                            if should_fallback {
                                // 检查 allow_fallback 配置
                                let allow = mgr
                                    .user_proxy_config()
                                    .await
                                    .map(|c| c.allow_fallback)
                                    .unwrap_or(true);
                                if allow {
                                    warn!(
                                        "[分片线程{}] ⚠ 代理连续失败达到阈值，触发回退到直连",
                                        chunk_thread_id
                                    );
                                    // 执行完整回退流程：标记状态 + 热更新 + 启动探测任务
                                    mgr.execute_fallback().await;
                                } else {
                                    info!(
                                            "[分片线程{}] 代理失败达到阈值但 allow_fallback=false，不执行回退",
                                            chunk_thread_id
                                        );
                                }
                            }
                        }
                    }

                    // 🔥 HTTP/1.1 降级触发：按"连续 N 次零字节失败"累计（N=HTTP2_ZERO_FAILURE_THRESHOLD）
                    //
                    // 语义（与设计方案一致）：只要本次尝试零字节失败 → 计入 HTTP/2 可能故障累计。
                    // 任何零字节类失败都算，包括但不限于：
                    //   - HTTP/2 frame error（GOAWAY、PROTOCOL_ERROR、INTERNAL_ERROR 等）
                    //   - 连接建立失败 / SSL 握手失败（客户端视角也等价于"协议不可用"）
                    //   - 服务端未开始发送字节即断流
                    //   - 无可用 URL / 所有链接失败前最后一跳的零字节错误
                    // 只有"本次真的收到字节"才视为 HTTP/2 链接正常，重置计数（DataReceived）。
                    // H/2 frame error 仍单独标记日志，方便诊断，但不作为门槛条件。
                    let is_h2_frame_err = is_http2_frame_error(&e);
                    if let Some(ref trigger) = http11_trigger {
                        if bytes_this_attempt > 0 {
                            trigger(H2DowngradeSignal::DataReceived);
                        } else {
                            if is_h2_frame_err {
                                warn!(
                                    "[分片线程{}] ⚠ 分片 #{} 零字节 + HTTP/2 frame error: {}",
                                    chunk_thread_id, chunk_index, e
                                );
                            } else {
                                debug!(
                                    "[分片线程{}] 分片 #{} 零字节失败（非 frame error），计入 HTTP/1.1 降级累计: {}",
                                    chunk_thread_id, chunk_index, e
                                );
                            }
                            trigger(H2DowngradeSignal::ZeroFailureFrameError);
                        }
                    }

                    // 🔥 判断错误类型供后续分类用
                    let is_throttled = is_server_throttled_error(&e);
                    let is_permanent = is_permanent_http_error(&e);

                    // 🔥 该链接对本文件永久拒绝（403/404/410）→ 立刻打入冷却，让链接选择器跳过它，
                    //    不要继续在坏节点上轮询。复用探测失败那套指数退避冷却（10s→40s）。
                    if is_permanent {
                        warn!(
                            "[分片线程{}] 分片 #{} 链接返回永久性错误，冷却该链接: {} ({})",
                            chunk_thread_id, chunk_index, current_url, e
                        );
                        url_health.lock().await.handle_probe_failure(&current_url);
                    }

                    last_error = Some(e);

                    // 🔥 分片内断点续传：区分"有数据"和"零数据"两种失败
                    // 🔥 本轮净进展是否达标，决定"部分数据"续传的额度（issue #156）
                    //
                    //    阈值要跟"本轮开始时分片还剩多少"取小：分片尾部（剩余不足 256KB）
                    //    或本身就小于 256KB 的分片，任何一次尝试都不可能达标，否则整条尾巴
                    //    会被一路算成"没进展"，把一个马上就下完的分片强行判死。
                    let progress_threshold = PARTIAL_RESUME_PROGRESS_THRESHOLD
                        .min(chunk.size().saturating_sub(bytes_before));
                    if bytes_this_attempt >= progress_threshold {
                        unproductive_partial_resumes = 0;
                    } else if bytes_this_attempt > 0 {
                        unproductive_partial_resumes += 1;
                    }

                    if bytes_this_attempt > 0
                        && unproductive_partial_resumes < MAX_UNPRODUCTIVE_PARTIAL_RESUMES
                    {
                        // ✅ 有部分数据：链接本身可用，只是被限速/断流
                        // 不递增 retries，不切换链接，从断点继续
                        // tried_urls 中已有当前 URL，需要移除以允许复用
                        tried_urls.remove(&current_url);

                        info!(
                            "[分片线程{}] 🔄 分片 #{} 部分下载成功 (本次 {} bytes，累计 {}/{} bytes)，从断点续传",
                            chunk_thread_id,
                            chunk_index,
                            bytes_this_attempt,
                            chunk.bytes_downloaded,
                            chunk.size(),
                        );

                        // 短暂延迟后重试（限速账号需要间隔，避免立刻被再次断流）
                        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
                    } else {
                        // 🔥 走到这里有两种情况：
                        //   a. 零数据失败（连接本身有问题）
                        //   b. 有数据但连续 MAX_UNPRODUCTIVE_PARTIAL_RESUMES 轮净进展都不达标
                        //      —— 这条链接实际已经废了，继续黏着它只会白烧时间和流量
                        // 两种都递增 retries 并保留 tried_urls（下一轮会挑一条没试过的链接）。
                        // 走到这里一定会换链接，计数器必须清零：它统计的是
                        // 「同一条链接上」的连续无进展轮数，跨链接累加会让下一条
                        // 好链接继承上一条坏链接的欠账、被提前判死。
                        if bytes_this_attempt > 0 {
                            warn!(
                                "[分片线程{}] ⚠ 分片 #{} 在同一链接上连续 {} 轮续传都几乎没有进展\
                                 (本次 {} bytes，累计 {}/{} bytes)，强制切换链接",
                                chunk_thread_id,
                                chunk_index,
                                unproductive_partial_resumes,
                                bytes_this_attempt,
                                chunk.bytes_downloaded,
                                chunk.size(),
                            );
                        }
                        unproductive_partial_resumes = 0;

                        retries += 1;

                        // 检查是否达到重试次数上限，或所有链接都已尝试过
                        if retries >= max_retries || tried_urls.len() >= available_count {
                            error!(
                                "[分片线程{}] ✗ 分片 #{} 下载失败，已尝试 {} 个链接，重试 {} 次",
                                chunk_thread_id,
                                chunk_index,
                                tried_urls.len(),
                                retries
                            );
                            let err = last_error.unwrap_or_else(|| {
                                anyhow::anyhow!("分片 #{} 下载失败", chunk_index)
                            });
                            // 🔥 根据错误类型返回精细化失败分类
                            let failure = if is_throttled {
                                ChunkDownloadFailure::ServerThrottled(err)
                            } else if is_permanent || tried_urls.len() >= available_count {
                                // 🔥 永久性 HTTP 错误（403/404/410）直接判 Fatal：此前只按「链接是否用尽」
                                //    分类，403 在链接没用尽时会被判 Transient，然后以 100ms 退避反复轰炸坏链接
                                // 所有链接都试过 → Fatal（scheduler mark_deferred）
                                ChunkDownloadFailure::Fatal(err)
                            } else {
                                // 达到 max_retries 但还有未试链接 → Transient（可能只是本轮倒霉）
                                ChunkDownloadFailure::Transient(err)
                            };
                            return Err(failure);
                        }

                        warn!(
                            "[分片线程{}] ⚠ 分片 #{} 下载失败（零数据或无进展），切换链接重试 (已尝试 {}/{} 个链接，重试 {}/{}): {:?}",
                            chunk_thread_id,
                            chunk_index,
                            tried_urls.len(),
                            available_count,
                            retries,
                            max_retries,
                            last_error
                        );

                        // 🔥 使用指数退避延迟重试（100ms → 200ms → 400ms → ...）
                        let backoff_ms = calculate_backoff_delay(retries);
                        debug!(
                            "[分片线程{}] ⏳ 分片 #{} 等待 {}ms 后重试",
                            chunk_thread_id, chunk_index, backoff_ms
                        );
                        tokio::time::sleep(tokio::time::Duration::from_millis(backoff_ms)).await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::UserAuth;

    fn create_mock_user_auth() -> UserAuth {
        UserAuth {
            uid: 123456789,
            username: "test_user".to_string(),
            nickname: Some("测试用户".to_string()),
            avatar_url: Some("https://example.com/avatar.jpg".to_string()),
            vip_type: Some(2), // SVIP
            vip_level: None,
            total_space: Some(2 * 1024 * 1024 * 1024 * 1024), // 2TB
            used_space: Some(500 * 1024 * 1024 * 1024),       // 500GB
            bduss: "mock_bduss".to_string(),
            stoken: Some("mock_stoken".to_string()),
            ptoken: Some("mock_ptoken".to_string()),
            baiduid: Some("mock_baiduid".to_string()),
            passid: Some("mock_passid".to_string()),
            cookies: Some("BDUSS=mock_bduss".to_string()),
            panpsc: Some("mock_panpsc".to_string()),
            csrf_token: Some("mock_csrf".to_string()),
            bdstoken: Some("mock_bdstoken".to_string()),
            login_time: 0,
            last_warmup_at: None,
            custom_config: Default::default(),
        }
    }

    #[test]
    fn test_engine_creation() {
        let user_auth = create_mock_user_auth();
        let engine = DownloadEngine::new(user_auth);
        assert_eq!(engine.vip_type as u32, 2); // SVIP
    }

    /// 同一个 CDN 节点重新签名后必须被认成同一条链接
    ///
    /// 两条 URL 取自 2026-08-21 的真实日志：主机 / 路径 / `to` 相同，
    /// 只有 sign、r、time 这些签名参数不同。
    #[test]
    fn test_stable_url_identity_ignores_volatile_signature() {
        let before = "https://allall02.baidupcs.com/file/22218b433sf8a61cc01c7ed397655b54?bkt=en-4d16&fid=3745347292-250528-95798568691574&time=1787277053&sign=FDTAXUbGERQlBHSKfWaqi-AAA&to=80&size=12757764231&r=968065036&dp-logid=111";
        let after = "https://allall02.baidupcs.com/file/22218b433sf8a61cc01c7ed397655b54?bkt=en-4d16&fid=3745347292-250528-95798568691574&time=1787299999&sign=FDTAXUbGERQlBHSKfWaqi-ZZZ&to=80&size=12757764231&r=123456789&dp-logid=222";

        assert_eq!(
            UrlHealthManager::stable_url_identity(before),
            UrlHealthManager::stable_url_identity(after),
            "同一节点换签名后应识别为同一条链接"
        );

        // http / https 同一节点
        let http_variant = after.replacen("https://", "http://", 1);
        assert_eq!(
            UrlHealthManager::stable_url_identity(after),
            UrlHealthManager::stable_url_identity(&http_variant)
        );

        // 同一主机但 to（节点编号）不同 → 不同链接
        let other_node = after.replace("&to=80&", "&to=145&");
        assert_ne!(
            UrlHealthManager::stable_url_identity(after),
            UrlHealthManager::stable_url_identity(&other_node),
            "同主机不同 to 是不同节点，不能合并"
        );

        // 不同主机 → 不同链接
        let other_host = after.replacen("allall02", "allall06", 1);
        assert_ne!(
            UrlHealthManager::stable_url_identity(after),
            UrlHealthManager::stable_url_identity(&other_host)
        );
    }

    /// 刷新拿到重新签名的 URL 时，链接池不应膨胀，健康状态要跟着走
    #[test]
    fn test_refresh_reuses_node_instead_of_growing_pool() {
        let url_v1 = "https://allall02.baidupcs.com/file/abc?to=80&sign=AAA&r=1".to_string();
        let health = UrlHealthManager::new(vec![url_v1.clone()], vec![150.0]);
        assert_eq!(health.available_count(), 1);

        // 该节点已经跑出真实速度和评分
        health.url_avg_speeds.insert(url_v1.clone(), 6800.0);
        health.url_scores.insert(url_v1.clone(), 91);
        health.url_sample_counts.insert(url_v1.clone(), 42);

        // 刷新拿回同一节点的新签名
        let url_v2 = "https://allall02.baidupcs.com/file/abc?to=80&sign=ZZZ&r=2".to_string();
        health.add_refreshed_urls(vec![url_v2.clone()], vec![160.0]);

        // 池子不膨胀
        assert_eq!(
            health.available_count(),
            1,
            "同一节点换签名不应新增一条链接"
        );
        // 旧签名彻底退休
        assert!(!health.weights.contains_key(&url_v1));
        assert!(!health.url_scores.contains_key(&url_v1));
        // 新签名接手，健康状态继承
        assert_eq!(*health.url_scores.get(&url_v2).unwrap(), 91);
        assert_eq!(*health.url_avg_speeds.get(&url_v2).unwrap(), 6800.0);
        assert_eq!(*health.url_sample_counts.get(&url_v2).unwrap(), 42);
        // 选链只会给出新签名
        assert_eq!(health.get_url_hybrid(0).unwrap(), url_v2);

        // 已退休的旧签名上还有分片跑完 → 不能把它复活成僵尸条目
        health.record_chunk_speed(&url_v1, 5 * 1024 * 1024, 800);
        assert!(!health.weights.contains_key(&url_v1));
        assert!(!health.url_scores.contains_key(&url_v1));
        assert_eq!(health.available_count(), 1);

        // 真正的新节点才会让池子变大
        health.add_refreshed_urls(
            vec!["https://allall06.baidupcs.com/file/abc?to=145&sign=QQQ".to_string()],
            vec![200.0],
        );
        assert_eq!(health.available_count(), 2);
    }

    /// available_count 不能把刷新加入的链接重复计数
    ///
    /// 回归用例：实测 5 条原始 + 5 条刷新被报成 15（正确值 10）。
    #[test]
    fn test_available_count_does_not_double_count_refreshed() {
        let originals: Vec<String> = (0..5)
            .map(|i| format!("https://cdn{i}.baidupcs.com/file/abc?to={i}"))
            .collect();
        let health = UrlHealthManager::new(originals, vec![150.0; 5]);
        assert_eq!(health.available_count(), 5);

        let refreshed: Vec<String> = (10..15)
            .map(|i| format!("https://cdn{i}.baidupcs.com/file/abc?to={i}"))
            .collect();
        health.add_refreshed_urls(refreshed, vec![150.0; 5]);

        assert_eq!(health.available_count(), 10, "刷新加入的链接被重复计数了");
    }

    /// 同一时刻在跑的十几个分片必须散到不同链接上
    ///
    /// 回归用例：旧实现 `position = chunk_index % total_weight` 把分片序号当权重坐标用，
    /// EWMA 预热后单条链接权重就有几千，而并发分片的 chunk_index 只差几十 —— 十几个分片
    /// 会全部落到同一条链接，任务所有连接压在一个 CDN 节点上。
    #[test]
    fn test_get_url_hybrid_spreads_concurrent_chunks() {
        let urls: Vec<String> = (0..6)
            .map(|i| format!("https://cdn{i}.example.com/f"))
            .collect();
        let health = UrlHealthManager::new(urls.clone(), vec![160.0; 6]);

        // 模拟 EWMA 预热到真实分片速度（5MB / 0.7s ≈ 7300 KB/s）
        for url in &urls {
            health.url_avg_speeds.insert(url.clone(), 7300.0);
            health.url_scores.insert(url.clone(), 100);
        }

        // 15 个并发分片（连续的 chunk_index）
        let picked: std::collections::HashSet<String> = (300..315)
            .filter_map(|i| health.get_url_hybrid(i))
            .collect();

        assert_eq!(
            picked.len(),
            6,
            "15 个并发分片应覆盖全部 6 条链接，实际只用了 {} 条",
            picked.len()
        );
    }

    /// 长期分流比例仍要收敛到权重比例（加权语义不能因为打散而丢失）
    #[test]
    fn test_get_url_hybrid_respects_weight_ratio() {
        let urls: Vec<String> = (0..3)
            .map(|i| format!("https://cdn{i}.example.com/f"))
            .collect();
        let health = UrlHealthManager::new(urls.clone(), vec![100.0, 200.0, 700.0]);
        for url in &urls {
            health.url_scores.insert(url.clone(), 100);
        }

        const N: usize = 100_000;
        let mut counts = [0usize; 3];
        for i in 0..N {
            let picked = health.get_url_hybrid(i).unwrap();
            let idx = urls.iter().position(|u| *u == picked).unwrap();
            counts[idx] += 1;
        }

        // 期望 10% / 20% / 70%，低差异序列的偏差应远小于 1 个百分点
        let expected = [0.10, 0.20, 0.70];
        for (i, exp) in expected.iter().enumerate() {
            let actual = counts[i] as f64 / N as f64;
            assert!(
                (actual - exp).abs() < 0.01,
                "链接 #{i} 分流比例 {actual:.4} 偏离期望 {exp:.4} 过多"
            );
        }
    }

    /// 并发环境变化后，竞争期学到的 score / EWMA 必须回到中立值
    #[test]
    fn test_reset_learned_state_clears_contended_judgements() {
        let urls: Vec<String> = (0..3)
            .map(|i| format!("https://cdn{i}.example.com/f"))
            .collect();
        let health = UrlHealthManager::new(urls.clone(), vec![150.0, 150.0, 150.0]);

        // 竞争期：EWMA 被压低、score 被扣分、窗口塞满样本
        for url in &urls {
            health.url_avg_speeds.insert(url.clone(), 42.0);
            health.url_scores.insert(url.clone(), 14);
            health.url_sample_counts.insert(url.clone(), 37);
            if let Some(w) = health.url_recent_speeds.get(url) {
                w.value().lock().unwrap().push_back(42.0);
            }
        }
        // 其中一条已被降权，不应被无条件复活
        health.weights.insert(urls[2].clone(), 0);

        health.reset_learned_state();

        for url in &urls[..2] {
            assert_eq!(*health.url_scores.get(url).unwrap(), 50);
            assert_eq!(*health.url_avg_speeds.get(url).unwrap(), 150.0);
            assert_eq!(*health.url_sample_counts.get(url).unwrap(), 0);
            assert!(health
                .url_recent_speeds
                .get(url)
                .unwrap()
                .value()
                .lock()
                .unwrap()
                .is_empty());
        }

        // 已降权的链接保持降权，交给 try_restore_links 的探测流程
        assert_eq!(*health.weights.get(&urls[2]).unwrap(), 0);
        assert_eq!(*health.url_scores.get(&urls[2]).unwrap(), 14);
    }

    #[test]
    fn test_http2_frame_error_detection() {
        let e1 = anyhow::anyhow!("http2 protocol error: invalid frame");
        assert!(is_http2_frame_error(&e1));
        let e2 = anyhow::anyhow!("h2 protocol error: GOAWAY");
        assert!(is_http2_frame_error(&e2));
        let e3 = anyhow::anyhow!("connection refused");
        assert!(!is_http2_frame_error(&e3));
    }

    #[test]
    fn test_server_throttled_detection() {
        let e1 = anyhow::anyhow!("HTTP 429 Too Many Requests");
        assert!(is_server_throttled_error(&e1));
        let e2 = anyhow::anyhow!("503 Service Unavailable");
        assert!(is_server_throttled_error(&e2));
        let e3 = anyhow::anyhow!("network timeout");
        assert!(!is_server_throttled_error(&e3));
    }
    // ==================== 覆盖下载：旧文件安全 ====================

    fn overwrite_test_engine() -> DownloadEngine {
        DownloadEngine::new(create_mock_user_auth())
    }

    /// 长文件名：临时文件名不得超过 255 字节，且仍按任务区分
    #[test]
    fn test_temp_path_truncates_long_file_name() {
        let name = format!("{}.mkv", "长".repeat(80)); // 244 字节
        let final_path = Path::new("/data").join(&name);
        let a = build_download_temp_path(&final_path, "0f1e2d3c-aaaa");
        let b = build_download_temp_path(&final_path, "9a8b7c6d-aaaa");
        let a_name = a.file_name().unwrap().to_str().unwrap();
        assert!(a_name.len() <= 255, "len={}", a_name.len());
        assert!(a_name.ends_with(".0f1e2d3c.downloading"));
        assert_ne!(a, b);
        assert_eq!(a, build_download_temp_path(&final_path, "0f1e2d3c-aaaa"));
        assert_eq!(a.parent(), final_path.parent());
    }

    #[test]
    fn test_temp_path_is_task_scoped_in_same_dir() {
        let final_path = Path::new("/data/movie.mkv");
        let a = build_download_temp_path(final_path, "0f1e2d3c-aaaa-bbbb");
        let b = build_download_temp_path(final_path, "9a8b7c6d-aaaa-bbbb");
        assert_ne!(a, b);
        assert_eq!(a.parent(), final_path.parent());
        assert!(a.to_string_lossy().ends_with(DOWNLOADING_EXTENSION));
        assert_ne!(a, build_legacy_download_temp_path(final_path));
    }

    /// 远端文件更小：准备阶段不得截断、改名或删除原文件
    #[tokio::test]
    async fn test_prepare_output_keeps_existing_final_file_intact() {
        let dir = tempfile::TempDir::new().unwrap();
        let final_path = dir.path().join("big.bin");
        let original = vec![7u8; 4096];
        tokio::fs::write(&final_path, &original).await.unwrap();

        let engine = overwrite_test_engine();
        let (temp, reused) = engine
            .prepare_download_output_path(
                &final_path,
                "task-1",
                16,
                false,
                &CancellationToken::new(),
            )
            .await
            .unwrap();

        assert_ne!(temp, final_path);
        assert!(!reused);
        assert_eq!(tokio::fs::metadata(&temp).await.unwrap().len(), 16);
        assert_eq!(tokio::fs::read(&final_path).await.unwrap(), original);
        assert!(!build_legacy_download_temp_path(&final_path).exists());
    }

    #[tokio::test]
    async fn test_prepare_output_reuses_own_temp_for_resume() {
        let dir = tempfile::TempDir::new().unwrap();
        let final_path = dir.path().join("resume.bin");
        let temp = build_download_temp_path(&final_path, "task-2");
        tokio::fs::write(&temp, b"partial-data").await.unwrap();

        let engine = overwrite_test_engine();
        let (path, reused) = engine
            .prepare_download_output_path(
                &final_path,
                "task-2",
                12,
                true,
                &CancellationToken::new(),
            )
            .await
            .unwrap();

        assert_eq!(path, temp);
        assert!(reused);
        assert_eq!(tokio::fs::read(&temp).await.unwrap(), b"partial-data");
    }

    /// 旧版遗留临时文件归属无法确认（可能是原文件改名而来）：无断点进度时不动它
    #[tokio::test]
    async fn test_prepare_output_leaves_unowned_legacy_temp_untouched() {
        let dir = tempfile::TempDir::new().unwrap();
        let final_path = dir.path().join("legacy.bin");
        let legacy = build_legacy_download_temp_path(&final_path);
        tokio::fs::write(&legacy, b"maybe-user-original")
            .await
            .unwrap();

        let engine = overwrite_test_engine();
        let (path, reused) = engine
            .prepare_download_output_path(
                &final_path,
                "task-3",
                4,
                false,
                &CancellationToken::new(),
            )
            .await
            .unwrap();

        assert_ne!(path, legacy);
        assert!(!reused);
        assert_eq!(
            tokio::fs::read(&legacy).await.unwrap(),
            b"maybe-user-original"
        );
    }

    /// 升级前已在下载的任务带断点进度：接管旧版临时文件续传
    #[tokio::test]
    async fn test_prepare_output_adopts_legacy_temp_with_resume_progress() {
        let dir = tempfile::TempDir::new().unwrap();
        let final_path = dir.path().join("upgrade.bin");
        tokio::fs::write(&final_path, b"old-complete")
            .await
            .unwrap();
        let legacy = build_legacy_download_temp_path(&final_path);
        tokio::fs::write(&legacy, b"progress").await.unwrap();

        let engine = overwrite_test_engine();
        let (path, reused) = engine
            .prepare_download_output_path(&final_path, "task-4", 8, true, &CancellationToken::new())
            .await
            .unwrap();

        assert!(reused);
        assert_eq!(path, build_download_temp_path(&final_path, "task-4"));
        assert_eq!(tokio::fs::read(&path).await.unwrap(), b"progress");
        assert!(!legacy.exists());
        assert_eq!(tokio::fs::read(&final_path).await.unwrap(), b"old-complete");
    }

    /// 临时文件被截断（大小与期望不符）：不能沿用，否则断点里的已完成分片会落在补零区
    #[tokio::test]
    async fn test_prepare_output_rejects_truncated_temp() {
        let dir = tempfile::TempDir::new().unwrap();
        let final_path = dir.path().join("truncated.bin");
        let temp = build_download_temp_path(&final_path, "task-6");
        tokio::fs::write(&temp, b"").await.unwrap();

        let engine = overwrite_test_engine();
        let (path, reused) = engine
            .prepare_download_output_path(&final_path, "task-6", 8, true, &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(path, temp);
        assert!(!reused, "大小不符的临时文件不得视为可续传");
        assert_eq!(tokio::fs::metadata(&temp).await.unwrap().len(), 8);
    }

    /// 旧版临时文件大小不符：不接管（保持原样），按从头下载处理
    #[tokio::test]
    async fn test_prepare_output_does_not_adopt_truncated_legacy_temp() {
        let dir = tempfile::TempDir::new().unwrap();
        let final_path = dir.path().join("legacy-short.bin");
        let legacy = build_legacy_download_temp_path(&final_path);
        tokio::fs::write(&legacy, b"shrt").await.unwrap();

        let engine = overwrite_test_engine();
        let (path, reused) = engine
            .prepare_download_output_path(&final_path, "task-7", 8, true, &CancellationToken::new())
            .await
            .unwrap();

        assert!(!reused);
        assert_eq!(path, build_download_temp_path(&final_path, "task-7"));
        assert_eq!(tokio::fs::read(&legacy).await.unwrap(), b"shrt");
    }

    #[tokio::test]
    async fn test_prepare_output_cancelled_keeps_final_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let final_path = dir.path().join("cancel.bin");
        tokio::fs::write(&final_path, b"keep-me").await.unwrap();
        let token = CancellationToken::new();
        token.cancel();

        let engine = overwrite_test_engine();
        assert!(engine
            .prepare_download_output_path(&final_path, "task-5", 2, false, &token)
            .await
            .is_err());
        assert_eq!(tokio::fs::read(&final_path).await.unwrap(), b"keep-me");
        assert!(!build_download_temp_path(&final_path, "task-5").exists());
    }

    /// 加密任务上一轮已收尾（解密失败后重试）：正式路径上本任务的密文要接管回临时路径续用，
    /// 而不是整文件重下、把它遗留在正式路径上
    #[tokio::test]
    async fn test_reclaim_finalized_encrypted_output() {
        let dir = tempfile::TempDir::new().unwrap();
        let final_path = dir.path().join("a1b2c3d4-e5f6-7890-abcd-ef1234567890.dat");
        tokio::fs::write(&final_path, b"ciphertext").await.unwrap();

        let engine = overwrite_test_engine();
        engine
            .reclaim_finalized_output(&final_path, "task-8", 10)
            .await;
        let (path, reused) = engine
            .prepare_download_output_path(
                &final_path,
                "task-8",
                10,
                true,
                &CancellationToken::new(),
            )
            .await
            .unwrap();

        assert!(reused);
        assert_eq!(path, build_download_temp_path(&final_path, "task-8"));
        assert_eq!(tokio::fs::read(&path).await.unwrap(), b"ciphertext");
        assert!(!final_path.exists());
    }

    /// 非加密文件名、大小对不上、临时文件已存在：都不得动正式路径上的文件
    #[tokio::test]
    async fn test_reclaim_skips_non_encrypted_mismatched_or_existing_temp() {
        let cases = [
            ("report.pdf", 13u64, false),
            ("a1b2c3d4-e5f6-7890-abcd-ef1234567890.dat", 99, false),
            ("a1b2c3d4-e5f6-7890-abcd-ef1234567890.dat", 13, true),
        ];
        for (name, size, temp_exists) in cases {
            let dir = tempfile::TempDir::new().unwrap();
            let final_path = dir.path().join(name);
            tokio::fs::write(&final_path, b"user-original")
                .await
                .unwrap();
            let temp_path = build_download_temp_path(&final_path, "task-9");
            if temp_exists {
                tokio::fs::write(&temp_path, b"partial-temp!")
                    .await
                    .unwrap();
            }

            let engine = overwrite_test_engine();
            engine
                .reclaim_finalized_output(&final_path, "task-9", size)
                .await;

            assert_eq!(
                tokio::fs::read(&final_path).await.unwrap(),
                b"user-original",
                "name={name} size={size} temp_exists={temp_exists}"
            );
            assert_eq!(temp_path.exists(), temp_exists, "name={name}");
        }
    }
}
