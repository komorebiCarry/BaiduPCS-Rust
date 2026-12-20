use crate::auth::Uid;
use anyhow::{Context, Result};
use futures::StreamExt;
use reqwest::Client;
use std::{ops::Range, path::Path, sync::Arc};
use tokio::{
    fs::File,
    io::{AsyncSeekExt, AsyncWriteExt},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// 默认分片大小: 5MB
pub const DEFAULT_CHUNK_SIZE: u64 = 5 * 1024 * 1024;

/// 百度网盘单个 Range 请求硬上限：5MB
///
/// 跨度超过 5MB 的 Range 会被 CDN 直接拒掉：HTTP 403 + errno 31326
/// (`user is not authorized, hitcode:104`)，与链接是否有效无关。
///
/// 会员等级还有一层更严的上限（见 `VipType::max_chunk_size_mb`），两道闸统一在
/// [`DownloadConfig::calculate_adaptive_chunk_size`] 收口——分片尺寸只在那里决定，
/// `ChunkManager` 不再自作主张改写调用方给的尺寸。
///
/// [`DownloadConfig::calculate_adaptive_chunk_size`]: crate::config::DownloadConfig::calculate_adaptive_chunk_size
pub const MAX_RANGE_REQUEST_SIZE: u64 = 5 * 1024 * 1024;

/// 小文件单分片阈值：10MB
///
/// 大量 1MB 左右的小文件如果按 256KB/512KB 拆分，会放大 HTTP Range 请求数、
/// 调度开销和日志量。小文件尽量单分片下载，失败仍走原有 chunk 重试与链接切换。
///
/// 这只是「尽量少拆」的意愿，是否真能一片装下由
/// [`DownloadConfig::calculate_adaptive_chunk_size`] 连同 [`MAX_RANGE_REQUEST_SIZE`]
/// 和会员等级上限一起裁决——5~10MB 的文件仍会被拆成两片。
///
/// [`DownloadConfig::calculate_adaptive_chunk_size`]: crate::config::DownloadConfig::calculate_adaptive_chunk_size
pub const SMALL_FILE_SINGLE_CHUNK_THRESHOLD: u64 = 10 * 1024 * 1024;

/// 🔥 分片失败处理动作
///
/// 由 scheduler 决定 chunk 失败后采取的动作，传给 ChunkManager::fail_chunk
/// 以便在同一次 lock 内原子完成 unmark + retries+=1 + 写入 cooldown/deferred
#[derive(Debug, Clone)]
pub enum ChunkFailureAction {
    /// 设置冷却时间，调度器在到期前不会重新选中
    Cooldown(std::time::Duration),
    /// 标记为已推迟（重试耗尽后），等其他活跃分片完成后再解冻
    Deferred,
}

/// 分片信息
#[derive(Debug, Clone)]
pub struct Chunk {
    /// 分片索引
    pub index: usize,
    /// 字节范围
    pub range: Range<u64>,
    /// 是否已完成
    pub completed: bool,
    /// 是否正在下载（防止重复调度）
    pub downloading: bool,
    /// 重试次数
    pub retries: u32,
    /// 已下载字节数（分片内断点续传）
    pub bytes_downloaded: u64,
    /// 🔥 是否被推迟（重试耗尽后标记，等所有其他分片完成后再重试）
    pub deferred: bool,
    /// 🔥 冷却截止时间（指数退避期间调度器跳过此分片）
    /// None = 无冷却；Some(instant) = 在此时刻之前不调度
    pub cooldown_until: Option<std::time::Instant>,
    /// 🔥 多账号归属 UID（跨账号分片防御）
    pub owner_uid: Uid,
}

impl Chunk {
    pub fn new(index: usize, range: Range<u64>, owner_uid: Uid) -> Self {
        Self {
            index,
            range,
            completed: false,
            downloading: false,
            retries: 0,
            bytes_downloaded: 0,
            deferred: false,
            cooldown_until: None,
            owner_uid,
        }
    }

    /// 分片大小（原始总大小）
    pub fn size(&self) -> u64 {
        self.range.end - self.range.start
    }

    /// 剩余未下载字节数
    pub fn remaining(&self) -> u64 {
        self.size().saturating_sub(self.bytes_downloaded)
    }

    /// 下载分片（流式读取，实时更新进度）
    ///
    /// # 参数
    /// * `referer` - Referer 头（如果存在），用于 Range 请求避免 403 Forbidden
    /// * `progress_callback` - 进度回调函数，参数为新下载的字节数
    /// * `read_timeout_secs` - 流式读取超时（秒），防止CDN连接挂起
    pub async fn download<F>(
        &mut self,
        client: &Client,
        cookie: &str,
        referer: Option<&str>,
        url: &str,
        output_path: &Path,
        timeout_secs: u64,
        chunk_thread_id: usize,
        read_timeout_secs: u64,
        cancellation_token: &CancellationToken,
        progress_callback: F,
    ) -> Result<u64>
    where
        F: Fn(u64) + Send + Sync,
    {
        let _thread_id = std::thread::current().id();
        let _thread_name = std::thread::current()
            .name()
            .unwrap_or("unnamed")
            .to_string();

        // 🔥 续传安全校验：若已记录下载进度，但目标文件缺失或长度不足，
        // 说明此前的局部数据已随文件被竞态清理而失效（大批量文件夹下载中
        // 失败清理/重试可能删掉半成品文件）。此时若直接 create(true)+seek 续传，
        // 会在 0..effective_start 写出稀疏空洞（全 0），而文件逻辑大小仍等于完整大小，
        // 使仅按大小判定的完成校验把损坏文件误标为完成。故重置进度，从头重下本分片。
        if self.bytes_downloaded > 0 {
            let resume_start = self.range.start + self.bytes_downloaded;
            let resume_invalid = match tokio::fs::metadata(output_path).await {
                Ok(meta) => !meta.is_file() || meta.len() < resume_start,
                Err(_) => true,
            };
            if resume_invalid {
                warn!(
                    "[分片线程{}] 分片 #{} 续传校验失败：目标文件缺失或长度不足（期望 ≥ {} bytes），重置进度从头重下",
                    chunk_thread_id, self.index, resume_start
                );
                self.bytes_downloaded = 0;
            }
        }

        // 🔥 分片内断点续传：从已下载偏移开始
        let effective_start = self.range.start + self.bytes_downloaded;
        let remaining = self.remaining();

        if remaining == 0 {
            debug!(
                "[分片线程{}] 分片 #{} 已完成，跳过下载",
                chunk_thread_id, self.index
            );
            self.completed = true;
            return Ok(0);
        }

        debug!(
            "[分片线程{}] 下载分片 #{}: bytes={}-{}, timeout={}s, referer={:?}{}",
            chunk_thread_id,
            self.index,
            effective_start,
            self.range.end - 1,
            timeout_secs,
            referer,
            if self.bytes_downloaded > 0 {
                format!(" (续传，已下载 {} bytes)", self.bytes_downloaded)
            } else {
                String::new()
            }
        );

        // 1. 构建 Range 请求（使用动态超时、Cookie 和 Referer）
        let mut request = client.get(url).header("Cookie", cookie).header(
            "Range",
            format!("bytes={}-{}", effective_start, self.range.end - 1),
        );

        if let Some(referer_val) = referer {
            debug!(
                "[分片线程{}] 分片 #{} 添加 Referer 请求头",
                chunk_thread_id, self.index
            );
            request = request.header("Referer", referer_val);
        }

        let resp = tokio::select! {
            biased;
            _ = cancellation_token.cancelled() => {
                anyhow::bail!("分片 #{} 下载被取消", self.index);
            }
            response = request.timeout(std::time::Duration::from_secs(timeout_secs)).send() => {
                response.context("发送HTTP请求失败")?
            }
        };

        // 🔥 严格校验 Range 响应
        let status = resp.status();
        if status.as_u16() != 206 {
            if status.as_u16() == 200 {
                // 200 OK = 服务端忽略了 Range 头，返回完整文件体
                // 对分片下载（尤其是续传偏移 > 0）这会导致数据写坏
                anyhow::bail!(
                    "服务端返回 200 而非 206，Range 请求被忽略 (请求 bytes={}-{})",
                    effective_start,
                    self.range.end - 1
                );
            }
            anyhow::bail!("HTTP错误: {}", status);
        }

        // 🔥 校验 Content-Range 头（防止 CDN 返回错误的字节范围）
        if let Some(content_range) = resp.headers().get("content-range") {
            if let Ok(cr_str) = content_range.to_str() {
                let expected_prefix = format!("bytes {}-{}", effective_start, self.range.end - 1);
                if !cr_str.starts_with(&expected_prefix) {
                    anyhow::bail!(
                        "Content-Range 不匹配: 期望以 '{}' 开头，实际 '{}'",
                        expected_prefix,
                        cr_str
                    );
                }
            }
        } else {
            anyhow::bail!(
                "分片 #{} 206 响应缺少 Content-Range 头，无法确认返回数据范围正确性",
                self.index
            );
        }

        // 2. 打开文件并定位到续传位置
        // 上层会预创建文件,但大批量文件夹下载中可能被失败清理/重试竞态删掉。
        // 这里做最后一道兜底,避免 1 个缺失父目录或文件把整个分享同步批次打失败。
        if let Some(parent) = output_path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .context("创建输出目录失败")?;
        }

        let mut file = File::options()
            .create(true)
            .write(true)
            .open(output_path)
            .await
            .context("打开输出文件失败")?;

        let result: Result<u64> = async {
            file.seek(std::io::SeekFrom::Start(effective_start))
                .await
                .context("文件定位失败")?;

            // 3. 流式读取并写入文件，批量更新进度（减少锁竞争）
            let mut stream = resp.bytes_stream();
            let mut total_bytes_downloaded = 0u64;
            let mut pending_progress = 0u64; // 累积的待更新字节数
            const PROGRESS_UPDATE_THRESHOLD: u64 = 256 * 1024; // 每256KB更新一次进度（减少锁竞争）
            const PROGRESS_UPDATE_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);
            let mut last_progress_update = std::time::Instant::now();
            // 🔥 读取超时：防止CDN连接挂起导致分片线程永久卡死
            // 当服务端返回headers后数据流停止时，reqwest的全局timeout不会生效，
            // 需要对每次stream.next()单独设置超时
            // 使用动态值（由 engine 根据链接速度计算），慢链接获得更长超时

            let read_timeout_dur = std::time::Duration::from_secs(read_timeout_secs);

            loop {
                // 🔥 tokio::select! 同时等待三个信号：
                //   1. cancellation_token.cancelled()  — pause/cancel 立即中断
                //   2. tokio::time::sleep(read_timeout) — 读取超时
                //   3. stream.next()                    — 数据到达
                // 这保证取消在 stream.next() 阻塞期间也能生效
                let chunk_data = tokio::select! {
                    biased; // 优先检查取消，避免数据就绪时漏掉取消信号

                    _ = cancellation_token.cancelled() => {
                        if pending_progress > 0 {
                            progress_callback(pending_progress);
                        }
                        self.bytes_downloaded += total_bytes_downloaded;
                        info!(
                            "[分片线程{}] 分片 #{} 流式读取被取消，本次已下载 {} bytes，累计 {} bytes",
                            chunk_thread_id, self.index, total_bytes_downloaded, self.bytes_downloaded
                        );
                        anyhow::bail!("分片 #{} 下载被取消", self.index);
                    }

                    result = tokio::time::timeout(read_timeout_dur, stream.next()) => {
                        match result {
                            Ok(Some(Ok(data))) => data,
                            Ok(Some(Err(e))) => {
                                // 🔥 流式读取错误：保存已写入的部分进度
                                if pending_progress > 0 {
                                    progress_callback(pending_progress);
                                }
                                self.bytes_downloaded += total_bytes_downloaded;
                                warn!(
                                    "[分片线程{}] 分片 #{} 读取数据流失败，本次已下载 {} bytes，累计 {} bytes",
                                    chunk_thread_id, self.index, total_bytes_downloaded, self.bytes_downloaded
                                );
                                return Err(anyhow::Error::new(e).context("读取数据流失败"));
                            }
                            Ok(None) => break, // 流结束
                            Err(_) => {
                                // 🔥 读取超时：保存已写入的部分进度
                                if pending_progress > 0 {
                                    progress_callback(pending_progress);
                                }
                                self.bytes_downloaded += total_bytes_downloaded;
                                warn!(
                                    "[分片线程{}] 分片 #{} 读取超时({}秒无数据)，本次已下载 {} bytes，累计 {} bytes",
                                    chunk_thread_id, self.index, read_timeout_secs, total_bytes_downloaded, self.bytes_downloaded
                                );
                                anyhow::bail!(
                                    "读取数据流超时: {}秒内无数据到达",
                                    read_timeout_secs
                                );
                            }
                        }
                    }
                };
                let chunk_len = chunk_data.len() as u64;

                // 🔥 溢出保护：防止写入超过分片边界
                if total_bytes_downloaded + chunk_len > remaining {
                    let safe_len = (remaining - total_bytes_downloaded) as usize;
                    warn!(
                        "[分片线程{}] 分片 #{} 收到超量数据 (已下载 {} + 本次 {} > 剩余 {})，截断到 {} bytes",
                        chunk_thread_id, self.index, total_bytes_downloaded, chunk_len, remaining, safe_len
                    );
                    if safe_len > 0 {
                        file.write_all(&chunk_data[..safe_len])
                            .await
                            .context("写入文件失败")?;
                        total_bytes_downloaded += safe_len as u64;
                        pending_progress += safe_len as u64;
                    }
                    break;
                }

                // 写入文件
                file.write_all(&chunk_data).await.context("写入文件失败")?;

                total_bytes_downloaded += chunk_len;
                pending_progress += chunk_len;

                // 批量更新进度：高速下载按字节阈值刷新，低速下载至少每 500ms 刷新一次。
                if pending_progress >= PROGRESS_UPDATE_THRESHOLD
                    || last_progress_update.elapsed() >= PROGRESS_UPDATE_INTERVAL
                    || total_bytes_downloaded >= remaining
                {
                    progress_callback(pending_progress);
                    pending_progress = 0;
                    last_progress_update = std::time::Instant::now();
                }
            }

            // 确保剩余的进度被更新
            if pending_progress > 0 {
                progress_callback(pending_progress);
            }

            // 🔥 校验最终字节数：流正常结束但数据不完整
            if total_bytes_downloaded < remaining {
                self.bytes_downloaded += total_bytes_downloaded;
                anyhow::bail!(
                    "分片 #{} 数据不完整: 期望 {} bytes，实际收到 {} bytes (差 {} bytes)",
                    self.index,
                    remaining,
                    total_bytes_downloaded,
                    remaining - total_bytes_downloaded
                );
            }

            Ok(total_bytes_downloaded)
        }
        .await;
        // Even cancellation/error paths must wait for outstanding filesystem IO.
        // Dropping a tokio File alone can leave its blocking write running.
        let flush_result = file.flush().await.context("刷新文件缓冲失败");
        let total_bytes_downloaded = result?;
        flush_result?;

        self.bytes_downloaded += total_bytes_downloaded;
        self.completed = true;
        debug!(
            "[分片线程{}] 分片 #{} 下载完成，本次: {} bytes，总计: {} bytes",
            chunk_thread_id, self.index, total_bytes_downloaded, self.bytes_downloaded
        );

        Ok(total_bytes_downloaded)
    }
}

/// 分片管理器
#[derive(Debug)]
pub struct ChunkManager {
    /// 所有分片
    chunks: Vec<Chunk>,
    /// 文件总大小
    total_size: u64,
    /// 分片大小
    #[allow(dead_code)]
    chunk_size: u64,
}

impl ChunkManager {
    /// 创建新的分片管理器（必须传 `owner_uid`）
    ///
    /// 纯切分：给多大就切多大，不对 `chunk_size` 做任何策略性改写。
    /// 尺寸该受哪些上限约束（百度 5MB Range 硬限、会员等级限制、小文件尽量单片）
    /// 一律由 [`DownloadConfig::calculate_adaptive_chunk_size`] 决定后传进来——
    /// 这里再叠一层覆盖，只会把那边算好的结果悄悄推翻。
    ///
    /// [`DownloadConfig::calculate_adaptive_chunk_size`]: crate::config::DownloadConfig::calculate_adaptive_chunk_size
    pub fn new(total_size: u64, chunk_size: u64, owner_uid: Uid) -> Self {
        let effective_chunk_size = chunk_size.max(1);
        let chunks = Self::calculate_chunks(total_size, effective_chunk_size, owner_uid);
        info!(
            "创建分片管理器: uid={}, 文件大小={} bytes, 分片数量={}",
            owner_uid,
            total_size,
            chunks.len()
        );
        Self {
            chunks,
            total_size,
            chunk_size: effective_chunk_size,
        }
    }

    /// 使用默认分片大小创建
    pub fn with_default_chunk_size(total_size: u64, owner_uid: Uid) -> Self {
        Self::new(total_size, DEFAULT_CHUNK_SIZE, owner_uid)
    }

    /// 🔥 SAFETY 断言：校验任务 uid 与分片 owner_uid 一致
    ///
    /// 在每次分片下载进入网络层之前调用。任何不一致都表示"分片对象被错误地混入了另一账号的下载流"——
    /// 历史上 Pandownload 案因此导致跨账号数据污染、cookie 串用、风控连坐。
    /// 此处使用 `assert_eq!`（**非** debug_assert），release 构建也保留，
    /// 一旦命中直接 panic 防止数据污染扩散。
    #[inline]
    pub fn assert_chunk_owner(task_uid: Uid, chunk: &Chunk) {
        assert_eq!(
            task_uid, chunk.owner_uid,
            "SAFETY 违规: task_uid={} 与 chunk.owner_uid={} 不一致（chunk_index={}）—— 阻止跨账号下载污染",
            task_uid, chunk.owner_uid, chunk.index
        );
    }

    /// 计算分片
    fn calculate_chunks(total_size: u64, chunk_size: u64, owner_uid: Uid) -> Vec<Chunk> {
        let mut chunks = Vec::new();
        let mut offset = 0u64;
        let mut index = 0;

        while offset < total_size {
            let end = std::cmp::min(offset + chunk_size, total_size);
            chunks.push(Chunk::new(index, offset..end, owner_uid));
            offset = end;
            index += 1;
        }

        chunks
    }

    /// 获取下一个待下载的分片
    pub fn next_pending(&mut self) -> Option<&mut Chunk> {
        self.chunks.iter_mut().find(|c| !c.completed)
    }

    /// 获取所有分片
    pub fn chunks(&self) -> &[Chunk] {
        &self.chunks
    }

    /// 获取可变分片引用
    pub fn chunks_mut(&mut self) -> &mut [Chunk] {
        &mut self.chunks
    }

    /// 获取分片数量
    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    /// 获取已完成的分片数量
    pub fn completed_count(&self) -> usize {
        self.chunks.iter().filter(|c| c.completed).count()
    }

    /// 获取已下载的字节数
    pub fn downloaded_bytes(&self) -> u64 {
        self.chunks
            .iter()
            .filter(|c| c.completed)
            .map(|c| c.size())
            .sum()
    }

    /// 计算下载进度
    pub fn progress(&self) -> f64 {
        if self.total_size == 0 {
            return 0.0;
        }
        (self.downloaded_bytes() as f64 / self.total_size as f64) * 100.0
    }

    /// 是否全部完成
    pub fn is_completed(&self) -> bool {
        self.chunks.iter().all(|c| c.completed)
    }

    /// 标记分片为已完成
    pub fn mark_completed(&mut self, index: usize) {
        if let Some(chunk) = self.chunks.get_mut(index) {
            chunk.completed = true;
            chunk.downloading = false; // 完成后清除下载标记
        }
    }

    /// 标记分片正在下载（防止重复调度）
    pub fn mark_downloading(&mut self, index: usize) {
        if let Some(chunk) = self.chunks.get_mut(index) {
            chunk.downloading = true;
        }
    }

    /// 取消分片下载标记（下载失败时调用）
    pub fn unmark_downloading(&mut self, index: usize) {
        if let Some(chunk) = self.chunks.get_mut(index) {
            chunk.downloading = false;
        }
    }

    /// 递增分片重试次数，返回递增后的值
    pub fn increment_retry(&mut self, index: usize) -> u32 {
        if let Some(chunk) = self.chunks.get_mut(index) {
            chunk.retries += 1;
            chunk.retries
        } else {
            0
        }
    }

    /// 🔥 仅读 retries（用于决定 action）
    pub fn retries_of(&self, chunk_index: usize) -> u32 {
        self.chunks.get(chunk_index).map(|c| c.retries).unwrap_or(0)
    }

    /// 🔥 原子地处理分片失败：unmark + retries+=1 + cooldown/deferred 一锁完成
    ///
    /// 返回递增后的 retries 值。
    /// 调用方先用 `retries_of()` 决定 action，再调本方法原子写入。
    pub fn fail_chunk(&mut self, chunk_index: usize, action: ChunkFailureAction) -> u32 {
        if let Some(chunk) = self.chunks.get_mut(chunk_index) {
            chunk.downloading = false;
            chunk.retries = chunk.retries.saturating_add(1);
            match action {
                ChunkFailureAction::Cooldown(dur) => {
                    chunk.cooldown_until = Some(std::time::Instant::now() + dur);
                    // 防御：确保不残留 deferred 标志
                    chunk.deferred = false;
                }
                ChunkFailureAction::Deferred => {
                    chunk.deferred = true;
                    // 🔥 清掉旧 cooldown，避免日志混淆
                    chunk.cooldown_until = None;
                }
            }
            chunk.retries
        } else {
            0
        }
    }

    /// 🔥 标记分片为已推迟（重试耗尽）
    pub fn mark_deferred(&mut self, index: usize) {
        if let Some(chunk) = self.chunks.get_mut(index) {
            chunk.deferred = true;
            chunk.downloading = false;
            chunk.cooldown_until = None; // deferred 后不需要冷却
        }
    }

    /// 🔥 设置分片冷却时间（指数退避）
    pub fn set_cooldown(&mut self, index: usize, duration: std::time::Duration) {
        if let Some(chunk) = self.chunks.get_mut(index) {
            chunk.cooldown_until = Some(std::time::Instant::now() + duration);
        }
    }

    /// 🔥 判断分片是否在冷却中
    pub fn is_cooling_down(&self, index: usize) -> bool {
        self.chunks
            .get(index)
            .and_then(|c| c.cooldown_until)
            .map(|t| std::time::Instant::now() < t)
            .unwrap_or(false)
    }

    /// 🔥 解冻所有被推迟的分片（重置 deferred 和 retries）
    pub fn undefer_all(&mut self) {
        for chunk in &mut self.chunks {
            if chunk.deferred {
                chunk.deferred = false;
                chunk.retries = 0;
                chunk.cooldown_until = None;
            }
        }
    }

    /// 🔥 是否有非 deferred 且非冷却的待下载分片
    pub fn has_active_pending(&self) -> bool {
        let now = std::time::Instant::now();
        self.chunks.iter().any(|c| {
            !c.completed
                && !c.downloading
                && !c.deferred
                && c.cooldown_until.map(|t| now >= t).unwrap_or(true)
        })
    }

    /// 🔥 是否有正在冷却（cooldown_until 未到期）但未推迟的分片
    ///
    /// 用于 scheduler 死锁判定：冷却中的分片只是等待退避到期，并非真死锁。
    pub fn has_cooling_down(&self) -> bool {
        let now = std::time::Instant::now();
        self.chunks.iter().any(|c| {
            !c.completed
                && !c.downloading
                && !c.deferred
                && c.cooldown_until.map(|t| now < t).unwrap_or(false)
        })
    }

    /// 🔥 是否有被推迟的分片
    pub fn has_deferred(&self) -> bool {
        self.chunks.iter().any(|c| c.deferred)
    }

    /// 🔥 获取被推迟的分片数量
    pub fn deferred_count(&self) -> usize {
        self.chunks.iter().filter(|c| c.deferred).count()
    }

    /// 更新分片的已下载字节数（分片内断点续传）
    pub fn update_bytes_downloaded(&mut self, index: usize, bytes: u64) {
        if let Some(chunk) = self.chunks.get_mut(index) {
            chunk.bytes_downloaded = bytes;
        }
    }

    /// 获取分片的已下载字节数（分片内断点续传持久化）
    pub fn get_bytes_downloaded(&self, index: usize) -> u64 {
        self.chunks
            .get(index)
            .map(|c| c.bytes_downloaded)
            .unwrap_or(0)
    }

    /// 重置所有分片状态
    pub fn reset(&mut self) {
        for chunk in &mut self.chunks {
            chunk.completed = false;
            chunk.downloading = false;
            chunk.retries = 0;
            chunk.bytes_downloaded = 0;
            // 🔥 一并重置 deferred / cooldown
            chunk.deferred = false;
            chunk.cooldown_until = None;
        }
    }
}

/// 任务内各下载线程的实时进度（线程级停滞检测用）
///
/// 一个正在下载的分片 = 一个下载线程。`Chunk::bytes_downloaded` 只在一次下载尝试
/// 结束时才更新，看不出线程是否还在出数据；这里由进度回调实时累加，
/// 检测循环定期取快照、按差值算出每个线程这段时间的速度。
///
/// 每次登记都分配新的会话号：同一分片在一个观测窗口内退出又被重新调度时，
/// 新会话的累计字节从 0 开始，不能和旧会话的累计值相减（否则会饱和成 0，误判为停滞）。
#[derive(Debug, Default)]
pub struct ChunkProgressTracker {
    /// chunk_index -> (会话号, 本次下载（含链接级重试）以来累计收到的字节数)
    live: std::sync::Mutex<ThreadProgressSnapshot>,
    next_session: std::sync::atomic::AtomicU64,
}

/// 线程进度快照：chunk_index -> (会话号, 累计字节)
pub type ThreadProgressSnapshot = std::collections::HashMap<usize, (u64, u64)>;

impl ChunkProgressTracker {
    fn lock_live(&self) -> std::sync::MutexGuard<'_, ThreadProgressSnapshot> {
        // 表里只有统计数据，中毒时继续使用即可（Drop 中也会调用，不能再 panic）
        self.live.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// 分片开始下载时登记，返回的守卫在 drop 时注销（覆盖成功 / 失败 / 取消所有路径）
    pub fn track(self: &Arc<Self>, chunk_index: usize) -> ChunkProgressGuard {
        let session = self
            .next_session
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.lock_live().insert(chunk_index, (session, 0));
        ChunkProgressGuard {
            tracker: Arc::clone(self),
            chunk_index,
            session,
        }
    }

    pub fn add(&self, chunk_index: usize, bytes: u64) {
        if let Some((_, total)) = self.lock_live().get_mut(&chunk_index) {
            *total = total.saturating_add(bytes);
        }
    }

    /// 当前真正在下载的线程数（已拿到预算许可、进入下载/重试循环的分片）
    pub fn active_threads(&self) -> usize {
        self.lock_live().len()
    }

    /// 当前所有下载中分片的累计字节快照
    pub fn snapshot(&self) -> ThreadProgressSnapshot {
        self.lock_live().clone()
    }
}

/// `ChunkProgressTracker::track` 返回的登记守卫
pub struct ChunkProgressGuard {
    tracker: Arc<ChunkProgressTracker>,
    chunk_index: usize,
    session: u64,
}

impl Drop for ChunkProgressGuard {
    fn drop(&mut self) {
        let mut live = self.tracker.lock_live();
        // 只注销自己这次会话，不误删同一分片已重新登记的新会话
        if live.get(&self.chunk_index).map(|(s, _)| *s) == Some(self.session) {
            live.remove(&self.chunk_index);
        }
    }
}

/// 根据前后两次快照计算各线程速度（字节/秒）
///
/// 只统计两次快照中属于同一次下载会话的分片；期间结束、新开始或重新调度的分片
/// 没有完整的观测窗口，跳过。
pub fn thread_speeds_between(
    previous: &ThreadProgressSnapshot,
    current: &ThreadProgressSnapshot,
    elapsed: std::time::Duration,
) -> Vec<u64> {
    let secs = elapsed.as_secs_f64();
    if secs <= 0.0 {
        return Vec::new();
    }
    current
        .iter()
        .filter_map(|(index, &(session, bytes))| {
            let &(before_session, before) = previous.get(index)?;
            (before_session == session).then(|| (bytes.saturating_sub(before) as f64 / secs) as u64)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_progress_tracker_reports_per_thread_speed() {
        let tracker = Arc::new(ChunkProgressTracker::default());
        let stalled = tracker.track(0);
        let active = tracker.track(1);
        let before = tracker.snapshot();

        tracker.add(1, 10 * 1024);
        let finished = tracker.track(2); // 窗口内才开始的分片不参与本轮统计
        drop(finished);
        let after = tracker.snapshot();

        let mut speeds = thread_speeds_between(&before, &after, std::time::Duration::from_secs(2));
        speeds.sort_unstable();
        assert_eq!(speeds, vec![0, 5 * 1024]);

        drop(stalled);
        drop(active);
        assert!(tracker.snapshot().is_empty());
        // 已注销的分片再收到进度不会被重新登记
        tracker.add(1, 1);
        assert!(tracker.snapshot().is_empty());
    }

    #[test]
    fn chunk_progress_tracker_ignores_rescheduled_chunk_within_window() {
        let tracker = Arc::new(ChunkProgressTracker::default());
        let first = tracker.track(0);
        tracker.add(0, 100 * 1024);
        let before = tracker.snapshot();

        // 窗口内失败退出、又被重新调度：新会话只收到少量字节
        drop(first);
        let second = tracker.track(0);
        tracker.add(0, 1024);
        let after = tracker.snapshot();

        // 不同会话不参与统计，不能算成 0 速
        assert!(
            thread_speeds_between(&before, &after, std::time::Duration::from_secs(5)).is_empty()
        );

        // 旧守卫晚于新登记 drop 时，不能误删新会话
        let stale = tracker.track(1);
        let fresh = tracker.track(1);
        drop(stale);
        assert_eq!(tracker.snapshot().len(), 2);
        drop(fresh);
        drop(second);
        assert!(tracker.snapshot().is_empty());
    }

    #[test]
    fn test_chunk_creation() {
        let chunk = Chunk::new(0, 0..1024, Uid::default());
        assert_eq!(chunk.index, 0);
        assert_eq!(chunk.range.start, 0);
        assert_eq!(chunk.range.end, 1024);
        assert_eq!(chunk.size(), 1024);
        assert!(!chunk.completed);
    }

    #[test]
    fn test_chunk_manager_creation() {
        let manager = ChunkManager::new(100 * 1024 * 1024, 10 * 1024 * 1024, Uid::default());
        assert_eq!(manager.chunk_count(), 10);
        assert_eq!(manager.completed_count(), 0);
        assert_eq!(manager.progress(), 0.0);
    }

    /// 回归：5~10MB 的文件曾被 ChunkManager 压成单分片，Range 跨度超过百度 5MB
    /// 上限，每个链接都返回 403 (errno 31326)，小文件永远下不下来（见 59a865a / PR #121）。
    ///
    /// 单测 `calculate_adaptive_chunk_size` 拦不住这个 bug——当年那版它返回的 512KB
    /// 本身是合规的，是 ChunkManager 事后把它覆盖掉了。所以这里必须端到端地走
    /// 「算尺寸 → 切分片」两步，直接对最终发出去的 Range 跨度下断言。
    #[test]
    fn test_real_ranges_never_exceed_baidu_limit() {
        use crate::config::{DownloadConfig, VipType};

        const MB: u64 = 1024 * 1024;
        let sizes = [
            1,
            1024,
            MB,
            MAX_RANGE_REQUEST_SIZE - 1,
            MAX_RANGE_REQUEST_SIZE,
            MAX_RANGE_REQUEST_SIZE + 1,
            6_582_272, // 实测触发 403 的尺寸（约 6.28MB）
            SMALL_FILE_SINGLE_CHUNK_THRESHOLD,
            SMALL_FILE_SINGLE_CHUNK_THRESHOLD + 1,
            30 * MB,
            300 * MB,
            2048 * MB,
        ];

        for vip in [VipType::Normal, VipType::Vip, VipType::Svip] {
            for total_size in sizes {
                let chunk_size = DownloadConfig::calculate_adaptive_chunk_size(total_size, vip);
                let manager = ChunkManager::new(total_size, chunk_size, Uid::default());

                // 分片必须完整覆盖文件，且没有任何一片越过 5MB
                assert_eq!(
                    manager.chunks.iter().map(|c| c.size()).sum::<u64>(),
                    total_size,
                    "total_size={total_size} vip={vip:?} 分片未完整覆盖文件"
                );
                for chunk in &manager.chunks {
                    assert!(
                        chunk.size() <= MAX_RANGE_REQUEST_SIZE,
                        "total_size={total_size} vip={vip:?} 分片 #{} 跨度 {} 越过 5MB 上限，这个 Range 会被百度以 403 拒掉",
                        chunk.index,
                        chunk.size()
                    );
                }
            }
        }

        // 6.28MB 的文件按等级顶格切成两片，而不是退回 512KB 的碎片
        let chunk_size = DownloadConfig::calculate_adaptive_chunk_size(6_582_272, VipType::Svip);
        let manager = ChunkManager::new(6_582_272, chunk_size, Uid::default());
        assert_eq!(manager.chunk_count(), 2);
        assert_eq!(manager.chunks[0].range, 0..MAX_RANGE_REQUEST_SIZE);
        assert_eq!(manager.chunks[1].range, MAX_RANGE_REQUEST_SIZE..6_582_272);
    }

    #[test]
    fn test_chunk_calculation() {
        // 用 10MB 作单位纯粹是沿用历史写法（早先 ChunkManager 会把小文件压成单片，
        // 用例必须避开那个阈值）。现在切分是纯函数，尺寸任取，保持原样以免改动语义。
        const UNIT: u64 = SMALL_FILE_SINGLE_CHUNK_THRESHOLD; // 每片 10MB

        // 测试完整分片：100MB / 10MB = 10 片
        let manager = ChunkManager::new(UNIT * 10, UNIT, Uid::default());
        assert_eq!(manager.chunk_count(), 10);
        assert_eq!(manager.chunks[0].range, 0..UNIT);
        assert_eq!(manager.chunks[9].range, UNIT * 9..UNIT * 10);

        // 测试不完整分片：最后一片不足 UNIT
        let manager = ChunkManager::new(UNIT * 10 + 5, UNIT, Uid::default());
        assert_eq!(manager.chunk_count(), 11);
        assert_eq!(manager.chunks[10].range, UNIT * 10..UNIT * 10 + 5);
        assert_eq!(manager.chunks[10].size(), 5);
    }

    #[test]
    fn test_progress_calculation() {
        // 同上：沿用 10MB 单位
        const UNIT: u64 = SMALL_FILE_SINGLE_CHUNK_THRESHOLD; // 每片 10MB
        let mut manager = ChunkManager::new(UNIT * 10, UNIT, Uid::default());
        assert_eq!(manager.progress(), 0.0);

        // 完成前5个分片
        for i in 0..5 {
            manager.mark_completed(i);
        }
        assert_eq!(manager.completed_count(), 5);
        assert_eq!(manager.downloaded_bytes(), UNIT * 5);
        assert_eq!(manager.progress(), 50.0);

        // 完成所有分片
        for i in 5..10 {
            manager.mark_completed(i);
        }
        assert_eq!(manager.progress(), 100.0);
        assert!(manager.is_completed());
    }

    #[test]
    fn test_next_pending() {
        // 同上：沿用 10MB 单位
        const UNIT: u64 = SMALL_FILE_SINGLE_CHUNK_THRESHOLD; // 每片 10MB
        let mut manager = ChunkManager::new(UNIT * 3, UNIT, Uid::default());

        let chunk1 = manager.next_pending();
        assert!(chunk1.is_some());
        assert_eq!(chunk1.unwrap().index, 0);

        manager.mark_completed(0);

        let chunk2 = manager.next_pending();
        assert!(chunk2.is_some());
        assert_eq!(chunk2.unwrap().index, 1);
    }

    #[test]
    fn test_reset() {
        let mut manager = ChunkManager::new(300, 100, Uid::default());

        // 完成所有分片
        for i in 0..3 {
            manager.mark_completed(i);
        }
        assert!(manager.is_completed());

        // 重置
        manager.reset();
        assert_eq!(manager.completed_count(), 0);
        assert!(!manager.is_completed());
    }

    /// SAFETY 断言 — uid 一致时通过
    #[test]
    fn test_assert_chunk_owner_ok() {
        let uid = Uid::new(42);
        let chunk = Chunk::new(0, 0..100, uid);
        // 不应 panic
        ChunkManager::assert_chunk_owner(uid, &chunk);
    }

    /// SAFETY 断言 — uid 不一致时 panic
    #[test]
    #[should_panic(expected = "SAFETY 违规")]
    fn test_assert_chunk_owner_mismatch_panics() {
        let chunk = Chunk::new(0, 0..100, Uid::new(1));
        // 不同 uid 应触发 panic
        ChunkManager::assert_chunk_owner(Uid::new(2), &chunk);
    }
    /// Hold the response behind a barrier so cancellation/cleanup always wins
    /// before the late HTTP headers arrive (no Baidu account or timing sleep).
    #[tokio::test]
    async fn test_cancelled_request_does_not_recreate_output() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::sync::oneshot;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.downloading");
        tokio::fs::write(&path, b"previous progress").await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/file", listener.local_addr().unwrap());
        let (requested_tx, requested_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut byte = [0; 1];
            while !request.ends_with(b"\r\n\r\n") {
                socket.read_exact(&mut byte).await.unwrap();
                request.push(byte[0]);
            }
            requested_tx.send(()).unwrap();
            release_rx.await.unwrap();
            let _ = socket.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata").await;
        });
        let token = CancellationToken::new();
        let worker_token = token.clone();
        let output = path.clone();
        let worker = tokio::spawn(async move {
            Chunk::new(0, 0..4, Uid::default())
                .download(
                    &Client::builder().no_proxy().build().unwrap(),
                    "",
                    None,
                    &url,
                    &output,
                    10,
                    0,
                    10,
                    &worker_token,
                    |_| {},
                )
                .await
        });
        requested_rx.await.unwrap();
        token.cancel();
        tokio::fs::remove_file(&path).await.unwrap();
        release_tx.send(()).unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(3), worker)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        server.await.unwrap();
        assert!(
            !path.exists(),
            "late response recreated the cancelled .downloading file"
        );
    }

    #[tokio::test]
    async fn test_issue192_stream_cancel_flushes_progress_and_resumes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::sync::oneshot;
        const HALF: usize = 256 * 1024;
        async fn read_request(socket: &mut tokio::net::TcpStream) -> String {
            let mut request = Vec::new();
            let mut byte = [0; 1];
            while !request.ends_with(b"\r\n\r\n") {
                socket.read_exact(&mut byte).await.unwrap();
                request.push(byte[0]);
            }
            String::from_utf8(request).unwrap().to_lowercase()
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("resume.downloading");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/file", listener.local_addr().unwrap());
        let (release_tx, release_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert!(read_request(&mut socket)
                .await
                .contains("range: bytes=0-524287"));
            socket.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-524287/524288\r\nContent-Length: 524288\r\n\r\n").await.unwrap();
            socket.write_all(&vec![b'a'; HALF]).await.unwrap();
            release_rx.await.unwrap();
            drop(socket);
            let (mut socket, _) = listener.accept().await.unwrap();
            assert!(read_request(&mut socket)
                .await
                .contains("range: bytes=262144-524287"));
            socket.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 262144-524287/524288\r\nContent-Length: 262144\r\nConnection: close\r\n\r\n").await.unwrap();
            socket.write_all(&vec![b'b'; HALF]).await.unwrap();
        });
        let token = CancellationToken::new();
        let worker_token = token.clone();
        let output = path.clone();
        let worker_url = url.clone();
        let (progress_tx, progress_rx) = oneshot::channel();
        let progress_tx = std::sync::Mutex::new(Some(progress_tx));
        let worker = tokio::spawn(async move {
            let mut chunk = Chunk::new(0, 0..(2 * HALF) as u64, Uid::default());
            let result = chunk
                .download(
                    &Client::builder().no_proxy().build().unwrap(),
                    "",
                    None,
                    &worker_url,
                    &output,
                    10,
                    0,
                    10,
                    &worker_token,
                    |_| {
                        if let Some(tx) = progress_tx.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                    },
                )
                .await;
            (chunk, result)
        });
        tokio::time::timeout(std::time::Duration::from_secs(3), progress_rx)
            .await
            .unwrap()
            .unwrap();
        token.cancel();
        let (mut chunk, result) = tokio::time::timeout(std::time::Duration::from_secs(3), worker)
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_err());
        assert_eq!(chunk.bytes_downloaded, HALF as u64);
        assert!(!chunk.completed);
        assert_eq!(tokio::fs::read(&path).await.unwrap(), vec![b'a'; HALF]);
        release_tx.send(()).unwrap();
        let resumed = chunk
            .download(
                &Client::builder().no_proxy().build().unwrap(),
                "",
                None,
                &url,
                &path,
                10,
                0,
                10,
                &CancellationToken::new(),
                |_| {},
            )
            .await
            .unwrap();
        assert_eq!(resumed, HALF as u64);
        assert!(chunk.completed);
        assert_eq!(chunk.bytes_downloaded, (2 * HALF) as u64);
        assert_eq!(
            tokio::fs::read(path).await.unwrap(),
            [vec![b'a'; HALF], vec![b'b'; HALF]].concat()
        );
        server.await.unwrap();
    }
}
