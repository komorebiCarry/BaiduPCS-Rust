//! 加密文件在线播放：按明文区间随机定位到对应的加密块，校验块头、解密后输出
//!
//! 文件格式见 `encryption::service`：31 字节文件头 + 若干块（nonce 12 + ct_len 4 + 密文含 16 字节 tag）。
//! 除最后一块外所有块等长时，块 i 的偏移 = 31 + i × (C + 32)，只需按 Range 拉取用到的块。
//! 历史上加密端发生过 short read 的文件块长不一致，偏移公式失效：靠整体大小校验和逐块的
//! 块头校验识别出来后拒绝播放（提示下载后观看），绝不输出错位解密的数据。
//!
//! 音视频可选「边下边解」（`stream.progressive_decrypt`，默认关闭），见 [`progressive`]。

mod progressive;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use anyhow::{anyhow, Result};
use axum::body::Bytes;
use base64::Engine;
use futures::{Stream, StreamExt};
use tokio_util::bytes::BytesMut;
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, info};

use super::chunk_cache::ChunkCache;
use super::fetcher::{fetch_range_stream, FetchCtx};
use crate::autobackup::config::EncryptionAlgorithm;
use crate::encryption::service::{
    decrypt_chunk, derive_chunk_nonce, parse_header, CHUNK_HEADER_LEN, HEADER_LEN, TAG_LEN,
};
use crate::encryption::EncryptionConfigStore;

/// 探测长度：文件头 + 块 0 的块头
pub const PROBE_LEN: u64 = HEADER_LEN + CHUNK_HEADER_LEN;
/// 每块额外开销：块头 + tag
const CHUNK_OVERHEAD: u64 = CHUNK_HEADER_LEN + TAG_LEN;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EncryptedError {
    #[error("该加密文件分块不规整，暂不支持在线播放，请下载后观看")]
    Irregular,
    #[error("找不到能解密此文件的密钥，请到设置页导入")]
    KeyNotFound,
    #[error("加密块 {0} 校验失败，文件可能已损坏")]
    Corrupt(u32),
    #[error("不是有效的加密文件")]
    InvalidFormat,
}

/// 由文件头和块 0 块头推出的块布局
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptedLayout {
    /// 文件头里的算法字节（不可信，只用来决定能否试探 AES 边下边解）
    pub algorithm_byte: u8,
    pub master_nonce: [u8; 12],
    pub original_size: u64,
    pub total_chunks: u32,
    /// 明文块大小 C（最后一块可以更短）
    pub chunk_size: u64,
}

impl EncryptedLayout {
    /// `probe` 为密文开头的 [`PROBE_LEN`] 字节（空文件只有 31 字节文件头）；`cipher_size` 为网盘上的文件大小
    pub fn from_probe(probe: &[u8], cipher_size: u64) -> Result<Self, EncryptedError> {
        let header = parse_header(probe).map_err(|_| EncryptedError::InvalidFormat)?;
        let total = header.total_chunks as u64;
        let original = header.original_size;
        // 块大小不能写死 16MB：StreamingEncryptionService::with_chunk_size 允许自定义
        let chunk_size = match total {
            0 => 0,
            1 => original,
            _ => {
                let hdr = probe
                    .get(HEADER_LEN as usize..PROBE_LEN as usize)
                    .ok_or(EncryptedError::InvalidFormat)?;
                let ct_len0 = u32::from_le_bytes(hdr[12..16].try_into().unwrap()) as u64;
                ct_len0
                    .checked_sub(TAG_LEN)
                    .filter(|c| *c > 0)
                    .ok_or(EncryptedError::Irregular)?
            }
        };

        // 整体一致性：任何一项不满足都说明块不规整（加密时 short read）或映射有误
        let (total, original, c) = (total as u128, original as u128, chunk_size as u128);
        let size_ok =
            HEADER_LEN as u128 + total * CHUNK_OVERHEAD as u128 + original == cipher_size as u128;
        let chunks_ok = if total == 0 {
            original == 0
        } else {
            c * (total - 1) < original && original <= c * total
        };
        if !size_ok || !chunks_ok {
            return Err(EncryptedError::Irregular);
        }

        Ok(Self {
            algorithm_byte: header.algorithm_byte,
            master_nonce: header.master_nonce,
            original_size: header.original_size,
            total_chunks: header.total_chunks,
            chunk_size,
        })
    }

    /// 明文偏移所在的块
    pub fn chunk_index(&self, plain_pos: u64) -> u32 {
        (plain_pos / self.chunk_size) as u32
    }

    /// 块 i 的明文起点
    pub fn plain_start(&self, i: u32) -> u64 {
        i as u64 * self.chunk_size
    }

    /// 块 i 的明文长度
    pub fn plain_len(&self, i: u32) -> u64 {
        if i + 1 == self.total_chunks {
            self.original_size - self.plain_start(i)
        } else {
            self.chunk_size
        }
    }

    /// 块 i（块头 + 密文）在加密文件中的闭区间
    pub fn cipher_range(&self, i: u32) -> (u64, u64) {
        let start = HEADER_LEN + i as u64 * (self.chunk_size + CHUNK_OVERHEAD);
        (start, start + CHUNK_OVERHEAD + self.plain_len(i) - 1)
    }

    /// 校验块头：nonce 必须等于派生值（错位时读到的是密文字节，几乎不可能碰巧相等），
    /// 密文长度必须与布局一致
    pub fn verify_chunk_header(&self, i: u32, hdr: &[u8]) -> Result<(), EncryptedError> {
        if hdr.len() < CHUNK_HEADER_LEN as usize
            || hdr[..12] != derive_chunk_nonce(&self.master_nonce, i)
        {
            return Err(EncryptedError::Irregular);
        }
        let ct_len = u32::from_le_bytes(hdr[12..16].try_into().unwrap()) as u64;
        if ct_len != self.plain_len(i) + TAG_LEN {
            return Err(EncryptedError::Irregular);
        }
        Ok(())
    }
}

/// 候选解密密钥
#[derive(Clone)]
pub struct KeyCandidate {
    pub key_version: u32,
    pub key: [u8; 32],
}

impl std::fmt::Debug for KeyCandidate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyCandidate")
            .field("key_version", &self.key_version)
            .finish_non_exhaustive()
    }
}

/// 按优先级列出候选密钥：snapshot 记录的版本 → 当前密钥 → 历史密钥（按版本去重）
pub fn key_candidates(
    store: Option<&EncryptionConfigStore>,
    preferred_version: Option<u32>,
) -> Vec<KeyCandidate> {
    let Some(config) = store.and_then(|s| s.load().ok().flatten()) else {
        return Vec::new();
    };
    let mut infos: Vec<_> = std::iter::once(&config.current)
        .chain(config.history.iter())
        .collect();
    if let Some(v) = preferred_version {
        // 稳定排序：只把首选版本提到最前
        infos.sort_by_key(|k| k.key_version != v);
    }
    let mut out: Vec<KeyCandidate> = Vec::new();
    for info in infos {
        if out.iter().any(|c| c.key_version == info.key_version) {
            continue;
        }
        let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(&info.master_key) else {
            continue;
        };
        if let Ok(key) = <[u8; 32]>::try_from(raw.as_slice()) {
            out.push(KeyCandidate {
                key_version: info.key_version,
                key,
            });
        }
    }
    out
}

/// 一个加密文件的块布局与密钥
pub struct EncryptedMeta {
    pub layout: EncryptedLayout,
    candidates: Vec<KeyCandidate>,
    /// 首次 tag 校验通过的 (候选下标, 算法)；之后的块直接使用，不再回退尝试
    confirmed: OnceLock<(usize, EncryptionAlgorithm)>,
    /// 密钥确认前，边下边解可以试探 candidates[0] + AES（见 [`Self::with_hinted_first`]）
    hinted_first: bool,
    /// 边下边解出现过无法解释的 tag 校验失败：此文件之后只走先校验后输出
    progressive_disabled: AtomicBool,
}

impl EncryptedMeta {
    pub fn new(layout: EncryptedLayout, candidates: Vec<KeyCandidate>) -> Self {
        Self {
            layout,
            candidates,
            confirmed: OnceLock::new(),
            hinted_first: false,
            progressive_disabled: AtomicBool::new(false),
        }
    }

    /// candidates[0] 是 snapshot 记录的密钥版本时调用：文件头写的是 AES 时数据一定是 AES
    /// （历史 bug 只会把配置的 ChaCha 写进头而数据仍是 AES，反过来不会），
    /// 首个请求不必等整块校验就能边下边解；猜错只会让这一次播放断流，随后回退确认正确密钥
    pub fn with_hinted_first(mut self, hinted: bool) -> Self {
        self.hinted_first = hinted
            && !self.candidates.is_empty()
            && self.layout.algorithm_byte == EncryptionAlgorithm::Aes256Gcm as u8;
        self
    }

    pub fn has_candidates(&self) -> bool {
        !self.candidates.is_empty()
    }

    fn key(&self, k: usize) -> &[u8; 32] {
        &self.candidates[k].key
    }

    fn confirmed_choice(&self) -> Option<(usize, EncryptionAlgorithm)> {
        self.confirmed.get().copied()
    }

    fn confirm(&self, k: usize, algorithm: EncryptionAlgorithm) {
        if self.confirmed.set((k, algorithm)).is_ok() {
            info!(
                "加密文件密钥已确认: key_version={}, algorithm={:?}",
                self.candidates[k].key_version, algorithm
            );
        }
    }

    /// 边下边解用的 (候选下标, 算法, 是否试探)；没有可用密钥或已关闭时为 None
    fn stream_key(&self) -> Option<(usize, EncryptionAlgorithm, bool)> {
        if self.progressive_disabled.load(Ordering::Relaxed) {
            return None;
        }
        match self.confirmed_choice() {
            Some((k, algorithm)) => Some((k, algorithm, false)),
            None if self.hinted_first => Some((0, EncryptionAlgorithm::Aes256Gcm, true)),
            None => None,
        }
    }

    fn disable_progressive(&self) {
        self.progressive_disabled.store(true, Ordering::Relaxed);
    }

    /// 校验块头与长度，返回 (nonce, 密文)
    fn split_chunk<'a>(
        &self,
        i: u32,
        data: &'a [u8],
    ) -> Result<([u8; 12], &'a [u8]), EncryptedError> {
        let hdr_len = CHUNK_HEADER_LEN as usize;
        self.layout
            .verify_chunk_header(i, data.get(..hdr_len).unwrap_or_default())?;
        if data.len() as u64 != CHUNK_OVERHEAD + self.layout.plain_len(i) {
            return Err(EncryptedError::Corrupt(i));
        }
        Ok((data[..12].try_into().unwrap(), &data[hdr_len..]))
    }

    /// 只用指定的密钥和算法解密块 i
    fn decrypt_as(
        &self,
        i: u32,
        data: &[u8],
        k: usize,
        algorithm: EncryptionAlgorithm,
    ) -> Result<Vec<u8>, EncryptedError> {
        let (nonce, ciphertext) = self.split_chunk(i, data)?;
        decrypt_chunk(algorithm, self.key(k), &nonce, ciphertext)
            .map_err(|_| EncryptedError::Corrupt(i))
    }

    /// 校验块头并解密块 i；`data` 为块头 + 密文。CPU 密集，调用方放进 `spawn_blocking`
    pub fn decrypt(&self, i: u32, data: &[u8]) -> Result<Vec<u8>, EncryptedError> {
        if let Some((k, algorithm)) = self.confirmed_choice() {
            return self.decrypt_as(i, data, k, algorithm);
        }
        let (nonce, ciphertext) = self.split_chunk(i, data)?;
        // 文件头的算法字节不可信（历史文件头写的是配置值，数据实际是 AES）：先全部试 AES，再试 ChaCha
        for algorithm in [
            EncryptionAlgorithm::Aes256Gcm,
            EncryptionAlgorithm::ChaCha20Poly1305,
        ] {
            for (k, candidate) in self.candidates.iter().enumerate() {
                if let Ok(plain) = decrypt_chunk(algorithm, &candidate.key, &nonce, ciphertext) {
                    self.confirm(k, algorithm);
                    return Ok(plain);
                }
            }
        }
        Err(EncryptedError::KeyNotFound)
    }
}

/// 按 Range 拉取密文闭区间 `[start, end]` 并拼成一整块
pub async fn fetch_bytes(ctx: Arc<FetchCtx>, start: u64, end: u64) -> Result<Bytes> {
    let mut buf = BytesMut::with_capacity((end - start + 1) as usize);
    let mut stream = Box::pin(fetch_range_stream(ctx, start, end));
    while let Some(part) = stream.next().await {
        buf.extend_from_slice(&part?);
    }
    Ok(buf.freeze())
}

/// 探测文件头并建立块布局（47 字节的 Range 请求）
pub async fn open_meta(
    fetch: Arc<FetchCtx>,
    cipher_size: u64,
    candidates: Vec<KeyCandidate>,
) -> Result<EncryptedMeta> {
    if cipher_size < HEADER_LEN {
        return Err(EncryptedError::InvalidFormat.into());
    }
    let probe = fetch_bytes(fetch, 0, PROBE_LEN.min(cipher_size) - 1).await?;
    let layout = EncryptedLayout::from_probe(&probe, cipher_size)?;
    Ok(EncryptedMeta::new(layout, candidates))
}

/// 一次加密播放请求的上下文
pub struct EncryptedCtx {
    pub fetch: Arc<FetchCtx>,
    pub meta: Arc<EncryptedMeta>,
    pub cache: Arc<ChunkCache>,
    /// 允许边下边解：只有开启了 `stream.progressive_decrypt` 的音视频播放才为 true
    pub progressive: bool,
}

impl EncryptedCtx {
    fn stream_key(&self) -> Option<(usize, EncryptionAlgorithm, bool)> {
        self.progressive.then(|| self.meta.stream_key()).flatten()
    }

    fn chunk_key(&self, i: u32) -> super::chunk_cache::ChunkKey {
        (self.fetch.uid, self.fetch.fs_id, i)
    }

    /// 块 i 会不会边下边解输出（未缓存且有可用密钥）。为 true 时调用方不必先取首块，
    /// 直接发响应头即可
    pub fn will_stream_progressively(&self, i: u32) -> bool {
        self.stream_key().is_some() && self.cache.get(&self.chunk_key(i)).is_none()
    }
}

/// 取明文块 i：先查缓存；同一块的并发请求只拉取、解密一次
pub async fn load_chunk(ctx: Arc<EncryptedCtx>, i: u32) -> Result<Bytes> {
    let key = ctx.chunk_key(i);
    let c = ctx.clone();
    ctx.cache
        .get_or_load(key, move || async move {
            let (start, end) = c.meta.layout.cipher_range(i);
            let data = fetch_bytes(c.fetch.clone(), start, end).await?;
            let meta = c.meta.clone();
            let plain = tokio::task::spawn_blocking(move || meta.decrypt(i, &data)).await??;
            Ok(Bytes::from(plain))
        })
        .await
}

struct PlainState {
    ctx: Arc<EncryptedCtx>,
    next: u32,
    last: u32,
    start: u64,
    end: u64,
    /// 调用方已取到的首块
    first: Option<Bytes>,
    /// 后台预取的下一块；流被 drop（seek / 关闭）时随之取消
    prefetch: Option<AbortOnDropHandle<Result<Bytes>>>,
    /// 正在边下边解输出的块
    progressive: Option<futures::stream::BoxStream<'static, Result<Bytes>>>,
    failed: bool,
}

/// 按顺序输出明文闭区间 `[start, end]`；`first` 是已经取到的首块（块 `start / C`），没有则自行获取。
///
/// 每块依次：缓存命中 → 等后台预取 → 边下边解（允许时）→ 整块下载校验后输出。
/// 整块输出时后台预取下一块；下一块会边下边解时不预取（起播只差一次请求延迟，
/// 预取反而和当前块抢带宽）。出错后结束整个流
pub fn plain_range_stream(
    ctx: Arc<EncryptedCtx>,
    start: u64,
    end: u64,
    first: Option<Bytes>,
) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    let layout = &ctx.meta.layout;
    let state = PlainState {
        next: layout.chunk_index(start),
        last: layout.chunk_index(end),
        ctx,
        start,
        end,
        first,
        prefetch: None,
        progressive: None,
        failed: false,
    };
    fn io_err(e: anyhow::Error) -> std::io::Error {
        std::io::Error::other(format!("{:#}", e))
    }
    futures::stream::unfold(state, |mut st| async move {
        loop {
            if st.failed {
                return None;
            }
            if let Some(stream) = st.progressive.as_mut() {
                match stream.next().await {
                    Some(Ok(part)) => return Some((Ok(part), st)),
                    Some(Err(e)) => {
                        st.failed = true;
                        return Some((Err(io_err(e)), st));
                    }
                    None => {
                        st.progressive = None;
                        continue;
                    }
                }
            }
            if st.next > st.last {
                return None;
            }
            let i = st.next;
            st.next = i + 1;
            let layout = &st.ctx.meta.layout;
            let base = layout.plain_start(i);
            let from = st.start.max(base) - base;
            let to = st.end.min(base + layout.plain_len(i) - 1) - base;

            let chunk = if let Some(chunk) = st.first.take() {
                Ok(chunk)
            } else if let Some(task) = st.prefetch.take() {
                task.await
                    .unwrap_or_else(|e| Err(anyhow!("预取任务异常结束: {}", e)))
            } else if let Some(chunk) = st.ctx.cache.get(&st.ctx.chunk_key(i)) {
                Ok(chunk)
            } else if let Some((k, algorithm, tentative)) = st.ctx.stream_key() {
                debug!(
                    "边下边解: fs_id={}, 块={}, 试探密钥={}",
                    st.ctx.fetch.fs_id, i, tentative
                );
                let stream =
                    progressive::chunk_stream(st.ctx.clone(), i, from, to, k, algorithm, tentative);
                st.progressive = Some(stream.boxed());
                continue;
            } else {
                load_chunk(st.ctx.clone(), i).await
            };
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(e) => {
                    st.failed = true;
                    return Some((Err(io_err(e)), st));
                }
            };
            if i < st.last && !st.ctx.will_stream_progressively(i + 1) {
                st.prefetch = Some(AbortOnDropHandle::new(tokio::spawn(load_chunk(
                    st.ctx.clone(),
                    i + 1,
                ))));
            }
            return Some((Ok(chunk.slice(from as usize..=to as usize)), st));
        }
    })
}

/// 按明文开头的魔数嗅探类型，返回 (MIME, 扩展名)；没有 snapshot、拿不到原始文件名时用
pub fn sniff_type(head: &[u8]) -> Option<(&'static str, &'static str)> {
    let at = |offset: usize, magic: &[u8]| head.get(offset..offset + magic.len()) == Some(magic);
    if at(4, b"ftyp") {
        return Some(if at(8, b"qt") {
            ("video/quicktime", "mov")
        } else {
            ("video/mp4", "mp4")
        });
    }
    if at(0, &[0x1A, 0x45, 0xDF, 0xA3]) {
        let webm = head[..head.len().min(64)].windows(4).any(|w| w == b"webm");
        return Some(if webm {
            ("video/webm", "webm")
        } else {
            ("video/x-matroska", "mkv")
        });
    }
    if at(0, b"ID3") || at(0, &[0xFF, 0xFB]) || at(0, &[0xFF, 0xF3]) {
        return Some(("audio/mpeg", "mp3"));
    }
    if at(0, b"RIFF") && at(8, b"WEBP") {
        return Some(("image/webp", "webp"));
    }
    const TABLE: &[(&[u8], &str, &str)] = &[
        (b"fLaC", "audio/flac", "flac"),
        (b"OggS", "audio/ogg", "ogg"),
        (b"%PDF", "application/pdf", "pdf"),
        (&[0x89, 0x50, 0x4E, 0x47], "image/png", "png"),
        (&[0xFF, 0xD8, 0xFF], "image/jpeg", "jpg"),
        (b"GIF8", "image/gif", "gif"),
    ];
    TABLE
        .iter()
        .find(|(magic, _, _)| at(0, magic))
        .map(|(_, mime, ext)| (*mime, *ext))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::encryption::service::HEADER_LEN;
    use aes_gcm::aead::{Aead, KeyInit};

    pub(crate) const KEY: [u8; 32] = [7u8; 32];

    /// 按加密文件格式生成密文：块大小可调，算法可选；`header_algorithm` 是写进文件头的字节
    pub(crate) fn encrypt(
        plain: &[u8],
        chunk_size: usize,
        key: &[u8; 32],
        algorithm: EncryptionAlgorithm,
        header_algorithm: u8,
    ) -> Vec<u8> {
        let master_nonce = [3u8; 12];
        let chunks: Vec<&[u8]> = plain.chunks(chunk_size).collect();
        let mut out = vec![0xA3, 0x7F, 0x2C, 0x91, 0xE4, 0x5B, header_algorithm];
        out.extend_from_slice(&master_nonce);
        out.extend_from_slice(&(plain.len() as u64).to_le_bytes());
        out.extend_from_slice(&(chunks.len() as u32).to_le_bytes());
        for (i, chunk) in chunks.iter().enumerate() {
            let nonce = derive_chunk_nonce(&master_nonce, i as u32);
            let ct = match algorithm {
                EncryptionAlgorithm::Aes256Gcm => aes_gcm::Aes256Gcm::new_from_slice(key)
                    .unwrap()
                    .encrypt(aes_gcm::Nonce::from_slice(&nonce), *chunk)
                    .unwrap(),
                EncryptionAlgorithm::ChaCha20Poly1305 => {
                    chacha20poly1305::ChaCha20Poly1305::new_from_slice(key)
                        .unwrap()
                        .encrypt(chacha20poly1305::Nonce::from_slice(&nonce), *chunk)
                        .unwrap()
                }
            };
            out.extend_from_slice(&nonce);
            out.extend_from_slice(&(ct.len() as u32).to_le_bytes());
            out.extend_from_slice(&ct);
        }
        out
    }

    pub(crate) fn plain(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 % 253) as u8).collect()
    }

    fn candidates(keys: &[(u32, [u8; 32])]) -> Vec<KeyCandidate> {
        keys.iter()
            .map(|(v, k)| KeyCandidate {
                key_version: *v,
                key: *k,
            })
            .collect()
    }

    fn layout_of(cipher: &[u8]) -> Result<EncryptedLayout, EncryptedError> {
        let probe = &cipher[..(PROBE_LEN as usize).min(cipher.len())];
        EncryptedLayout::from_probe(probe, cipher.len() as u64)
    }

    /// 逐块解密整个文件
    fn decrypt_all(meta: &EncryptedMeta, cipher: &[u8]) -> Result<Vec<u8>, EncryptedError> {
        let mut out = Vec::new();
        for i in 0..meta.layout.total_chunks {
            let (s, e) = meta.layout.cipher_range(i);
            out.extend(meta.decrypt(i, &cipher[s as usize..=e as usize])?);
        }
        Ok(out)
    }

    #[test]
    fn test_layout_regular_files() {
        for (len, chunk, expect_chunks) in [(2500, 1000, 3), (3000, 1000, 3), (10, 1000, 1)] {
            let cipher = encrypt(&plain(len), chunk, &KEY, EncryptionAlgorithm::Aes256Gcm, 0);
            let layout = layout_of(&cipher).unwrap();
            assert_eq!(layout.total_chunks, expect_chunks, "{len}");
            assert_eq!(layout.original_size, len as u64);
            let last = layout.total_chunks - 1;
            assert_eq!(
                layout.cipher_range(last).1,
                cipher.len() as u64 - 1,
                "{len}"
            );
        }
        let layout = layout_of(&encrypt(
            &plain(2500),
            1000,
            &KEY,
            EncryptionAlgorithm::Aes256Gcm,
            0,
        ))
        .unwrap();
        assert_eq!(layout.chunk_size, 1000);
        assert_eq!(
            layout.cipher_range(1),
            (HEADER_LEN + 1032, HEADER_LEN + 2 * 1032 - 1)
        );
        assert_eq!(layout.plain_len(2), 500);

        // 空文件：只有文件头
        let empty = encrypt(&[], 1000, &KEY, EncryptionAlgorithm::Aes256Gcm, 0);
        let layout = layout_of(&empty).unwrap();
        assert_eq!((layout.total_chunks, layout.original_size), (0, 0));
    }

    #[test]
    fn test_layout_rejects_irregular_or_invalid() {
        let mut cipher = encrypt(&plain(2500), 1000, &KEY, EncryptionAlgorithm::Aes256Gcm, 0);
        // 网盘大小与文件头推算不符
        assert_eq!(
            EncryptedLayout::from_probe(&cipher[..PROBE_LEN as usize], cipher.len() as u64 + 1),
            Err(EncryptedError::Irregular)
        );
        // 块 0 比规定的短（short read）：反推出的 C 与 original_size / total_chunks 矛盾
        cipher[HEADER_LEN as usize + 12..HEADER_LEN as usize + 16]
            .copy_from_slice(&(500u32 + 16).to_le_bytes());
        assert_eq!(layout_of(&cipher), Err(EncryptedError::Irregular));
        // 魔数不对
        assert_eq!(layout_of(&[0u8; 47]), Err(EncryptedError::InvalidFormat));
    }

    #[test]
    fn test_verify_chunk_header_detects_misalignment() {
        let cipher = encrypt(&plain(2500), 1000, &KEY, EncryptionAlgorithm::Aes256Gcm, 0);
        let layout = layout_of(&cipher).unwrap();
        let (s, _) = layout.cipher_range(1);
        let s = s as usize;
        assert!(layout.verify_chunk_header(1, &cipher[s..s + 16]).is_ok());
        // 错位 1 字节
        assert_eq!(
            layout.verify_chunk_header(1, &cipher[s + 1..s + 17]),
            Err(EncryptedError::Irregular)
        );
        // 块序号对不上（nonce 不同）
        assert_eq!(
            layout.verify_chunk_header(2, &cipher[s..s + 16]),
            Err(EncryptedError::Irregular)
        );
    }

    #[test]
    fn test_decrypt_with_key_fallback_and_algorithm_fallback() {
        let data = plain(2500);
        let other = [9u8; 32];

        // snapshot 记录的版本（9）不对：回退到其他候选密钥
        let cipher = encrypt(&data, 1000, &KEY, EncryptionAlgorithm::Aes256Gcm, 0);
        let meta = EncryptedMeta::new(
            layout_of(&cipher).unwrap(),
            candidates(&[(9, other), (1, KEY)]),
        );
        assert_eq!(decrypt_all(&meta, &cipher).unwrap(), data);
        assert_eq!(
            meta.confirmed.get(),
            Some(&(1, EncryptionAlgorithm::Aes256Gcm))
        );

        // 头部写 AES 但数据是 ChaCha：AES 全部失败后改用 ChaCha
        let cipher = encrypt(&data, 1000, &KEY, EncryptionAlgorithm::ChaCha20Poly1305, 0);
        let meta = EncryptedMeta::new(layout_of(&cipher).unwrap(), candidates(&[(1, KEY)]));
        assert_eq!(decrypt_all(&meta, &cipher).unwrap(), data);

        // 头部写 ChaCha（1）但数据是 AES：照样能解
        let cipher = encrypt(&data, 1000, &KEY, EncryptionAlgorithm::Aes256Gcm, 1);
        let meta = EncryptedMeta::new(layout_of(&cipher).unwrap(), candidates(&[(1, KEY)]));
        assert_eq!(decrypt_all(&meta, &cipher).unwrap(), data);

        // 没有能用的密钥
        let meta = EncryptedMeta::new(layout_of(&cipher).unwrap(), candidates(&[(1, other)]));
        assert_eq!(
            decrypt_all(&meta, &cipher),
            Err(EncryptedError::KeyNotFound)
        );
    }

    #[test]
    fn test_tampered_chunk_after_confirmation_is_corrupt() {
        let data = plain(2500);
        let mut cipher = encrypt(&data, 1000, &KEY, EncryptionAlgorithm::Aes256Gcm, 0);
        let meta = EncryptedMeta::new(layout_of(&cipher).unwrap(), candidates(&[(1, KEY)]));
        let (s0, e0) = meta.layout.cipher_range(0);
        meta.decrypt(0, &cipher[s0 as usize..=e0 as usize]).unwrap();

        let (s1, e1) = meta.layout.cipher_range(1);
        cipher[s1 as usize + 100] ^= 1;
        assert_eq!(
            meta.decrypt(1, &cipher[s1 as usize..=e1 as usize]),
            Err(EncryptedError::Corrupt(1))
        );
        // 数据被截断
        assert_eq!(
            meta.decrypt(0, &cipher[s0 as usize..e0 as usize]),
            Err(EncryptedError::Corrupt(0))
        );
    }

    /// 与生产加密实现（16MB 块）的格式兼容：块 0 满、块 1 只有几个字节
    #[test]
    fn test_compatible_with_encryption_service_output() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = (dir.path().join("a.bin"), dir.path().join("a.dat"));
        let data = plain(16 * 1024 * 1024 + 7);
        std::fs::write(&src, &data).unwrap();
        crate::encryption::EncryptionService::new(KEY, EncryptionAlgorithm::Aes256Gcm)
            .encrypt_file_chunked(&src, &dst)
            .unwrap();
        let cipher = std::fs::read(&dst).unwrap();

        let meta = EncryptedMeta::new(layout_of(&cipher).unwrap(), candidates(&[(1, KEY)]));
        assert_eq!(meta.layout.chunk_size, 16 * 1024 * 1024);
        assert_eq!(meta.layout.total_chunks, 2);
        assert_eq!(decrypt_all(&meta, &cipher).unwrap(), data);
    }

    #[test]
    fn test_key_candidates_order() {
        let dir = tempfile::tempdir().unwrap();
        let store = EncryptionConfigStore::new(dir.path());
        let b64 = |k: [u8; 32]| base64::engine::general_purpose::STANDARD.encode(k);
        let mut config = store
            .create_new_key(b64([1; 32]), EncryptionAlgorithm::Aes256Gcm)
            .unwrap();
        config.current.key_version = 3;
        let mut old = config.current.clone();
        old.key_version = 2;
        old.master_key = b64([2; 32]);
        let mut bad = old.clone();
        bad.key_version = 1;
        bad.master_key = "not-base64!".into();
        config.history = vec![old, bad];
        store.save(&config).unwrap();

        let versions = |c: Vec<KeyCandidate>| c.iter().map(|c| c.key_version).collect::<Vec<_>>();
        assert_eq!(versions(key_candidates(Some(&store), None)), vec![3, 2]);
        assert_eq!(versions(key_candidates(Some(&store), Some(2))), vec![2, 3]);
        assert!(key_candidates(None, Some(2)).is_empty());
    }

    #[test]
    fn test_sniff_type() {
        let mut mp4 = vec![0, 0, 0, 0x20];
        mp4.extend_from_slice(b"ftypisom");
        assert_eq!(sniff_type(&mp4), Some(("video/mp4", "mp4")));
        let mut mov = vec![0, 0, 0, 0x14];
        mov.extend_from_slice(b"ftypqt  ");
        assert_eq!(sniff_type(&mov), Some(("video/quicktime", "mov")));
        let mut webm = vec![0x1A, 0x45, 0xDF, 0xA3, 0x9F, 0x42, 0x82, 0x84];
        webm.extend_from_slice(b"webm");
        assert_eq!(sniff_type(&webm), Some(("video/webm", "webm")));
        assert_eq!(
            sniff_type(&[0x1A, 0x45, 0xDF, 0xA3, 0, 0]),
            Some(("video/x-matroska", "mkv"))
        );
        assert_eq!(sniff_type(b"ID3\x04"), Some(("audio/mpeg", "mp3")));
        assert_eq!(
            sniff_type(b"RIFF\0\0\0\0WEBPVP8 "),
            Some(("image/webp", "webp"))
        );
        assert_eq!(sniff_type(b"%PDF-1.7"), Some(("application/pdf", "pdf")));
        assert_eq!(
            sniff_type(&[0xFF, 0xD8, 0xFF, 0xE0]),
            Some(("image/jpeg", "jpg"))
        );
        assert_eq!(sniff_type(b"hello"), None);
        assert_eq!(sniff_type(b""), None);
    }

    /// 端到端：模拟 CDN 提供密文，明文任意区间（跨块、块内、尾部）都与原文逐字节一致，
    /// 每块只下载一次（缓存 + 预取共享）
    #[tokio::test]
    async fn test_plain_range_stream_over_fake_cdn() {
        use crate::stream::fetcher::test_support::{spawn_fake_cdn, test_ctx};

        let data = plain(2_500_000);
        let cipher = encrypt(&data, 1_000_000, &KEY, EncryptionAlgorithm::Aes256Gcm, 0);
        let (base, _, range_starts) = spawn_fake_cdn(Arc::new(cipher.clone())).await;
        let fetch = test_ctx(&base, &["good"]);

        let meta = open_meta(fetch.clone(), cipher.len() as u64, candidates(&[(1, KEY)]))
            .await
            .unwrap();
        let ctx = Arc::new(EncryptedCtx {
            fetch,
            meta: Arc::new(meta),
            cache: Arc::new(ChunkCache::new(8 * 1024 * 1024)),
            progressive: false,
        });

        for (s, e) in [
            (0u64, 2_499_999u64),
            (999_990, 1_000_010),
            (2_400_000, 2_499_999),
            (5, 5),
        ] {
            let first = load_chunk(ctx.clone(), ctx.meta.layout.chunk_index(s))
                .await
                .unwrap();
            let mut out = Vec::new();
            let mut stream = Box::pin(plain_range_stream(ctx.clone(), s, e, Some(first)));
            while let Some(part) = stream.next().await {
                out.extend_from_slice(&part.unwrap());
            }
            assert_eq!(out, data[s as usize..=e as usize], "{s}-{e}");
        }

        // 3 个块各从块头开始下载一次（加上 47 字节探测），之后全部命中缓存
        let chunk_starts: Vec<u64> = (0..3).map(|i| ctx.meta.layout.cipher_range(i).0).collect();
        let starts = range_starts.lock().unwrap().clone();
        for s in chunk_starts {
            assert_eq!(starts.iter().filter(|x| **x == s).count(), 1, "{starts:?}");
        }
    }

    /// 块不规整的文件在流中途被识别出来时报错结束，不输出错位解密的数据
    #[tokio::test]
    async fn test_irregular_chunk_fails_load() {
        use crate::stream::fetcher::test_support::{spawn_fake_cdn, test_ctx};

        let data = plain(2_500);
        let mut cipher = encrypt(&data, 1000, &KEY, EncryptionAlgorithm::Aes256Gcm, 0);
        // 篡改块 1 的 nonce：模拟错位
        let s1 = (HEADER_LEN + 1032) as usize;
        cipher[s1] ^= 0xFF;
        let (base, _, _) = spawn_fake_cdn(Arc::new(cipher.clone())).await;
        let fetch = test_ctx(&base, &["good"]);
        let meta = open_meta(fetch.clone(), cipher.len() as u64, candidates(&[(1, KEY)]))
            .await
            .unwrap();
        let ctx = Arc::new(EncryptedCtx {
            fetch,
            meta: Arc::new(meta),
            cache: Arc::new(ChunkCache::new(0)),
            progressive: false,
        });
        let err = load_chunk(ctx, 1).await.unwrap_err();
        assert_eq!(
            err.downcast_ref::<EncryptedError>(),
            Some(&EncryptedError::Irregular)
        );
    }
}
