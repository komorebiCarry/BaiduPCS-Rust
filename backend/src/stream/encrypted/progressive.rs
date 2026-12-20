//! 边下边解（只用于音视频在线播放，`stream.progressive_decrypt` 开启时）
//!
//! AEAD 要整块到齐才能校验 tag，先校验后输出时首字节至少要等一整块（约 16MB）下载完。
//! 但两种算法的加密部分本质上都是流密码：
//! - AES-256-GCM（96 位 nonce）：明文从计数器块 `nonce ‖ 00000002` 开始，等价于 `Ctr32BE<Aes256>`
//! - ChaCha20-Poly1305（RFC 8439）：块计数器 0 用来生成 Poly1305 密钥，明文从计数器 1 开始，
//!   等价于 ChaCha20（IETF）从字节偏移 64 开始的密钥流
//!
//! 所以密文一边到达一边异或密钥流先输出，同时把原始密文攒下来；整块到齐后交给 aes-gcm /
//! chacha20poly1305 的 AEAD 实现（`decrypt_chunk`）校验 tag，通过的明文放进 ChunkCache，
//! 往回拖动时直接命中。不自己组合 GHASH / Poly1305。
//!
//! **取舍**：tag 校验之前，未认证的明文已经发给了浏览器。被篡改 / 损坏时最坏是花屏一帧然后断流，
//! 对播放可以接受。因此这里的代码：
//! - 只用于音视频的在线播放；图片、PDF、文本预览不用（文件小，首字节延迟不是瓶颈，且会整体展示）
//! - **禁止**复用到下载 / 落盘解密：落盘必须先校验后写入
//!
//! 模块私有，不对 `stream::encrypted` 之外导出。

use std::sync::Arc;

use aes::Aes256;
use anyhow::{anyhow, Result};
use axum::body::Bytes;
use chacha20::ChaCha20;
use ctr::cipher::{KeyIvInit, StreamCipher, StreamCipherSeek};
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use tokio_util::bytes::BytesMut;
use tracing::{error, warn};

use super::{EncryptedCtx, EncryptedError, CHUNK_HEADER_LEN};
use crate::autobackup::config::EncryptionAlgorithm;
use crate::stream::fetcher::fetch_range_stream;

type Aes256Ctr32 = ctr::Ctr32BE<Aes256>;

/// ChaCha20-Poly1305 中明文对应的密钥流起点：块计数器 1（每块 64 字节）
const CHACHA_PLAINTEXT_OFFSET: u64 = 64;

/// 块内的密钥流：按块内明文偏移随机定位
enum Keystream {
    Aes(Box<Aes256Ctr32>),
    ChaCha(Box<ChaCha20>),
}

impl Keystream {
    fn new(algorithm: EncryptionAlgorithm, key: &[u8; 32], nonce: &[u8; 12]) -> Self {
        match algorithm {
            EncryptionAlgorithm::Aes256Gcm => {
                // GCM：J0 = nonce ‖ 00000001 留给 tag，明文从 inc32(J0) = nonce ‖ 00000002 开始
                let mut iv = [0u8; 16];
                iv[..12].copy_from_slice(nonce);
                iv[15] = 2;
                Keystream::Aes(Box::new(Aes256Ctr32::new(key.into(), &iv.into())))
            }
            EncryptionAlgorithm::ChaCha20Poly1305 => {
                Keystream::ChaCha(Box::new(ChaCha20::new(key.into(), nonce.into())))
            }
        }
    }

    /// 把块内明文偏移 `offset` 起的一段密文原地异或成（未认证的）明文
    fn apply_at(&mut self, offset: u64, buf: &mut [u8]) {
        match self {
            Keystream::Aes(c) => {
                c.seek(offset);
                c.apply_keystream(buf);
            }
            Keystream::ChaCha(c) => {
                c.seek(CHACHA_PLAINTEXT_OFFSET + offset);
                c.apply_keystream(buf);
            }
        }
    }
}

struct ChunkState {
    ctx: Arc<EncryptedCtx>,
    i: u32,
    /// 要输出的块内明文闭区间
    from: u64,
    to: u64,
    key_idx: usize,
    algorithm: EncryptionAlgorithm,
    /// 密钥尚未确认、在试探 snapshot 记录的版本
    tentative: bool,
    upstream: BoxStream<'static, Result<Bytes, std::io::Error>>,
    /// 块头 + 原始密文（tag 校验的输入，与异或出的明文分开）
    raw: BytesMut,
    keystream: Option<Keystream>,
    done: bool,
}

/// 边下边解地输出块 i 中块内明文偏移 `[from, to]` 的部分。
///
/// 区间的**最后一个字节扣下不发**，整块下完并校验 tag 之后才从认证过的明文里补发：
/// 响应带精确的 Content-Length，hyper 写满就结束响应并 drop 响应体，不会再 poll 到流尾，
/// 如果最后一段先发出去，校验（以及确认密钥、进缓存）就永远不会执行，篡改的数据也会被完整收下。
/// - 通过：确认密钥（试探时），明文放进缓存，补发最后一个字节
/// - 失败：不补发、报错结束（浏览器收到网络错误）。试探的密钥不对时改用全部候选重解，
///   找到正确密钥就确认并缓存，之后的请求照常边下边解；仍然失败说明数据损坏，
///   关闭这个文件的边下边解，之后走先校验后输出，由整块路径给出明确的错误
pub(super) fn chunk_stream(
    ctx: Arc<EncryptedCtx>,
    i: u32,
    from: u64,
    to: u64,
    key_idx: usize,
    algorithm: EncryptionAlgorithm,
    tentative: bool,
) -> impl Stream<Item = Result<Bytes>> + Send + 'static {
    let (start, end) = ctx.meta.layout.cipher_range(i);
    let state = ChunkState {
        upstream: fetch_range_stream(ctx.fetch.clone(), start, end).boxed(),
        raw: BytesMut::with_capacity((end - start + 1) as usize),
        ctx,
        i,
        from,
        to,
        key_idx,
        algorithm,
        tentative,
        keystream: None,
        done: false,
    };
    futures::stream::unfold(state, |mut st| async move {
        let hdr = CHUNK_HEADER_LEN as usize;
        loop {
            if st.done {
                return None;
            }
            match st.upstream.next().await {
                Some(Ok(part)) => {
                    let prev = st.raw.len();
                    st.raw.extend_from_slice(&part);
                    if st.keystream.is_none() {
                        if st.raw.len() < hdr {
                            continue;
                        }
                        // 块头不对（错位）时一个字节都不输出
                        if let Err(e) = st.ctx.meta.layout.verify_chunk_header(st.i, &st.raw[..hdr])
                        {
                            st.done = true;
                            return Some((Err(e.into()), st));
                        }
                        let nonce: [u8; 12] = st.raw[..12].try_into().unwrap();
                        let key = st.ctx.meta.key(st.key_idx);
                        st.keystream = Some(Keystream::new(st.algorithm, key, &nonce));
                    }
                    // 这次到达的数据中落在 [from, to) 内的部分（raw 下标 = 块头 + 块内偏移）；
                    // 偏移 to 的字节留到校验通过后再发
                    let lo = prev.max(hdr + st.from as usize);
                    let hi = st.raw.len().min(hdr + st.to as usize);
                    if lo < hi {
                        let mut out = st.raw[lo..hi].to_vec();
                        let keystream = st.keystream.as_mut().unwrap();
                        keystream.apply_at((lo - hdr) as u64, &mut out);
                        return Some((Ok(Bytes::from(out)), st));
                    }
                }
                Some(Err(e)) => {
                    st.done = true;
                    return Some((Err(e.into()), st));
                }
                None => {
                    st.done = true;
                    let to = st.to as usize;
                    let last = verify(&mut st).await.map(|plain| plain.slice(to..=to));
                    return Some((last, st));
                }
            }
        }
    })
}

/// 整块到齐：用 AEAD 校验 tag，通过的明文进缓存并返回
async fn verify(st: &mut ChunkState) -> Result<Bytes> {
    let meta = st.ctx.meta.clone();
    let (i, k, algorithm, tentative) = (st.i, st.key_idx, st.algorithm, st.tentative);
    // 传输问题（fetcher 本应已报错）不能当成 tag 失败去关闭边下边解
    let (start, end) = meta.layout.cipher_range(i);
    if st.raw.len() as u64 != end - start + 1 {
        return Err(anyhow!("加密块 {} 下载不完整", i));
    }
    let raw = std::mem::take(&mut st.raw).freeze();
    let checked = tokio::task::spawn_blocking(move || {
        match meta.decrypt_as(i, &raw, k, algorithm) {
            Ok(plain) => Ok((plain, true)),
            // 试探的密钥 / 算法不对：用全部候选重解（会确认找到的密钥）
            Err(EncryptedError::Corrupt(_)) if tentative => {
                meta.decrypt(i, &raw).map(|plain| (plain, false))
            }
            Err(e) => Err(e),
        }
    })
    .await
    .map_err(|e| anyhow!("解密任务异常结束: {}", e))?;

    let (uid, fs_id) = (st.ctx.fetch.uid, st.ctx.fetch.fs_id);
    match checked {
        Ok((plain, verified)) => {
            if verified && tentative {
                st.ctx.meta.confirm(k, algorithm);
            }
            let plain = Bytes::from(plain);
            st.ctx.cache.insert(st.ctx.chunk_key(i), plain.clone());
            if verified {
                return Ok(plain);
            }
            warn!(
                "边下边解试探的密钥不对，已中止本次响应并改用确认后的密钥: uid={}, fs_id={}, 块={}",
                uid, fs_id, i
            );
            Err(anyhow!("加密块 {} 使用的密钥与记录不符，请重试", i))
        }
        Err(e) => {
            st.ctx.meta.disable_progressive();
            error!(
                "边下边解 tag 校验失败，已中止响应并关闭该文件的边下边解: uid={}, fs_id={}, 块={}, {}",
                uid, fs_id, i, e
            );
            Err(e.into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{encrypt, plain, KEY};
    use super::super::{open_meta, plain_range_stream, KeyCandidate};
    use super::*;
    use crate::encryption::service::HEADER_LEN;
    use crate::stream::chunk_cache::ChunkCache;
    use crate::stream::fetcher::test_support::{spawn_fake_cdn, test_ctx, RangeStarts};

    const AES: EncryptionAlgorithm = EncryptionAlgorithm::Aes256Gcm;
    const CHACHA: EncryptionAlgorithm = EncryptionAlgorithm::ChaCha20Poly1305;

    /// 密钥流与 AEAD 的输出一致：任意块内偏移（不对齐 16 / 64 字节）异或出的就是明文
    #[test]
    fn test_keystream_matches_aead_at_any_offset() {
        let data = plain(5000);
        for algorithm in [AES, CHACHA] {
            // 单块文件：块头紧跟在 31 字节文件头后面
            let cipher = encrypt(&data, 8000, &KEY, algorithm, 0);
            let h = HEADER_LEN as usize;
            let nonce: [u8; 12] = cipher[h..h + 12].try_into().unwrap();
            let ct = &cipher[h + 16..h + 16 + data.len()];
            for (from, to) in [(0, 4999), (5, 17), (63, 65), (999, 3001), (4999, 4999)] {
                let mut buf = ct[from..=to].to_vec();
                Keystream::new(algorithm, &KEY, &nonce).apply_at(from as u64, &mut buf);
                assert_eq!(buf, data[from..=to], "{algorithm:?} {from}-{to}");
            }
        }
    }

    async fn ctx_for(
        cipher: &[u8],
        keys: &[(u32, [u8; 32])],
        hinted: bool,
        progressive: bool,
    ) -> (Arc<EncryptedCtx>, RangeStarts) {
        let (base, _, range_starts) = spawn_fake_cdn(Arc::new(cipher.to_vec())).await;
        let fetch = test_ctx(&base, &["good"]);
        let candidates = keys
            .iter()
            .map(|(v, k)| KeyCandidate {
                key_version: *v,
                key: *k,
            })
            .collect();
        let meta = open_meta(fetch.clone(), cipher.len() as u64, candidates)
            .await
            .unwrap()
            .with_hinted_first(hinted);
        let ctx = Arc::new(EncryptedCtx {
            fetch,
            meta: Arc::new(meta),
            cache: Arc::new(ChunkCache::new(64 * 1024 * 1024)),
            progressive,
        });
        (ctx, range_starts)
    }

    /// 收集整个流；返回 (输出, 分片数, 是否以错误结束)
    async fn collect(
        stream: impl Stream<Item = Result<Bytes, std::io::Error>>,
    ) -> (Vec<u8>, usize, bool) {
        let mut stream = Box::pin(stream);
        let (mut out, mut parts) = (Vec::new(), 0);
        while let Some(item) = stream.next().await {
            match item {
                Ok(b) => {
                    out.extend_from_slice(&b);
                    parts += 1;
                }
                Err(_) => return (out, parts, true),
            }
        }
        (out, parts, false)
    }

    fn cached(ctx: &EncryptedCtx, i: u32) -> bool {
        ctx.cache.get(&ctx.chunk_key(i)).is_some()
    }

    /// 跨块任意区间逐字节正确、按到达分片输出；校验通过后确认试探的密钥，并把块放进缓存
    #[tokio::test]
    async fn test_progressive_range_stream_correct_and_cached() {
        let data = plain(2_500_000);
        for algorithm in [AES, CHACHA] {
            let cipher = encrypt(&data, 1_000_000, &KEY, algorithm, algorithm as u8);
            let (ctx, _) = ctx_for(&cipher, &[(1, KEY)], true, true).await;
            if algorithm == CHACHA {
                // 头部写 ChaCha 时不试探：模拟签发阶段已解过块 0 并确认
                assert!(ctx.stream_key().is_none());
                ctx.meta.confirm(0, CHACHA);
            }
            assert!(ctx.will_stream_progressively(0));

            let (s, e) = (999_990u64, 2_100_000u64);
            let (out, parts, failed) = collect(plain_range_stream(ctx.clone(), s, e, None)).await;
            assert!(!failed);
            assert_eq!(out, data[s as usize..=e as usize], "{algorithm:?}");
            // 不是每块一个分片：块 1 是随子请求到达分片输出的
            assert!(parts > 3, "{parts}");
            assert_eq!(ctx.meta.confirmed_choice(), Some((0, algorithm)));
            assert!((0..=2).all(|i| cached(&ctx, i)));
            assert!(!ctx.will_stream_progressively(1));
        }
    }

    /// 经真实 axum / hyper 以精确 Content-Length 发出 `[s, e]`，返回 (客户端收到的字节, 是否完整收到)。
    /// hyper 写满 Content-Length 就结束响应、drop 响应体，不会再 poll 到流的 None
    async fn serve_over_http(ctx: Arc<EncryptedCtx>, s: u64, e: u64) -> (Vec<u8>, bool) {
        use axum::http::header;
        let app = axum::Router::new().route(
            "/",
            axum::routing::get(move || {
                let ctx = ctx.clone();
                async move {
                    axum::response::Response::builder()
                        .status(206)
                        .header(header::CONTENT_LENGTH, e - s + 1)
                        .body(axum::body::Body::from_stream(plain_range_stream(
                            ctx, s, e, None,
                        )))
                        .unwrap()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let resp = reqwest::get(format!("http://{}/", addr)).await.unwrap();
        let mut body = resp.bytes_stream();
        let mut out = Vec::new();
        let mut complete = true;
        while let Some(part) = body.next().await {
            match part {
                Ok(b) => out.extend_from_slice(&b),
                Err(_) => {
                    complete = false;
                    break;
                }
            }
        }
        // 给服务端留出时间：如果 verify 在客户端收完之后才会执行，这里也能等到
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let complete = complete && out.len() as u64 == e - s + 1;
        (out, complete)
    }

    /// 响应的最后一块（含单块文件）：tag 校验必须在写满 Content-Length 之前完成，
    /// 否则 hyper drop 响应体后校验、确认密钥、进缓存都不会发生
    #[tokio::test]
    async fn test_last_chunk_verified_before_response_completes() {
        let data = plain(300_000);
        // 单块文件，跨多个分片到达
        let cipher = encrypt(&data, 1_000_000, &KEY, AES, 0);
        let (ctx, _) = ctx_for(&cipher, &[(1, KEY)], true, true).await;
        let (out, complete) = serve_over_http(ctx.clone(), 0, 299_999).await;
        assert!(complete);
        assert_eq!(out, data);
        assert_eq!(ctx.meta.confirmed_choice(), Some((0, AES)));
        assert!(cached(&ctx, 0));

        // 多块文件的块内区间（Range 在块中间结束）同样要校验
        let data = plain(2500);
        let cipher = encrypt(&data, 1000, &KEY, AES, 0);
        let (ctx, _) = ctx_for(&cipher, &[(1, KEY)], true, true).await;
        let (out, complete) = serve_over_http(ctx.clone(), 1200, 1500).await;
        assert!(complete);
        assert_eq!(out, data[1200..=1500]);
        assert!(cached(&ctx, 1));
    }

    /// 被篡改的最后一块：客户端绝不能完整收到响应
    #[tokio::test]
    async fn test_tampered_last_chunk_never_completes_response() {
        let data = plain(300_000);
        let mut cipher = encrypt(&data, 1_000_000, &KEY, AES, 0);
        cipher[HEADER_LEN as usize + 16 + 123_456] ^= 1;
        let (ctx, _) = ctx_for(&cipher, &[(1, KEY)], true, true).await;
        ctx.meta.confirm(0, AES);
        let (out, complete) = serve_over_http(ctx.clone(), 0, 299_999).await;
        assert!(!complete, "收到 {} 字节", out.len());
        assert!(!cached(&ctx, 0));
        assert!(ctx.stream_key().is_none());
    }

    /// 已缓存的块直接命中，不再下载
    #[tokio::test]
    async fn test_progressive_reuses_cached_chunks() {
        let data = plain(2500);
        let cipher = encrypt(&data, 1000, &KEY, AES, 0);
        let (ctx, range_starts) = ctx_for(&cipher, &[(1, KEY)], true, true).await;
        let (out, _, failed) = collect(plain_range_stream(ctx.clone(), 0, 2499, None)).await;
        assert!(!failed);
        assert_eq!(out, data);
        let before = range_starts.lock().unwrap().len();

        let (out, _, failed) = collect(plain_range_stream(ctx.clone(), 500, 2000, None)).await;
        assert!(!failed);
        assert_eq!(out, data[500..=2000]);
        assert_eq!(range_starts.lock().unwrap().len(), before);
    }

    /// 密文被篡改：块 1 的未认证数据已经先输出，整块到齐后 tag 失败、报错断流；
    /// 坏块不进缓存，此文件之后不再边下边解
    #[tokio::test]
    async fn test_tampered_chunk_aborts_and_disables_progressive() {
        let data = plain(2500);
        let mut cipher = encrypt(&data, 1000, &KEY, AES, 0);
        let s1 = (HEADER_LEN + 1032) as usize;
        cipher[s1 + 16 + 500] ^= 1;
        let (ctx, _) = ctx_for(&cipher, &[(1, KEY)], true, true).await;
        ctx.meta.confirm(0, AES);

        let (out, _, failed) = collect(plain_range_stream(ctx.clone(), 0, 2499, None)).await;
        assert!(failed);
        // 块 1 的最后一个字节扣下未发，块 2 没有输出
        assert_eq!(out.len(), 1999);
        assert!(cached(&ctx, 0));
        assert!(!cached(&ctx, 1));
        assert!(ctx.stream_key().is_none());

        // 之后走整块路径：块 1 校验失败时一个字节都不输出
        let (out, _, failed) = collect(plain_range_stream(ctx.clone(), 1000, 2499, None)).await;
        assert!(failed);
        assert!(out.is_empty());
    }

    /// 试探的 snapshot 密钥不对：本次断流，但用全部候选重解后确认了正确密钥并缓存，
    /// 之后照常边下边解
    #[tokio::test]
    async fn test_wrong_tentative_key_confirms_right_key() {
        let data = plain(2500);
        let cipher = encrypt(&data, 1000, &KEY, AES, 0);
        let (ctx, _) = ctx_for(&cipher, &[(9, [9u8; 32]), (1, KEY)], true, true).await;
        assert_eq!(ctx.stream_key(), Some((0, AES, true)));

        let (out, _, failed) = collect(plain_range_stream(ctx.clone(), 0, 2499, None)).await;
        assert!(failed);
        // 只输出了块 0（错误密钥解出的数据），且最后一个字节扣下未发
        assert_eq!(out.len(), 999);
        assert_eq!(ctx.meta.confirmed_choice(), Some((1, AES)));
        assert!(cached(&ctx, 0));
        assert_eq!(ctx.stream_key(), Some((1, AES, false)));

        let (out, _, failed) = collect(plain_range_stream(ctx.clone(), 0, 2499, None)).await;
        assert!(!failed);
        assert_eq!(out, data);
    }

    /// 块错位（块头 nonce 不对）：边下边解也一个字节都不输出
    #[tokio::test]
    async fn test_misaligned_chunk_outputs_nothing() {
        let mut cipher = encrypt(&plain(2500), 1000, &KEY, AES, 0);
        cipher[HEADER_LEN as usize] ^= 0xFF;
        let (ctx, _) = ctx_for(&cipher, &[(1, KEY)], true, true).await;
        let (out, _, failed) = collect(plain_range_stream(ctx.clone(), 0, 2499, None)).await;
        assert!(failed);
        assert!(out.is_empty());
    }

    /// 不试探的情形：没有 snapshot 版本、头部写 ChaCha（历史文件可能实际是 AES）、未开启边下边解
    #[tokio::test]
    async fn test_no_stream_key_without_hint_or_when_disabled() {
        let aes_file = encrypt(&plain(10), 1000, &KEY, AES, 0);
        let (ctx, _) = ctx_for(&aes_file, &[(1, KEY)], false, true).await;
        assert!(ctx.stream_key().is_none());

        let chacha_header = encrypt(&plain(10), 1000, &KEY, AES, CHACHA as u8);
        let (ctx, _) = ctx_for(&chacha_header, &[(1, KEY)], true, true).await;
        assert!(ctx.stream_key().is_none());

        let (ctx, _) = ctx_for(&aes_file, &[(1, KEY)], true, false).await;
        assert!(ctx.stream_key().is_none());
        ctx.meta.confirm(0, AES);
        assert!(ctx.stream_key().is_none());
        assert!(!ctx.will_stream_progressively(0));
    }
}
