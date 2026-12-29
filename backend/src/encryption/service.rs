//! 加密服务
//!
//! 提供 AES-256-GCM 和 ChaCha20-Poly1305 加密功能

use aes_gcm::{
    aead::{Aead, KeyInit, OsRng},
    Aes256Gcm, Nonce,
};
use anyhow::{anyhow, Result};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use rand::RngCore;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;

use crate::autobackup::config::EncryptionAlgorithm;

/// 加密文件魔数（伪随机字节，避免被识别为加密文件）
const MAGIC_V1: &[u8; 6] = &[0xA3, 0x7F, 0x2C, 0x91, 0xE4, 0x5B];

/// 默认分块大小：16MB
const DEFAULT_CHUNK_SIZE: usize = 16 * 1024 * 1024;

/// 加密文件扩展名（使用通用的 .dat 后缀，避免被识别）
pub const ENCRYPTED_FILE_EXTENSION: &str = ".dat";

/// 循环读取直到 `buf` 填满或遇到 EOF，返回实际读到的字节数
///
/// `Read::read` 不保证一次读满（NFS/SMB/FUSE 等挂载卷上会出现 short read），
/// 直接用单次 `read` 切块会让中间块长度不一致，破坏「块 i 偏移 = 头 + i × 定长块」的随机定位前提。
fn read_full<R: Read>(reader: &mut R, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

/// 每次读取前检查取消标志的 reader，用于中断耗时的分块加密
struct CancellableReader<R, C> {
    inner: R,
    is_cancelled: C,
}

impl<R: Read, C: Fn() -> bool> Read for CancellableReader<R, C> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if (self.is_cancelled)() {
            return Err(std::io::Error::other("Encryption cancelled"));
        }
        self.inner.read(buf)
    }
}

/// [`read_full`] 的异步版本
async fn read_full_async<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
) -> std::io::Result<usize> {
    use tokio::io::AsyncReadExt;

    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]).await {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

/// 读取下一块的 Nonce；在块边界恰好遇到 EOF 时返回 `Ok(false)`
///
/// 解密按「读到 EOF」而不是按文件头的 `total_chunks` 循环：历史上加密端发生过 short read 的文件，
/// 实际块数会多于文件头声明的块数，按 `total_chunks` 循环会静默丢弃尾部数据。
fn read_chunk_nonce<R: Read>(
    reader: &mut R,
    nonce: &mut [u8; 12],
    chunk_index: u32,
) -> Result<bool> {
    match read_full(reader, nonce)? {
        0 => Ok(false),
        12 => Ok(true),
        n => Err(anyhow!(
            "Chunk {} header truncated: expected 12 nonce bytes, got {}",
            chunk_index,
            n
        )),
    }
}

/// [`read_chunk_nonce`] 的异步版本
async fn read_chunk_nonce_async<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
    nonce: &mut [u8; 12],
    chunk_index: u32,
) -> Result<bool> {
    match read_full_async(reader, nonce).await? {
        0 => Ok(false),
        12 => Ok(true),
        n => Err(anyhow!(
            "Chunk {} header truncated: expected 12 nonce bytes, got {}",
            chunk_index,
            n
        )),
    }
}

/// 解密结束后校验明文总量与文件头记录的原始大小
///
/// - 少于原始大小：数据缺失，报错
/// - 多于原始大小：旧版加密不限制读取量，源文件在加密期间增长时会把增长部分也加密进去，
///   这些块同样通过了 AEAD 校验，属于真实数据，只记 warn 并全部保留（旧版解密同样会输出它们）
/// - 大小吻合但块数不一致：历史 short read 文件，只记 warn，数据已完整恢复
fn verify_decrypted_size(
    processed_bytes: u64,
    original_size: u64,
    chunks_read: u32,
    total_chunks: u32,
) -> Result<()> {
    if processed_bytes < original_size {
        return Err(anyhow!(
            "Decrypted size mismatch: header says {} bytes, got only {} bytes ({} chunks, header declares {})",
            original_size,
            processed_bytes,
            chunks_read,
            total_chunks
        ));
    }
    if processed_bytes > original_size {
        tracing::warn!(
            "加密文件解密出 {} 字节，多于文件头记录的 {} 字节（加密时源文件仍在增长），已全部保留",
            processed_bytes,
            original_size
        );
    } else if chunks_read != total_chunks {
        tracing::warn!(
            "加密文件实际块数 {} 与文件头声明的 {} 不一致（加密时发生过 short read），已按实际块完整解密",
            chunks_read,
            total_chunks
        );
    }
    Ok(())
}

/// 校验块头里的密文长度，防止损坏 / 篡改的长度字段触发超大内存分配
///
/// 解密会读到 EOF，声明块之后的任意字节都可能被当成块头解析，必须设上限。
fn check_ciphertext_len(
    ciphertext_len: usize,
    plain_chunk_size: usize,
    chunk_index: u32,
) -> Result<()> {
    // AEAD tag 16 字节
    let max_len = plain_chunk_size + 16;
    if ciphertext_len > max_len {
        return Err(anyhow!(
            "Chunk {} ciphertext length {} exceeds maximum {}",
            chunk_index,
            ciphertext_len,
            max_len
        ));
    }
    Ok(())
}

/// 加密结束后校验：实际读取的字节数必须等于开始时的文件大小
fn verify_encrypted_input_size(processed_bytes: u64, file_size: u64) -> Result<()> {
    if processed_bytes != file_size {
        return Err(anyhow!(
            "Source file changed during encryption: expected {} bytes, read {} bytes",
            file_size,
            processed_bytes
        ));
    }
    Ok(())
}

/// 文件头长度：magic 6 + algorithm 1 + master_nonce 12 + original_size 8 + total_chunks 4
pub(crate) const HEADER_LEN: u64 = 31;
/// 块头长度：chunk_nonce 12 + ct_len 4
pub(crate) const CHUNK_HEADER_LEN: u64 = 16;
/// AEAD tag 长度
pub(crate) const TAG_LEN: u64 = 16;

/// 分块加密文件的文件头
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EncryptedHeader {
    /// 文件头里写的算法字节，历史文件不可信（实际一律是 AES-256-GCM 写入，见 write_encrypted_chunks）
    pub algorithm_byte: u8,
    pub master_nonce: [u8; 12],
    pub original_size: u64,
    pub total_chunks: u32,
}

/// 解析文件头（至少 [`HEADER_LEN`] 字节）；魔数不符时报错
pub(crate) fn parse_header(buf: &[u8]) -> Result<EncryptedHeader> {
    if buf.len() < HEADER_LEN as usize {
        return Err(anyhow!(
            "Encrypted header truncated: {} bytes, need {}",
            buf.len(),
            HEADER_LEN
        ));
    }
    if &buf[..6] != MAGIC_V1 {
        return Err(anyhow!("Invalid encrypted file format"));
    }
    let mut master_nonce = [0u8; 12];
    master_nonce.copy_from_slice(&buf[7..19]);
    Ok(EncryptedHeader {
        algorithm_byte: buf[6],
        master_nonce,
        original_size: u64::from_le_bytes(buf[19..27].try_into().expect("8 bytes")),
        total_chunks: u32::from_le_bytes(buf[27..31].try_into().expect("4 bytes")),
    })
}

/// 派生块 Nonce：主 Nonce 最后 4 字节与块序号（LE）异或
pub(crate) fn derive_chunk_nonce(master_nonce: &[u8; 12], chunk_index: u32) -> [u8; 12] {
    let mut chunk_nonce = *master_nonce;
    let index_bytes = chunk_index.to_le_bytes();
    for i in 0..4 {
        chunk_nonce[8 + i] ^= index_bytes[i];
    }
    chunk_nonce
}

/// 用指定算法和密钥解密单个块的密文（含 tag）；tag 校验失败返回 Err
pub(crate) fn decrypt_chunk(
    algorithm: EncryptionAlgorithm,
    key: &[u8; 32],
    nonce: &[u8; 12],
    ciphertext: &[u8],
) -> Result<Vec<u8>> {
    match algorithm {
        EncryptionAlgorithm::Aes256Gcm => Aes256Gcm::new_from_slice(key)
            .map_err(|e| anyhow!("Failed to create cipher: {}", e))?
            .decrypt(Nonce::from_slice(nonce), ciphertext)
            .map_err(|e| anyhow!("Chunk decryption failed: {}", e)),
        EncryptionAlgorithm::ChaCha20Poly1305 => {
            use chacha20poly1305::{ChaCha20Poly1305, KeyInit as ChaChaKeyInit};
            ChaCha20Poly1305::new_from_slice(key)
                .map_err(|e| anyhow!("Failed to create cipher: {}", e))?
                .decrypt(chacha20poly1305::Nonce::from_slice(nonce), ciphertext)
                .map_err(|e| anyhow!("Chunk decryption failed: {}", e))
        }
    }
}

/// 加密服务
#[derive(Clone, Debug)]
pub struct EncryptionService {
    /// 主密钥（32 字节）
    master_key: [u8; 32],
    /// 加密算法
    algorithm: EncryptionAlgorithm,
}

impl EncryptionService {
    /// 创建新的加密服务
    pub fn new(master_key: [u8; 32], algorithm: EncryptionAlgorithm) -> Self {
        Self {
            master_key,
            algorithm,
        }
    }

    /// 从 Base64 密钥创建
    pub fn from_base64_key(key_base64: &str, algorithm: EncryptionAlgorithm) -> Result<Self> {
        let key_bytes = BASE64.decode(key_base64)?;
        if key_bytes.len() != 32 {
            return Err(anyhow!(
                "Invalid key length: expected 32, got {}",
                key_bytes.len()
            ));
        }

        let mut master_key = [0u8; 32];
        master_key.copy_from_slice(&key_bytes);

        Ok(Self::new(master_key, algorithm))
    }

    /// 生成新的主密钥
    pub fn generate_master_key() -> [u8; 32] {
        let mut key = [0u8; 32];
        OsRng.fill_bytes(&mut key);
        key
    }

    /// 生成主密钥并返回 Base64 编码
    pub fn generate_master_key_base64() -> String {
        let key = Self::generate_master_key();
        BASE64.encode(key)
    }

    /// 获取主密钥的 Base64 编码
    pub fn get_key_base64(&self) -> String {
        BASE64.encode(self.master_key)
    }

    /// 生成随机 Nonce
    fn generate_nonce() -> [u8; 12] {
        let mut nonce = [0u8; 12];
        OsRng.fill_bytes(&mut nonce);
        nonce
    }

    /// 加密数据（内存中）
    pub fn encrypt(&self, plaintext: &[u8]) -> Result<EncryptedData> {
        let nonce = Self::generate_nonce();

        match self.algorithm {
            EncryptionAlgorithm::Aes256Gcm => {
                let cipher = Aes256Gcm::new_from_slice(&self.master_key)
                    .map_err(|e| anyhow!("Failed to create cipher: {}", e))?;
                let nonce_obj = Nonce::from_slice(&nonce);
                let ciphertext = cipher
                    .encrypt(nonce_obj, plaintext)
                    .map_err(|e| anyhow!("Encryption failed: {}", e))?;

                Ok(EncryptedData {
                    ciphertext,
                    nonce,
                    algorithm: self.algorithm,
                    version: 1,
                })
            }
            EncryptionAlgorithm::ChaCha20Poly1305 => {
                use chacha20poly1305::{ChaCha20Poly1305, KeyInit as ChaChaKeyInit};
                let cipher = ChaCha20Poly1305::new_from_slice(&self.master_key)
                    .map_err(|e| anyhow!("Failed to create cipher: {}", e))?;
                let nonce_obj = chacha20poly1305::Nonce::from_slice(&nonce);
                let ciphertext = cipher
                    .encrypt(nonce_obj, plaintext)
                    .map_err(|e| anyhow!("Encryption failed: {}", e))?;

                Ok(EncryptedData {
                    ciphertext,
                    nonce,
                    algorithm: self.algorithm,
                    version: 1,
                })
            }
        }
    }

    /// 解密数据（内存中）
    pub fn decrypt(&self, encrypted: &EncryptedData) -> Result<Vec<u8>> {
        match encrypted.algorithm {
            EncryptionAlgorithm::Aes256Gcm => {
                let cipher = Aes256Gcm::new_from_slice(&self.master_key)
                    .map_err(|e| anyhow!("Failed to create cipher: {}", e))?;
                let nonce = Nonce::from_slice(&encrypted.nonce);
                let plaintext = cipher
                    .decrypt(nonce, encrypted.ciphertext.as_ref())
                    .map_err(|e| anyhow!("Decryption failed: {}", e))?;
                Ok(plaintext)
            }
            EncryptionAlgorithm::ChaCha20Poly1305 => {
                use chacha20poly1305::{ChaCha20Poly1305, KeyInit as ChaChaKeyInit};
                let cipher = ChaCha20Poly1305::new_from_slice(&self.master_key)
                    .map_err(|e| anyhow!("Failed to create cipher: {}", e))?;
                let nonce = chacha20poly1305::Nonce::from_slice(&encrypted.nonce);
                let plaintext = cipher
                    .decrypt(nonce, encrypted.ciphertext.as_ref())
                    .map_err(|e| anyhow!("Decryption failed: {}", e))?;
                Ok(plaintext)
            }
        }
    }

    /// 加密文件（分块模式，适合大文件）
    pub fn encrypt_file_chunked(
        &self,
        input_path: &Path,
        output_path: &Path,
    ) -> Result<EncryptionMetadata> {
        self.encrypt_file_chunked_with_progress(input_path, output_path, |_, _| {})
    }

    /// 加密文件（带进度回调）
    pub fn encrypt_file_with_progress<F>(
        &self,
        input_path: &Path,
        output_path: &Path,
        progress_callback: F,
    ) -> Result<EncryptionMetadata>
    where
        F: Fn(u64, u64),
    {
        self.encrypt_file_chunked_with_progress(input_path, output_path, progress_callback)
    }

    /// 可取消的 [`Self::encrypt_file_with_progress`]，取消后返回错误并删除半成品
    pub fn encrypt_file_with_progress_cancellable<F, C>(
        &self,
        input_path: &Path,
        output_path: &Path,
        progress_callback: F,
        is_cancelled: C,
    ) -> Result<EncryptionMetadata>
    where
        F: Fn(u64, u64),
        C: Fn() -> bool,
    {
        let inner = std::fs::File::open(input_path)?;
        let file_size = inner.metadata()?.len();
        let reader = CancellableReader {
            inner,
            is_cancelled,
        };
        self.encrypt_reader_chunked(reader, file_size, output_path, progress_callback)
    }

    /// 分块加密文件（带进度回调）
    fn encrypt_file_chunked_with_progress<F>(
        &self,
        input_path: &Path,
        output_path: &Path,
        progress_callback: F,
    ) -> Result<EncryptionMetadata>
    where
        F: Fn(u64, u64),
    {
        let input_file = std::fs::File::open(input_path)?;
        let file_size = input_file.metadata()?.len();
        self.encrypt_reader_chunked(input_file, file_size, output_path, progress_callback)
    }

    /// 从 reader 分块加密，恰好读取 `file_size` 字节
    ///
    /// 每块（最后一块除外）都读满 `DEFAULT_CHUNK_SIZE`，保证块大小规整；
    /// 读取量与 `file_size` 不一致（源文件在加密期间被截断）时报错，避免文件头与实际数据不符。
    /// 失败时删除已写出的半成品，避免调用方在错误路径上遗留临时文件。
    fn encrypt_reader_chunked<R: Read, F>(
        &self,
        reader: R,
        file_size: u64,
        output_path: &Path,
        progress_callback: F,
    ) -> Result<EncryptionMetadata>
    where
        F: Fn(u64, u64),
    {
        let output_file = BufWriter::new(std::fs::File::create(output_path)?);
        // write_encrypted_chunks 按值接收 writer，返回时已关闭文件，Windows 上才能删除
        let master_nonce =
            match self.write_encrypted_chunks(reader, file_size, output_file, progress_callback) {
                Ok(nonce) => nonce,
                Err(e) => {
                    let _ = std::fs::remove_file(output_path);
                    return Err(e);
                }
            };

        Ok(EncryptionMetadata {
            original_size: file_size,
            encrypted_size: output_path.metadata()?.len(),
            nonce: BASE64.encode(master_nonce),
            algorithm: EncryptionAlgorithm::Aes256Gcm,
            version: 1,
        })
    }

    /// 写出文件头和全部加密块，返回主 Nonce
    fn write_encrypted_chunks<R: Read, W: Write, F>(
        &self,
        reader: R,
        file_size: u64,
        mut output_file: W,
        progress_callback: F,
    ) -> Result<[u8; 12]>
    where
        F: Fn(u64, u64),
    {
        let total_chunks = (file_size as usize).div_ceil(DEFAULT_CHUNK_SIZE) as u32;

        // 生成主 Nonce
        let master_nonce = Self::generate_nonce();

        // 写入文件头
        // 分块加密固定使用 AES-256-GCM（见下方 cipher），头里写实际算法而不是 self.algorithm，
        // 否则配置为 ChaCha20 时头部会与数据不符，按头选算法的解密方（decrypt-cli）会失败
        output_file.write_all(MAGIC_V1)?;
        output_file.write_all(&[EncryptionAlgorithm::Aes256Gcm as u8])?;
        output_file.write_all(&master_nonce)?;
        output_file.write_all(&file_size.to_le_bytes())?;
        output_file.write_all(&total_chunks.to_le_bytes())?;

        // 分块加密（take 保证源文件在加密期间增长时也只读开始时的大小）
        let mut reader = reader.take(file_size);
        let mut buffer = vec![0u8; DEFAULT_CHUNK_SIZE];
        let mut chunk_index: u32 = 0;
        let mut processed_bytes: u64 = 0;

        let cipher = Aes256Gcm::new_from_slice(&self.master_key)
            .map_err(|e| anyhow!("Failed to create cipher: {}", e))?;

        // 初始进度回调
        progress_callback(0, file_size);

        loop {
            let bytes_read = read_full(&mut reader, &mut buffer)?;
            if bytes_read == 0 {
                break;
            }

            // 派生块 Nonce
            let chunk_nonce = Self::derive_chunk_nonce(&master_nonce, chunk_index);
            let nonce = Nonce::from_slice(&chunk_nonce);

            // 加密当前块
            let ciphertext = cipher
                .encrypt(nonce, &buffer[..bytes_read])
                .map_err(|e| anyhow!("Chunk {} encryption failed: {}", chunk_index, e))?;

            // 写入块 Nonce 和密文
            output_file.write_all(&chunk_nonce)?;
            output_file.write_all(&(ciphertext.len() as u32).to_le_bytes())?;
            output_file.write_all(&ciphertext)?;

            // 🔥 更新进度
            processed_bytes += bytes_read as u64;
            progress_callback(processed_bytes, file_size);

            chunk_index += 1;
        }

        verify_encrypted_input_size(processed_bytes, file_size)?;

        output_file.flush()?;

        Ok(master_nonce)
    }

    /// 解密文件（带进度回调）
    ///
    /// # 参数
    /// * `input_path` - 输入文件路径
    /// * `output_path` - 输出文件路径
    /// * `progress_callback` - 进度回调函数，参数为 (已处理字节数, 总字节数)
    pub fn decrypt_file_with_progress<F>(
        &self,
        input_path: &Path,
        output_path: &Path,
        progress_callback: F,
    ) -> Result<u64>
    where
        F: Fn(u64, u64),
    {
        self.decrypt_file_with_progress_cancellable(
            input_path,
            output_path,
            progress_callback,
            || false,
        )
    }

    /// Cooperative cancellation at encrypted-chunk boundaries. The caller must
    /// still join the blocking worker before removing its output file.
    pub fn decrypt_file_with_progress_cancellable<F, C>(
        &self,
        input_path: &Path,
        output_path: &Path,
        progress_callback: F,
        is_cancelled: C,
    ) -> Result<u64>
    where
        F: Fn(u64, u64),
        C: Fn() -> bool,
    {
        if is_cancelled() {
            return Err(anyhow!("Decryption cancelled"));
        }
        let mut input_file = BufReader::new(std::fs::File::open(input_path)?);

        // 读取魔数
        let mut magic = [0u8; 6];
        input_file.read_exact(&mut magic)?;

        if &magic != MAGIC_V1 {
            return Err(anyhow!("Invalid encrypted file format"));
        }

        self.decrypt_file_chunked_with_progress(
            input_file,
            output_path,
            progress_callback,
            is_cancelled,
        )
    }

    /// 解密分块加密文件（带进度回调）
    fn decrypt_file_chunked_with_progress<R: Read, F, C>(
        &self,
        mut reader: R,
        output_path: &Path,
        progress_callback: F,
        is_cancelled: C,
    ) -> Result<u64>
    where
        F: Fn(u64, u64),
        C: Fn() -> bool,
    {
        // 读取算法
        let mut algo = [0u8; 1];
        reader.read_exact(&mut algo)?;

        // 读取主 Nonce
        let mut master_nonce = [0u8; 12];
        reader.read_exact(&mut master_nonce)?;

        // 读取原始文件大小
        let mut size_bytes = [0u8; 8];
        reader.read_exact(&mut size_bytes)?;
        let original_size = u64::from_le_bytes(size_bytes);

        // 读取块数量
        let mut chunk_count_bytes = [0u8; 4];
        reader.read_exact(&mut chunk_count_bytes)?;
        let total_chunks = u32::from_le_bytes(chunk_count_bytes);

        if is_cancelled() {
            return Err(anyhow!("Decryption cancelled"));
        }
        let mut output_file = BufWriter::new(std::fs::File::create(output_path)?);
        let cipher = Aes256Gcm::new_from_slice(&self.master_key)
            .map_err(|e| anyhow!("Failed to create cipher: {}", e))?;

        let mut processed_bytes: u64 = 0;

        // 初始进度回调
        progress_callback(0, original_size);

        // 分块解密：读到 EOF 为止，不信任文件头的 total_chunks（见 read_chunk_nonce）
        let mut chunk_index: u32 = 0;
        loop {
            if is_cancelled() {
                return Err(anyhow!("Decryption cancelled"));
            }
            // 读取块 Nonce
            let mut chunk_nonce = [0u8; 12];
            if !read_chunk_nonce(&mut reader, &mut chunk_nonce, chunk_index)? {
                break;
            }

            // 读取密文长度
            let mut len_bytes = [0u8; 4];
            reader.read_exact(&mut len_bytes)?;
            let ciphertext_len = u32::from_le_bytes(len_bytes) as usize;
            check_ciphertext_len(ciphertext_len, DEFAULT_CHUNK_SIZE, chunk_index)?;

            // 读取密文
            let mut ciphertext = vec![0u8; ciphertext_len];
            reader.read_exact(&mut ciphertext)?;

            // 解密
            let nonce = Nonce::from_slice(&chunk_nonce);
            let plaintext = cipher
                .decrypt(nonce, ciphertext.as_ref())
                .map_err(|e| anyhow!("Chunk {} decryption failed: {}", chunk_index, e))?;

            output_file.write_all(&plaintext)?;

            // 🔥 更新进度
            processed_bytes += plaintext.len() as u64;
            progress_callback(processed_bytes, original_size);

            chunk_index += 1;
        }

        if is_cancelled() {
            return Err(anyhow!("Decryption cancelled"));
        }
        verify_decrypted_size(processed_bytes, original_size, chunk_index, total_chunks)?;
        output_file.flush()?;

        Ok(processed_bytes)
    }

    /// 解密文件
    pub fn decrypt_file(&self, input_path: &Path, output_path: &Path) -> Result<u64> {
        self.decrypt_file_with_progress_cancellable(input_path, output_path, |_, _| {}, || false)
    }

    /// 派生块 Nonce
    fn derive_chunk_nonce(master_nonce: &[u8; 12], chunk_index: u32) -> [u8; 12] {
        derive_chunk_nonce(master_nonce, chunk_index)
    }

    /// 检查文件是否为加密文件
    pub fn is_encrypted_file(path: &Path) -> Result<bool> {
        let mut file = std::fs::File::open(path)?;
        let mut magic = [0u8; 6];

        if file.read_exact(&mut magic).is_err() {
            return Ok(false);
        }

        Ok(&magic == MAGIC_V1)
    }

    /// 获取加密文件的格式版本
    /// 返回 None 如果不是加密文件，Some(1) 表示新格式
    pub fn get_encryption_version(path: &Path) -> Result<Option<u8>> {
        let mut file = std::fs::File::open(path)?;
        let mut magic = [0u8; 6];

        if file.read_exact(&mut magic).is_err() {
            return Ok(None);
        }

        if &magic == MAGIC_V1 {
            Ok(Some(1))
        } else {
            Ok(None)
        }
    }

    /// 获取加密文件信息（版本、原始大小）
    pub fn get_encrypted_file_info(path: &Path) -> Result<Option<(u8, u64)>> {
        let mut file = BufReader::new(std::fs::File::open(path)?);
        let mut magic = [0u8; 6];

        if file.read_exact(&mut magic).is_err() {
            return Ok(None);
        }

        if &magic != MAGIC_V1 {
            return Ok(None);
        }

        // 跳过算法字节
        let mut algo = [0u8; 1];
        file.read_exact(&mut algo)?;

        // 跳过 nonce
        let mut nonce = [0u8; 12];
        file.read_exact(&mut nonce)?;

        // 读取原始大小
        let mut size_bytes = [0u8; 8];
        file.read_exact(&mut size_bytes)?;
        let original_size = u64::from_le_bytes(size_bytes);

        Ok(Some((1, original_size)))
    }

    /// 生成加密文件名（UUID + .dat）
    /// 格式：<UUIDv4>.dat
    /// 示例：a1b2c3d4-e5f6-7890-abcd-ef1234567890.dat
    pub fn generate_encrypted_filename() -> String {
        format!("{}{}", uuid::Uuid::new_v4(), ENCRYPTED_FILE_EXTENSION)
    }

    /// 生成加密文件夹名（纯 UUID）
    /// 格式：<UUIDv4>
    /// 示例：a1b2c3d4-e5f6-7890-abcd-ef1234567890
    pub fn generate_encrypted_folder_name() -> String {
        uuid::Uuid::new_v4().to_string()
    }

    /// 判断文件夹名是否为加密文件夹（通过文件夹名判断）
    /// 检查文件夹名是否为有效的 UUID 格式
    pub fn is_encrypted_folder_name(folder_name: &str) -> bool {
        uuid::Uuid::parse_str(folder_name).is_ok()
    }

    /// 判断文件名是否为加密文件（通过文件名判断）
    /// 检查文件名是否为 UUID.dat 格式
    pub fn is_encrypted_filename(filename: &str) -> bool {
        filename
            .strip_suffix(ENCRYPTED_FILE_EXTENSION)
            .and_then(|stem| uuid::Uuid::parse_str(stem).ok())
            .is_some()
    }

    /// 从加密文件名提取 UUID
    /// 返回 None 如果文件名格式不正确
    pub fn extract_uuid_from_encrypted_name(filename: &str) -> Option<&str> {
        filename
            .strip_suffix(ENCRYPTED_FILE_EXTENSION)
            .filter(|stem| uuid::Uuid::parse_str(stem).is_ok())
    }
}

/// 加密数据
#[derive(Debug, Clone)]
pub struct EncryptedData {
    /// 密文
    pub ciphertext: Vec<u8>,
    /// Nonce
    pub nonce: [u8; 12],
    /// 算法
    pub algorithm: EncryptionAlgorithm,
    /// 版本
    pub version: u8,
}

/// 加密元数据
#[derive(Debug, Clone)]
pub struct EncryptionMetadata {
    /// 原始文件大小
    pub original_size: u64,
    /// 加密后文件大小
    pub encrypted_size: u64,
    /// Nonce（Base64）
    pub nonce: String,
    /// 算法
    pub algorithm: EncryptionAlgorithm,
    /// 版本
    pub version: u8,
}

/// 流式加密服务（异步版本，适合大文件）
///
/// 与 `EncryptionService` 的区别：
/// - 使用异步 I/O（tokio）
/// - 可配置分块大小
/// - 更低的内存占用
#[derive(Clone)]
pub struct StreamingEncryptionService {
    /// 主密钥（32 字节）
    master_key: [u8; 32],
    /// 加密算法
    algorithm: EncryptionAlgorithm,
    /// 分块大小（字节）
    chunk_size: usize,
}

impl StreamingEncryptionService {
    /// 创建新的流式加密服务
    pub fn new(master_key: [u8; 32], algorithm: EncryptionAlgorithm) -> Self {
        Self {
            master_key,
            algorithm,
            chunk_size: DEFAULT_CHUNK_SIZE,
        }
    }

    /// 创建带自定义分块大小的流式加密服务
    pub fn with_chunk_size(
        master_key: [u8; 32],
        algorithm: EncryptionAlgorithm,
        chunk_size: usize,
    ) -> Self {
        Self {
            master_key,
            algorithm,
            chunk_size,
        }
    }

    /// 从 Base64 密钥创建
    pub fn from_base64_key(key_base64: &str, algorithm: EncryptionAlgorithm) -> Result<Self> {
        let key_bytes = BASE64.decode(key_base64)?;
        if key_bytes.len() != 32 {
            return Err(anyhow!(
                "Invalid key length: expected 32, got {}",
                key_bytes.len()
            ));
        }

        let mut master_key = [0u8; 32];
        master_key.copy_from_slice(&key_bytes);

        Ok(Self::new(master_key, algorithm))
    }

    /// 获取分块大小
    pub fn chunk_size(&self) -> usize {
        self.chunk_size
    }

    /// 生成随机 Nonce
    fn generate_nonce() -> [u8; 12] {
        let mut nonce = [0u8; 12];
        OsRng.fill_bytes(&mut nonce);
        nonce
    }

    /// 派生块 Nonce（确保每块 Nonce 唯一）
    fn derive_chunk_nonce(master_nonce: &[u8; 12], chunk_index: u32) -> [u8; 12] {
        derive_chunk_nonce(master_nonce, chunk_index)
    }

    /// 流式加密大文件（异步）
    pub async fn encrypt_file_streaming(
        &self,
        input_path: &Path,
        output_path: &Path,
    ) -> Result<EncryptionMetadata> {
        self.encrypt_file_streaming_with_progress(input_path, output_path, |_, _| {})
            .await
    }

    /// 流式解密大文件（异步）
    pub async fn decrypt_file_streaming(
        &self,
        input_path: &Path,
        output_path: &Path,
    ) -> Result<u64> {
        self.decrypt_file_streaming_with_progress(input_path, output_path, |_, _| {})
            .await
    }

    /// 流式加密大文件（异步，带进度回调）
    pub async fn encrypt_file_streaming_with_progress<F>(
        &self,
        input_path: &Path,
        output_path: &Path,
        progress_callback: F,
    ) -> Result<EncryptionMetadata>
    where
        F: Fn(u64, u64) + Send + Sync,
    {
        use tokio::fs::File;
        use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};

        let input_file = File::open(input_path).await?;
        let file_size = input_file.metadata().await?.len();
        let total_chunks = (file_size as usize).div_ceil(self.chunk_size) as u32;

        let output_file = File::create(output_path).await?;

        // writer 移进 async 块，块结束即关闭文件；失败时删除半成品，Windows 上才能删除
        let written: Result<[u8; 12]> = async move {
            let mut writer = BufWriter::new(output_file);

            // 生成主 Nonce
            let master_nonce = Self::generate_nonce();

            // 写入文件头
            writer.write_all(MAGIC_V1).await?;
            writer.write_all(&[self.algorithm as u8]).await?;
            writer.write_all(&master_nonce).await?;
            writer.write_all(&file_size.to_le_bytes()).await?;
            writer.write_all(&total_chunks.to_le_bytes()).await?;

            // 分块加密（take 保证源文件在加密期间增长时也只读开始时的大小；
            // read_full_async 保证每块读满，块大小规整）
            let mut reader = input_file.take(file_size);
            let mut buffer = vec![0u8; self.chunk_size];
            let mut chunk_index: u32 = 0;
            let mut processed_bytes: u64 = 0;

            // 初始进度回调
            progress_callback(0, file_size);

            loop {
                let bytes_read = read_full_async(&mut reader, &mut buffer).await?;
                if bytes_read == 0 {
                    break;
                }

                // 派生块 Nonce
                let chunk_nonce = Self::derive_chunk_nonce(&master_nonce, chunk_index);

                // 加密当前块
                let ciphertext = match self.algorithm {
                    EncryptionAlgorithm::Aes256Gcm => {
                        let cipher = Aes256Gcm::new_from_slice(&self.master_key)
                            .map_err(|e| anyhow!("Failed to create cipher: {}", e))?;
                        let nonce = Nonce::from_slice(&chunk_nonce);
                        cipher.encrypt(nonce, &buffer[..bytes_read]).map_err(|e| {
                            anyhow!("Chunk {} encryption failed: {}", chunk_index, e)
                        })?
                    }
                    EncryptionAlgorithm::ChaCha20Poly1305 => {
                        use chacha20poly1305::{ChaCha20Poly1305, KeyInit as ChaChaKeyInit};
                        let cipher = ChaCha20Poly1305::new_from_slice(&self.master_key)
                            .map_err(|e| anyhow!("Failed to create cipher: {}", e))?;
                        let nonce = chacha20poly1305::Nonce::from_slice(&chunk_nonce);
                        cipher.encrypt(nonce, &buffer[..bytes_read]).map_err(|e| {
                            anyhow!("Chunk {} encryption failed: {}", chunk_index, e)
                        })?
                    }
                };

                // 写入块 Nonce 和密文长度和密文
                writer.write_all(&chunk_nonce).await?;
                writer
                    .write_all(&(ciphertext.len() as u32).to_le_bytes())
                    .await?;
                writer.write_all(&ciphertext).await?;

                // 🔥 更新进度
                processed_bytes += bytes_read as u64;
                progress_callback(processed_bytes, file_size);

                chunk_index += 1;
            }

            verify_encrypted_input_size(processed_bytes, file_size)?;

            writer.flush().await?;
            Ok(master_nonce)
        }
        .await;

        let master_nonce = match written {
            Ok(nonce) => nonce,
            Err(e) => {
                let _ = tokio::fs::remove_file(output_path).await;
                return Err(e);
            }
        };

        let encrypted_size = tokio::fs::metadata(output_path).await?.len();

        Ok(EncryptionMetadata {
            original_size: file_size,
            encrypted_size,
            nonce: BASE64.encode(master_nonce),
            algorithm: self.algorithm,
            version: 1,
        })
    }

    /// 流式解密大文件（异步，带进度回调）
    pub async fn decrypt_file_streaming_with_progress<F>(
        &self,
        input_path: &Path,
        output_path: &Path,
        progress_callback: F,
    ) -> Result<u64>
    where
        F: Fn(u64, u64) + Send + Sync,
    {
        use tokio::fs::File;
        use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};

        let input_file = File::open(input_path).await?;
        let mut reader = BufReader::new(input_file);

        // 读取魔数
        let mut magic = [0u8; 6];
        reader.read_exact(&mut magic).await?;

        if &magic != MAGIC_V1 {
            return Err(anyhow!("Invalid encrypted file format"));
        }

        // 读取算法
        let mut algo = [0u8; 1];
        reader.read_exact(&mut algo).await?;

        // 读取主 Nonce
        let mut master_nonce = [0u8; 12];
        reader.read_exact(&mut master_nonce).await?;

        // 读取原始文件大小
        let mut size_bytes = [0u8; 8];
        reader.read_exact(&mut size_bytes).await?;
        let original_size = u64::from_le_bytes(size_bytes);

        // 读取块数量
        let mut chunk_count_bytes = [0u8; 4];
        reader.read_exact(&mut chunk_count_bytes).await?;
        let total_chunks = u32::from_le_bytes(chunk_count_bytes);

        let output_file = File::create(output_path).await?;
        let mut writer = BufWriter::new(output_file);

        let mut processed_bytes: u64 = 0;

        // 初始进度回调
        progress_callback(0, original_size);

        // 分块解密：读到 EOF 为止，不信任文件头的 total_chunks（见 read_chunk_nonce）
        let mut chunk_index: u32 = 0;
        loop {
            // 读取块 Nonce
            let mut chunk_nonce = [0u8; 12];
            if !read_chunk_nonce_async(&mut reader, &mut chunk_nonce, chunk_index).await? {
                break;
            }

            // 读取密文长度
            let mut len_bytes = [0u8; 4];
            reader.read_exact(&mut len_bytes).await?;
            let ciphertext_len = u32::from_le_bytes(len_bytes) as usize;
            check_ciphertext_len(
                ciphertext_len,
                self.chunk_size.max(DEFAULT_CHUNK_SIZE),
                chunk_index,
            )?;

            // 读取密文
            let mut ciphertext = vec![0u8; ciphertext_len];
            reader.read_exact(&mut ciphertext).await?;

            // 解密
            let plaintext = match self.algorithm {
                EncryptionAlgorithm::Aes256Gcm => {
                    let cipher = Aes256Gcm::new_from_slice(&self.master_key)
                        .map_err(|e| anyhow!("Failed to create cipher: {}", e))?;
                    let nonce = Nonce::from_slice(&chunk_nonce);
                    cipher
                        .decrypt(nonce, ciphertext.as_ref())
                        .map_err(|e| anyhow!("Chunk {} decryption failed: {}", chunk_index, e))?
                }
                EncryptionAlgorithm::ChaCha20Poly1305 => {
                    use chacha20poly1305::{ChaCha20Poly1305, KeyInit as ChaChaKeyInit};
                    let cipher = ChaCha20Poly1305::new_from_slice(&self.master_key)
                        .map_err(|e| anyhow!("Failed to create cipher: {}", e))?;
                    let nonce = chacha20poly1305::Nonce::from_slice(&chunk_nonce);
                    cipher
                        .decrypt(nonce, ciphertext.as_ref())
                        .map_err(|e| anyhow!("Chunk {} decryption failed: {}", chunk_index, e))?
                }
            };

            writer.write_all(&plaintext).await?;

            // 🔥 更新进度
            processed_bytes += plaintext.len() as u64;
            progress_callback(processed_bytes, original_size);

            chunk_index += 1;
        }

        verify_decrypted_size(processed_bytes, original_size, chunk_index, total_chunks)?;
        writer.flush().await?;

        Ok(processed_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_encrypt_decrypt_aes256gcm() {
        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

        let plaintext = b"Hello, World!";
        let encrypted = service.encrypt(plaintext).unwrap();
        let decrypted = service.decrypt(&encrypted).unwrap();

        assert_eq!(plaintext.as_slice(), decrypted.as_slice());
        assert_eq!(encrypted.algorithm, EncryptionAlgorithm::Aes256Gcm);
        assert_eq!(encrypted.version, 1);
    }

    #[test]
    fn test_encrypt_decrypt_chacha20poly1305() {
        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::ChaCha20Poly1305);

        let plaintext = b"Hello, World! This is a test with ChaCha20-Poly1305.";
        let encrypted = service.encrypt(plaintext).unwrap();
        let decrypted = service.decrypt(&encrypted).unwrap();

        assert_eq!(plaintext.as_slice(), decrypted.as_slice());
        assert_eq!(encrypted.algorithm, EncryptionAlgorithm::ChaCha20Poly1305);
    }

    #[test]
    fn test_encrypt_decrypt_file_v1() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("test.txt");
        let encrypted_path = dir.path().join("test.bkup");
        let decrypted_path = dir.path().join("test_decrypted.txt");

        // 创建测试文件（小于 1GB，使用 v1 格式）
        std::fs::write(&input_path, "Hello, World! This is a test file.").unwrap();

        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

        // 加密
        let metadata = service
            .encrypt_file_chunked(&input_path, &encrypted_path)
            .unwrap();
        assert!(metadata.encrypted_size > 0);
        assert_eq!(metadata.version, 1); // v1 格式

        // 验证是加密文件
        assert!(EncryptionService::is_encrypted_file(&encrypted_path).unwrap());

        // 解密
        service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap();

        // 验证内容
        let original = std::fs::read_to_string(&input_path).unwrap();
        let decrypted = std::fs::read_to_string(&decrypted_path).unwrap();
        assert_eq!(original, decrypted);
    }

    #[test]
    fn test_encrypt_decrypt_file_chunked() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("test_chunked.bin");
        let encrypted_path = dir.path().join("test_chunked.bkup");
        let decrypted_path = dir.path().join("test_chunked_decrypted.bin");

        // 创建一个大于分块大小的测试文件（使用 20MB 测试分块）
        let test_data: Vec<u8> = (0..20 * 1024 * 1024).map(|i| (i % 256) as u8).collect();
        std::fs::write(&input_path, &test_data).unwrap();

        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

        // 使用分块加密
        let metadata = service
            .encrypt_file_chunked(&input_path, &encrypted_path)
            .unwrap();
        assert!(metadata.encrypted_size > 0);
        assert_eq!(metadata.version, 1); // 统一使用 v1 格式

        // 验证是加密文件
        assert!(EncryptionService::is_encrypted_file(&encrypted_path).unwrap());

        // 解密
        service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap();

        // 验证内容
        let decrypted = std::fs::read(&decrypted_path).unwrap();
        assert_eq!(test_data, decrypted);
    }

    #[test]
    fn test_derive_chunk_nonce_uniqueness() {
        let master_nonce = [1u8; 12];

        // 生成多个块 Nonce
        let nonce_0 = EncryptionService::derive_chunk_nonce(&master_nonce, 0);
        let nonce_1 = EncryptionService::derive_chunk_nonce(&master_nonce, 1);
        let nonce_2 = EncryptionService::derive_chunk_nonce(&master_nonce, 2);
        let nonce_max = EncryptionService::derive_chunk_nonce(&master_nonce, u32::MAX);

        // 验证所有 Nonce 都不同
        assert_ne!(nonce_0, nonce_1);
        assert_ne!(nonce_1, nonce_2);
        assert_ne!(nonce_0, nonce_2);
        assert_ne!(nonce_0, nonce_max);

        // 验证相同索引产生相同 Nonce
        let nonce_1_again = EncryptionService::derive_chunk_nonce(&master_nonce, 1);
        assert_eq!(nonce_1, nonce_1_again);
    }

    #[test]
    fn test_key_generation_randomness() {
        // 生成多个密钥，验证它们都不同
        let key1 = EncryptionService::generate_master_key();
        let key2 = EncryptionService::generate_master_key();
        let key3 = EncryptionService::generate_master_key();

        assert_ne!(key1, key2);
        assert_ne!(key2, key3);
        assert_ne!(key1, key3);

        // 验证密钥长度
        assert_eq!(key1.len(), 32);
    }

    #[test]
    fn test_key_base64_roundtrip() {
        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

        let key_base64 = service.get_key_base64();
        let service2 =
            EncryptionService::from_base64_key(&key_base64, EncryptionAlgorithm::Aes256Gcm)
                .unwrap();

        // 验证两个服务可以互相解密
        let plaintext = b"Test data for key roundtrip";
        let encrypted = service.encrypt(plaintext).unwrap();
        let decrypted = service2.decrypt(&encrypted).unwrap();

        assert_eq!(plaintext.as_slice(), decrypted.as_slice());
    }

    #[test]
    fn test_encrypted_filename_generation() {
        let filename1 = EncryptionService::generate_encrypted_filename();
        let filename2 = EncryptionService::generate_encrypted_filename();

        // 验证格式：UUID.dat
        assert!(filename1.ends_with(ENCRYPTED_FILE_EXTENSION));
        assert!(filename1.ends_with(".dat"));

        // 验证唯一性
        assert_ne!(filename1, filename2);

        // 验证是加密文件名
        assert!(EncryptionService::is_encrypted_filename(&filename1));
        assert!(EncryptionService::is_encrypted_filename(&filename2));
    }

    #[test]
    fn test_extract_uuid_from_encrypted_name() {
        let filename = "a1b2c3d4-e5f6-7890-abcd-ef1234567890.dat";
        let uuid = EncryptionService::extract_uuid_from_encrypted_name(filename);

        assert_eq!(uuid, Some("a1b2c3d4-e5f6-7890-abcd-ef1234567890"));

        // 测试无效文件名
        assert!(EncryptionService::extract_uuid_from_encrypted_name("invalid.txt").is_none());
        assert!(EncryptionService::extract_uuid_from_encrypted_name("not-a-uuid.dat").is_none());
    }

    #[test]
    fn test_is_encrypted_filename() {
        // 有效的加密文件名：UUID.dat
        assert!(EncryptionService::is_encrypted_filename(
            "a1b2c3d4-e5f6-7890-abcd-ef1234567890.dat"
        ));
        // 无效的文件名
        assert!(!EncryptionService::is_encrypted_filename("normal_file.txt"));
        assert!(!EncryptionService::is_encrypted_filename(
            "a1b2c3d4-e5f6-7890-abcd-ef1234567890.txt"
        ));
        assert!(!EncryptionService::is_encrypted_filename("not-a-uuid.dat"));
    }

    #[test]
    fn test_is_encrypted_file() {
        let dir = tempdir().unwrap();

        // 创建普通文件
        let normal_file = dir.path().join("normal.txt");
        std::fs::write(&normal_file, "This is a normal file").unwrap();
        assert!(!EncryptionService::is_encrypted_file(&normal_file).unwrap());

        // 创建加密文件
        let encrypted_file = dir.path().join("encrypted.bkup");
        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);
        service
            .encrypt_file_chunked(&normal_file, &encrypted_file)
            .unwrap();
        assert!(EncryptionService::is_encrypted_file(&encrypted_file).unwrap());
    }

    #[test]
    fn test_invalid_key_length() {
        let invalid_key = "dG9vX3Nob3J0"; // "too_short" in base64
        let result =
            EncryptionService::from_base64_key(invalid_key, EncryptionAlgorithm::Aes256Gcm);
        assert!(result.is_err());
    }

    #[test]
    fn test_decrypt_with_wrong_key() {
        let key1 = EncryptionService::generate_master_key();
        let key2 = EncryptionService::generate_master_key();

        let service1 = EncryptionService::new(key1, EncryptionAlgorithm::Aes256Gcm);
        let service2 = EncryptionService::new(key2, EncryptionAlgorithm::Aes256Gcm);

        let plaintext = b"Secret data";
        let encrypted = service1.encrypt(plaintext).unwrap();

        // 使用错误的密钥解密应该失败
        let result = service2.decrypt(&encrypted);
        assert!(result.is_err());
    }

    #[test]
    fn test_empty_file_encryption() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("empty.txt");
        let encrypted_path = dir.path().join("empty.bkup");
        let decrypted_path = dir.path().join("empty_decrypted.txt");

        // 创建空文件
        std::fs::write(&input_path, "").unwrap();

        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

        // 加密空文件
        let metadata = service
            .encrypt_file_chunked(&input_path, &encrypted_path)
            .unwrap();
        assert_eq!(metadata.original_size, 0);

        // 解密
        service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap();

        // 验证内容
        let decrypted = std::fs::read(&decrypted_path).unwrap();
        assert!(decrypted.is_empty());
    }

    #[test]
    fn test_large_data_encryption() {
        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

        // 测试 1MB 数据
        let plaintext: Vec<u8> = (0..1024 * 1024).map(|i| (i % 256) as u8).collect();
        let encrypted = service.encrypt(&plaintext).unwrap();
        let decrypted = service.decrypt(&encrypted).unwrap();

        assert_eq!(plaintext, decrypted);
    }

    // ==================== StreamingEncryptionService 测试 ====================

    #[tokio::test]
    async fn test_streaming_encrypt_decrypt_aes256gcm() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("streaming_test.txt");
        let encrypted_path = dir.path().join("streaming_test.bkup");
        let decrypted_path = dir.path().join("streaming_test_decrypted.txt");

        // 创建测试文件
        let test_data = "Hello, World! This is a streaming encryption test.";
        std::fs::write(&input_path, test_data).unwrap();

        let key = EncryptionService::generate_master_key();
        let service = StreamingEncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

        // 流式加密
        let metadata = service
            .encrypt_file_streaming(&input_path, &encrypted_path)
            .await
            .unwrap();
        assert!(metadata.encrypted_size > 0);
        assert_eq!(metadata.version, 1);
        assert_eq!(metadata.algorithm, EncryptionAlgorithm::Aes256Gcm);

        // 验证是加密文件
        assert!(EncryptionService::is_encrypted_file(&encrypted_path).unwrap());

        // 流式解密
        let original_size = service
            .decrypt_file_streaming(&encrypted_path, &decrypted_path)
            .await
            .unwrap();
        assert_eq!(original_size, test_data.len() as u64);

        // 验证内容
        let decrypted = std::fs::read_to_string(&decrypted_path).unwrap();
        assert_eq!(test_data, decrypted);
    }

    #[tokio::test]
    async fn test_streaming_encrypt_decrypt_chacha20() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("streaming_chacha_test.txt");
        let encrypted_path = dir.path().join("streaming_chacha_test.bkup");
        let decrypted_path = dir.path().join("streaming_chacha_test_decrypted.txt");

        // 创建测试文件
        let test_data = "ChaCha20-Poly1305 streaming encryption test data.";
        std::fs::write(&input_path, test_data).unwrap();

        let key = EncryptionService::generate_master_key();
        let service = StreamingEncryptionService::new(key, EncryptionAlgorithm::ChaCha20Poly1305);

        // 流式加密
        let metadata = service
            .encrypt_file_streaming(&input_path, &encrypted_path)
            .await
            .unwrap();
        assert_eq!(metadata.version, 1);
        assert_eq!(metadata.algorithm, EncryptionAlgorithm::ChaCha20Poly1305);

        // 流式解密
        service
            .decrypt_file_streaming(&encrypted_path, &decrypted_path)
            .await
            .unwrap();

        // 验证内容
        let decrypted = std::fs::read_to_string(&decrypted_path).unwrap();
        assert_eq!(test_data, decrypted);
    }

    #[tokio::test]
    async fn test_streaming_large_file_chunked() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("streaming_large.bin");
        let encrypted_path = dir.path().join("streaming_large.bkup");
        let decrypted_path = dir.path().join("streaming_large_decrypted.bin");

        // 创建一个大于分块大小的测试文件（使用小分块测试多块场景）
        // 使用 1MB 分块，创建 2.5MB 文件
        let chunk_size = 1024 * 1024; // 1MB
        let test_data: Vec<u8> = (0..(chunk_size * 2 + chunk_size / 2))
            .map(|i| (i % 256) as u8)
            .collect();
        std::fs::write(&input_path, &test_data).unwrap();

        let key = EncryptionService::generate_master_key();
        let service = StreamingEncryptionService::with_chunk_size(
            key,
            EncryptionAlgorithm::Aes256Gcm,
            chunk_size,
        );

        assert_eq!(service.chunk_size(), chunk_size);

        // 流式加密
        let metadata = service
            .encrypt_file_streaming(&input_path, &encrypted_path)
            .await
            .unwrap();
        assert_eq!(metadata.version, 1);
        assert_eq!(metadata.original_size, test_data.len() as u64);

        // 流式解密
        let original_size = service
            .decrypt_file_streaming(&encrypted_path, &decrypted_path)
            .await
            .unwrap();
        assert_eq!(original_size, test_data.len() as u64);

        // 验证内容
        let decrypted = std::fs::read(&decrypted_path).unwrap();
        assert_eq!(test_data, decrypted);
    }

    #[tokio::test]
    async fn test_streaming_cross_compatible_with_sync() {
        // 测试流式加密的文件可以被同步解密器解密
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("cross_compat.txt");
        let encrypted_path = dir.path().join("cross_compat.bkup");
        let decrypted_path = dir.path().join("cross_compat_decrypted.txt");

        let test_data = "Cross compatibility test between streaming and sync encryption.";
        std::fs::write(&input_path, test_data).unwrap();

        let key = EncryptionService::generate_master_key();

        // 使用流式服务加密
        let streaming_service =
            StreamingEncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);
        streaming_service
            .encrypt_file_streaming(&input_path, &encrypted_path)
            .await
            .unwrap();

        // 使用同步服务解密
        let sync_service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);
        sync_service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap();

        // 验证内容
        let decrypted = std::fs::read_to_string(&decrypted_path).unwrap();
        assert_eq!(test_data, decrypted);
    }

    #[tokio::test]
    async fn test_streaming_from_base64_key() {
        let key = EncryptionService::generate_master_key();
        let key_base64 = BASE64.encode(key);

        let service = StreamingEncryptionService::from_base64_key(
            &key_base64,
            EncryptionAlgorithm::Aes256Gcm,
        )
        .unwrap();

        let dir = tempdir().unwrap();
        let input_path = dir.path().join("base64_key_test.txt");
        let encrypted_path = dir.path().join("base64_key_test.bkup");
        let decrypted_path = dir.path().join("base64_key_test_decrypted.txt");

        std::fs::write(&input_path, "Test with base64 key").unwrap();

        service
            .encrypt_file_streaming(&input_path, &encrypted_path)
            .await
            .unwrap();
        service
            .decrypt_file_streaming(&encrypted_path, &decrypted_path)
            .await
            .unwrap();

        let decrypted = std::fs::read_to_string(&decrypted_path).unwrap();
        assert_eq!("Test with base64 key", decrypted);
    }

    #[tokio::test]
    async fn test_streaming_invalid_format_error() {
        // 测试无效格式文件解密应该失败
        let dir = tempdir().unwrap();
        let invalid_file = dir.path().join("invalid.bkup");

        // 创建一个无效格式的文件（非加密文件）
        std::fs::write(&invalid_file, "This is not an encrypted file").unwrap();

        let key = EncryptionService::generate_master_key();
        let streaming_service =
            StreamingEncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);
        let result = streaming_service
            .decrypt_file_streaming(&invalid_file, &dir.path().join("output.txt"))
            .await;

        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid encrypted file format"));
    }

    #[tokio::test]
    async fn test_streaming_derive_chunk_nonce_uniqueness() {
        let master_nonce = [1u8; 12];

        // 生成多个块 Nonce
        let nonce_0 = StreamingEncryptionService::derive_chunk_nonce(&master_nonce, 0);
        let nonce_1 = StreamingEncryptionService::derive_chunk_nonce(&master_nonce, 1);
        let nonce_2 = StreamingEncryptionService::derive_chunk_nonce(&master_nonce, 2);

        // 验证所有 Nonce 都不同
        assert_ne!(nonce_0, nonce_1);
        assert_ne!(nonce_1, nonce_2);
        assert_ne!(nonce_0, nonce_2);

        // 验证与 EncryptionService 的派生结果一致
        let sync_nonce_1 = EncryptionService::derive_chunk_nonce(&master_nonce, 1);
        assert_eq!(nonce_1, sync_nonce_1);
    }

    // ==================== 进度回调测试 ====================

    /// 取消后加密中断，不留半成品
    #[test]
    fn test_encrypt_file_cancellable() {
        let dir = tempfile::TempDir::new().unwrap();
        let input = dir.path().join("in");
        let output = dir.path().join("out");
        std::fs::write(&input, b"data").unwrap();
        let service = EncryptionService::new(
            EncryptionService::generate_master_key(),
            EncryptionAlgorithm::Aes256Gcm,
        );

        let encrypt = |cancelled: bool| {
            service.encrypt_file_with_progress_cancellable(&input, &output, |_, _| {}, || cancelled)
        };
        assert!(encrypt(true).is_err());
        assert!(!output.exists());
        assert!(encrypt(false).is_ok());
        assert!(output.exists());
    }

    #[test]
    fn test_encrypt_file_with_progress() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("progress_test.bin");
        let encrypted_path = dir.path().join("progress_test.bkup");

        // 创建一个大于分块大小的测试文件（使用 20MB 测试分块）
        let test_data: Vec<u8> = (0..20 * 1024 * 1024).map(|i| (i % 256) as u8).collect();
        std::fs::write(&input_path, &test_data).unwrap();

        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

        let progress_calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let progress_calls_clone = progress_calls.clone();

        let metadata = service
            .encrypt_file_chunked_with_progress(
                &input_path,
                &encrypted_path,
                move |processed, total| {
                    progress_calls_clone
                        .lock()
                        .unwrap()
                        .push((processed, total));
                },
            )
            .unwrap();

        let calls = progress_calls.lock().unwrap();

        // 验证进度回调被调用
        assert!(!calls.is_empty());

        // 验证最后一次回调是 100%
        let last = calls.last().unwrap();
        assert_eq!(last.0, last.1);

        // 验证进度单调递增
        for i in 1..calls.len() {
            assert!(calls[i].0 >= calls[i - 1].0);
        }

        // 验证元数据
        assert_eq!(metadata.original_size, test_data.len() as u64);
        // 统一使用 v1 格式
        assert_eq!(metadata.version, 1);
    }

    #[test]
    fn test_issue192_decryption_stops_at_chunk_boundary() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempdir().unwrap();
        let input = dir.path().join("plain");
        let encrypted = dir.path().join("encrypted");
        let output = dir.path().join("output");
        let data = vec![42; 20 * 1024 * 1024];
        std::fs::write(&input, &data).unwrap();
        let service = EncryptionService::new(
            EncryptionService::generate_master_key(),
            EncryptionAlgorithm::Aes256Gcm,
        );
        service.encrypt_file_chunked(&input, &encrypted).unwrap();
        let cancelled = AtomicBool::new(false);
        let result = service.decrypt_file_with_progress_cancellable(
            &encrypted,
            &output,
            |processed, total| {
                if processed > 0 {
                    assert!(processed < total, "must stop before the second chunk");
                    cancelled.store(true, Ordering::SeqCst);
                }
            },
            || cancelled.load(Ordering::SeqCst),
        );
        assert!(result.unwrap_err().to_string().contains("cancelled"));
        assert!(std::fs::metadata(&output).unwrap().len() < data.len() as u64);
        // Pre-cancelled calls must not create/truncate their destination.
        std::fs::write(&output, b"untouched").unwrap();
        assert!(service
            .decrypt_file_with_progress_cancellable(&encrypted, &output, |_, _| {}, || true)
            .is_err());
        assert_eq!(std::fs::read(&output).unwrap(), b"untouched");
    }

    #[test]
    fn test_decrypt_file_with_progress() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("decrypt_progress_test.bin");
        let encrypted_path = dir.path().join("decrypt_progress_test.bkup");
        let decrypted_path = dir.path().join("decrypt_progress_test_decrypted.bin");

        // 创建并加密测试文件
        let test_data: Vec<u8> = (0..20 * 1024 * 1024).map(|i| (i % 256) as u8).collect();
        std::fs::write(&input_path, &test_data).unwrap();

        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

        // 加密
        service
            .encrypt_file_chunked(&input_path, &encrypted_path)
            .unwrap();

        // 解密（带进度回调）
        let progress_calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let progress_calls_clone = progress_calls.clone();

        let original_size = service
            .decrypt_file_with_progress(
                &encrypted_path,
                &decrypted_path,
                move |processed, total| {
                    progress_calls_clone
                        .lock()
                        .unwrap()
                        .push((processed, total));
                },
            )
            .unwrap();

        let calls = progress_calls.lock().unwrap();

        // 验证进度回调被调用
        assert!(!calls.is_empty());

        // 验证最后一次回调是 100%
        let last = calls.last().unwrap();
        assert_eq!(last.0, last.1);

        // 验证解密后内容正确
        let decrypted = std::fs::read(&decrypted_path).unwrap();
        assert_eq!(test_data, decrypted);
        assert_eq!(original_size, test_data.len() as u64);
    }

    #[test]
    fn test_small_file_encrypt_with_progress() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("small_progress_test.txt");
        let encrypted_path = dir.path().join("small_progress_test.bkup");

        // 创建小文件（小于 10MB 阈值）
        std::fs::write(&input_path, "Hello, World!").unwrap();

        let key = EncryptionService::generate_master_key();
        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

        let progress_calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let progress_calls_clone = progress_calls.clone();

        let metadata = service
            .encrypt_file_chunked_with_progress(
                &input_path,
                &encrypted_path,
                move |processed, total| {
                    progress_calls_clone
                        .lock()
                        .unwrap()
                        .push((processed, total));
                },
            )
            .unwrap();

        let calls = progress_calls.lock().unwrap();

        // 小文件应该有 2 次回调（0% 和 100%）
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], (0, 13)); // 0%
        assert_eq!(calls[1], (13, 13)); // 100%

        // 验证使用 v1 格式
        assert_eq!(metadata.version, 1);
    }

    #[tokio::test]
    async fn test_streaming_encrypt_with_progress() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("streaming_progress_test.bin");
        let encrypted_path = dir.path().join("streaming_progress_test.bkup");

        // 创建测试文件
        let chunk_size = 1024 * 1024; // 1MB
        let test_data: Vec<u8> = (0..(chunk_size * 2 + chunk_size / 2))
            .map(|i| (i % 256) as u8)
            .collect();
        std::fs::write(&input_path, &test_data).unwrap();

        let key = EncryptionService::generate_master_key();
        let service = StreamingEncryptionService::with_chunk_size(
            key,
            EncryptionAlgorithm::Aes256Gcm,
            chunk_size,
        );

        let progress_calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let progress_calls_clone = progress_calls.clone();

        let metadata = service
            .encrypt_file_streaming_with_progress(
                &input_path,
                &encrypted_path,
                move |processed, total| {
                    progress_calls_clone
                        .lock()
                        .unwrap()
                        .push((processed, total));
                },
            )
            .await
            .unwrap();

        let calls = progress_calls.lock().unwrap();

        // 验证进度回调被调用（初始 + 每个分块）
        assert!(calls.len() >= 3); // 至少 3 个分块 + 初始回调

        // 验证最后一次回调是 100%
        let last = calls.last().unwrap();
        assert_eq!(last.0, last.1);

        // 验证元数据
        assert_eq!(metadata.original_size, test_data.len() as u64);
        assert_eq!(metadata.version, 1);
    }

    #[tokio::test]
    async fn test_streaming_decrypt_with_progress() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("streaming_decrypt_progress_test.bin");
        let encrypted_path = dir.path().join("streaming_decrypt_progress_test.bkup");
        let decrypted_path = dir
            .path()
            .join("streaming_decrypt_progress_test_decrypted.bin");

        // 创建并加密测试文件
        let chunk_size = 1024 * 1024; // 1MB
        let test_data: Vec<u8> = (0..(chunk_size * 2 + chunk_size / 2))
            .map(|i| (i % 256) as u8)
            .collect();
        std::fs::write(&input_path, &test_data).unwrap();

        let key = EncryptionService::generate_master_key();
        let service = StreamingEncryptionService::with_chunk_size(
            key,
            EncryptionAlgorithm::Aes256Gcm,
            chunk_size,
        );

        // 加密
        service
            .encrypt_file_streaming(&input_path, &encrypted_path)
            .await
            .unwrap();

        // 解密（带进度回调）
        let progress_calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let progress_calls_clone = progress_calls.clone();

        let original_size = service
            .decrypt_file_streaming_with_progress(
                &encrypted_path,
                &decrypted_path,
                move |processed, total| {
                    progress_calls_clone
                        .lock()
                        .unwrap()
                        .push((processed, total));
                },
            )
            .await
            .unwrap();

        let calls = progress_calls.lock().unwrap();

        // 验证进度回调被调用
        assert!(calls.len() >= 3);

        // 验证最后一次回调是 100%
        let last = calls.last().unwrap();
        assert_eq!(last.0, last.1);

        // 验证解密后内容正确
        let decrypted = std::fs::read(&decrypted_path).unwrap();
        assert_eq!(test_data, decrypted);
        assert_eq!(original_size, test_data.len() as u64);
    }

    // ==================== short read / 文件头一致性 ====================

    /// 文件头长度：magic(6) + algorithm(1) + master_nonce(12) + original_size(8) + total_chunks(4)
    const HEADER_LEN: u64 = 31;
    /// 每块固定开销：nonce(12) + len(4) + tag(16)
    const CHUNK_OVERHEAD: u64 = 32;

    /// 每次 read 最多只返回请求量的 1/3，并在第一次调用时返回 Interrupted，模拟网络挂载卷
    struct ShortReader<R> {
        inner: R,
        interrupted_once: bool,
    }

    impl<R: Read> Read for ShortReader<R> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if !self.interrupted_once {
                self.interrupted_once = true;
                return Err(std::io::ErrorKind::Interrupted.into());
            }
            let n = (buf.len() / 3).max(1);
            self.inner.read(&mut buf[..n])
        }
    }

    /// 按指定的明文切分手工写出加密文件，用来构造历史 short read 产生的「块不规整」文件
    fn write_irregular_encrypted_file(
        key: &[u8; 32],
        path: &Path,
        data: &[u8],
        splits: &[usize],
        header_original_size: u64,
        header_total_chunks: u32,
    ) {
        let cipher = Aes256Gcm::new_from_slice(key).unwrap();
        let master_nonce = EncryptionService::generate_nonce();
        let mut out = Vec::new();
        out.extend_from_slice(MAGIC_V1);
        out.push(EncryptionAlgorithm::Aes256Gcm as u8);
        out.extend_from_slice(&master_nonce);
        out.extend_from_slice(&header_original_size.to_le_bytes());
        out.extend_from_slice(&header_total_chunks.to_le_bytes());

        let mut offset = 0;
        for (i, len) in splits.iter().enumerate() {
            let chunk_nonce = EncryptionService::derive_chunk_nonce(&master_nonce, i as u32);
            let ciphertext = cipher
                .encrypt(Nonce::from_slice(&chunk_nonce), &data[offset..offset + len])
                .unwrap();
            out.extend_from_slice(&chunk_nonce);
            out.extend_from_slice(&(ciphertext.len() as u32).to_le_bytes());
            out.extend_from_slice(&ciphertext);
            offset += len;
        }
        assert_eq!(offset, data.len());
        std::fs::write(path, out).unwrap();
    }

    #[test]
    fn test_short_read_source_still_produces_regular_chunks() {
        let dir = tempdir().unwrap();
        let encrypted_path = dir.path().join("short_read.dat");
        let decrypted_path = dir.path().join("short_read.out");
        let data: Vec<u8> = (0..DEFAULT_CHUNK_SIZE + 1000)
            .map(|i| (i % 251) as u8)
            .collect();

        let service = EncryptionService::new(
            EncryptionService::generate_master_key(),
            EncryptionAlgorithm::Aes256Gcm,
        );
        let reader = ShortReader {
            inner: std::io::Cursor::new(data.clone()),
            interrupted_once: false,
        };
        service
            .encrypt_reader_chunked(reader, data.len() as u64, &encrypted_path, |_, _| {})
            .unwrap();

        // 块大小规整：总大小满足 头 + 块数 × 固定开销 + 明文，且块 0 读满了 DEFAULT_CHUNK_SIZE
        let encrypted = std::fs::read(&encrypted_path).unwrap();
        assert_eq!(
            encrypted.len() as u64,
            HEADER_LEN + 2 * CHUNK_OVERHEAD + data.len() as u64
        );
        let chunk0_len = u32::from_le_bytes(encrypted[43..47].try_into().unwrap());
        assert_eq!(chunk0_len as usize, DEFAULT_CHUNK_SIZE + 16);

        service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap();
        assert_eq!(std::fs::read(&decrypted_path).unwrap(), data);
    }

    #[test]
    fn test_encrypt_rejects_source_shorter_than_declared_size() {
        let dir = tempdir().unwrap();
        let encrypted_path = dir.path().join("shrunk.dat");
        let service = EncryptionService::new(
            EncryptionService::generate_master_key(),
            EncryptionAlgorithm::Aes256Gcm,
        );

        let err = service
            .encrypt_reader_chunked(
                std::io::Cursor::new(vec![1u8; 100]),
                200,
                &encrypted_path,
                |_, _| {},
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("changed during encryption"),
            "{err}"
        );
        // 失败时不能遗留半成品
        assert!(!encrypted_path.exists());
    }

    #[test]
    fn test_chunked_header_records_actual_algorithm() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("plain.txt");
        let encrypted_path = dir.path().join("algo.dat");
        let decrypted_path = dir.path().join("algo.out");
        std::fs::write(&input_path, b"header must match the real cipher").unwrap();

        // 配置为 ChaCha20 时，分块加密实际仍用 AES-256-GCM，头部必须如实写 AES
        let service = EncryptionService::new(
            EncryptionService::generate_master_key(),
            EncryptionAlgorithm::ChaCha20Poly1305,
        );
        let metadata = service
            .encrypt_file_chunked(&input_path, &encrypted_path)
            .unwrap();

        assert_eq!(metadata.algorithm, EncryptionAlgorithm::Aes256Gcm);
        let encrypted = std::fs::read(&encrypted_path).unwrap();
        assert_eq!(encrypted[6], EncryptionAlgorithm::Aes256Gcm as u8);

        service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap();
        assert_eq!(
            std::fs::read(&decrypted_path).unwrap(),
            b"header must match the real cipher"
        );
    }

    #[test]
    fn test_decrypt_recovers_legacy_irregular_chunks() {
        let dir = tempdir().unwrap();
        let encrypted_path = dir.path().join("legacy.dat");
        let decrypted_path = dir.path().join("legacy.out");
        let key = EncryptionService::generate_master_key();
        let data: Vec<u8> = (0..3000).map(|i| (i % 97) as u8).collect();

        // 历史 short read：头部声明 2 块，实际写了 3 块。旧逻辑只解前 2 块，静默丢掉尾部 1500 字节
        write_irregular_encrypted_file(&key, &encrypted_path, &data, &[1000, 500, 1500], 3000, 2);

        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);
        let size = service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap();
        assert_eq!(size, 3000);
        assert_eq!(std::fs::read(&decrypted_path).unwrap(), data);
    }

    #[tokio::test]
    async fn test_streaming_decrypt_recovers_legacy_irregular_chunks() {
        let dir = tempdir().unwrap();
        let encrypted_path = dir.path().join("legacy_stream.dat");
        let decrypted_path = dir.path().join("legacy_stream.out");
        let key = EncryptionService::generate_master_key();
        let data: Vec<u8> = (0..3000).map(|i| (i % 89) as u8).collect();
        write_irregular_encrypted_file(&key, &encrypted_path, &data, &[1000, 500, 1500], 3000, 2);

        let service = StreamingEncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);
        let size = service
            .decrypt_file_streaming(&encrypted_path, &decrypted_path)
            .await
            .unwrap();
        assert_eq!(size, 3000);
        assert_eq!(std::fs::read(&decrypted_path).unwrap(), data);
    }

    #[test]
    fn test_decrypt_rejects_size_mismatch() {
        let dir = tempdir().unwrap();
        let encrypted_path = dir.path().join("mismatch.dat");
        let decrypted_path = dir.path().join("mismatch.out");
        let key = EncryptionService::generate_master_key();
        let data = vec![7u8; 3000];
        write_irregular_encrypted_file(&key, &encrypted_path, &data, &[1000, 2000], 3001, 2);

        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);
        let err = service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap_err();
        assert!(err.to_string().contains("got only"), "{err}");
    }

    #[test]
    fn test_decrypt_keeps_data_from_source_that_grew_during_legacy_encryption() {
        let dir = tempdir().unwrap();
        let encrypted_path = dir.path().join("grown.dat");
        let decrypted_path = dir.path().join("grown.out");
        let key = EncryptionService::generate_master_key();
        let data: Vec<u8> = (0..3000).map(|i| (i % 83) as u8).collect();

        // 旧版加密不限制读取量：开始时 2000 字节（头部 1 块），加密期间增长到 3000 字节
        write_irregular_encrypted_file(&key, &encrypted_path, &data, &[1000, 2000], 2000, 1);

        let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);
        let size = service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap();
        assert_eq!(size, 3000);
        assert_eq!(std::fs::read(&decrypted_path).unwrap(), data);
    }

    #[test]
    fn test_decrypt_rejects_oversized_chunk_length() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("plain.bin");
        let encrypted_path = dir.path().join("oversized.dat");
        let decrypted_path = dir.path().join("oversized.out");
        std::fs::write(&input_path, vec![5u8; 1024]).unwrap();

        let service = EncryptionService::new(
            EncryptionService::generate_master_key(),
            EncryptionAlgorithm::Aes256Gcm,
        );
        service
            .encrypt_file_chunked(&input_path, &encrypted_path)
            .unwrap();
        // 声明块之后的垃圾数据：被当成块头时长度字段接近 4GiB，不能据此分配内存
        let mut encrypted = std::fs::read(&encrypted_path).unwrap();
        encrypted.extend_from_slice(&[0u8; 12]);
        encrypted.extend_from_slice(&0xFFFF_FFF0u32.to_le_bytes());
        std::fs::write(&encrypted_path, encrypted).unwrap();

        let err = service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap_err();
        assert!(err.to_string().contains("exceeds maximum"), "{err}");
    }

    #[test]
    fn test_decrypt_rejects_truncated_chunk_header() {
        let dir = tempdir().unwrap();
        let input_path = dir.path().join("plain.bin");
        let encrypted_path = dir.path().join("trailing.dat");
        let decrypted_path = dir.path().join("trailing.out");
        std::fs::write(&input_path, vec![3u8; 4096]).unwrap();

        let service = EncryptionService::new(
            EncryptionService::generate_master_key(),
            EncryptionAlgorithm::Aes256Gcm,
        );
        service
            .encrypt_file_chunked(&input_path, &encrypted_path)
            .unwrap();
        // 块边界之后残留半个块头
        let mut encrypted = std::fs::read(&encrypted_path).unwrap();
        encrypted.extend_from_slice(&[0u8; 5]);
        std::fs::write(&encrypted_path, encrypted).unwrap();

        let err = service
            .decrypt_file(&encrypted_path, &decrypted_path)
            .unwrap_err();
        assert!(err.to_string().contains("header truncated"), "{err}");
    }

    #[tokio::test]
    async fn test_read_full_async_fills_buffer_across_short_reads() {
        use std::pin::Pin;
        use std::task::{Context, Poll};
        use tokio::io::{AsyncRead, ReadBuf};

        struct ShortAsyncReader(std::io::Cursor<Vec<u8>>);

        impl AsyncRead for ShortAsyncReader {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                let n = (buf.remaining() / 3).max(1);
                let mut tmp = vec![0u8; n];
                let read = self.0.read(&mut tmp)?;
                buf.put_slice(&tmp[..read]);
                Poll::Ready(Ok(()))
            }
        }

        let data: Vec<u8> = (0..1000).map(|i| i as u8).collect();
        let mut reader = ShortAsyncReader(std::io::Cursor::new(data.clone()));

        let mut buf = vec![0u8; 600];
        assert_eq!(read_full_async(&mut reader, &mut buf).await.unwrap(), 600);
        assert_eq!(buf, data[..600]);
        assert_eq!(read_full_async(&mut reader, &mut buf).await.unwrap(), 400);
        assert_eq!(buf[..400], data[600..]);
        assert_eq!(read_full_async(&mut reader, &mut buf).await.unwrap(), 0);
    }
}

/// Property-based tests for encryption service
///
/// These tests verify correctness properties that should hold across all valid inputs.
#[cfg(test)]
mod property_tests {
    use super::*;
    use proptest::prelude::*;
    use tempfile::tempdir;

    // 统一使用 v1 格式，所有文件都使用分块加密
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(50))]

        #[test]
        fn prop_encryption_always_produces_v1_format(
            // Test with file sizes from 1KB to 5MB
            file_size_kb in 1u32..5_000u32
        ) {
            let file_size = file_size_kb as u64 * 1024;

            let dir = tempdir().unwrap();
            let input_path = dir.path().join("test_input.bin");
            let encrypted_path = dir.path().join("test_encrypted.bkup");

            // Create test file
            let test_data: Vec<u8> = (0..file_size).map(|i| (i % 256) as u8).collect();
            std::fs::write(&input_path, &test_data).unwrap();

            let key = EncryptionService::generate_master_key();
            let service = EncryptionService::new(key, EncryptionAlgorithm::Aes256Gcm);

            // Encrypt the file
            let metadata = service.encrypt_file_chunked(&input_path, &encrypted_path).unwrap();

            // All files should use v1 format
            prop_assert_eq!(
                metadata.version,
                1,
                "File of size {} bytes should be encrypted with version 1, but got version {}",
                file_size, metadata.version
            );

            // Verify round-trip
            let decrypted_path = dir.path().join("test_decrypted.bin");
            let decrypted_size = service.decrypt_file(&encrypted_path, &decrypted_path).unwrap();

            prop_assert_eq!(decrypted_size, file_size);

            let decrypted_data = std::fs::read(&decrypted_path).unwrap();
            prop_assert_eq!(decrypted_data, test_data);
        }
    }
}
