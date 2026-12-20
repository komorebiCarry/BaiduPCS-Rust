//! 播放相关 HTTP 接口
//!
//! 鉴权方式（新增路由时必须在这里登记）：
//! - `POST /api/v1/stream/ticket`：Bearer（`route_layer` 单独套 `web_auth_middleware`）
//! - `POST /api/v1/stream/local-ticket`：同上
//! - `GET|HEAD /api/v1/stream/play/:ticket/:filename`：票据自鉴权，不过 web_auth / readonly

use std::path::PathBuf;
use std::sync::Arc;

use axum::{
    body::Body,
    extract::{Path, Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use tower::ServiceExt;
use tower_http::services::ServeFile;
use tracing::{info, warn};

use super::fetcher::{fetch_range_stream, sub_request_size, FetchCtx};
use super::link_cache::LocateRateLimited;
use super::range::{parse_range, RangeSpec};
use super::ticket::{redact, LocalSource, RemoteSource, StreamTicket, TicketPurpose, TicketSource};
use crate::auth::Uid;
use crate::config::VipType;
use crate::downloader::engine::DOWNLOADING_EXTENSION;
use crate::encryption::EncryptionService;
use crate::server::handlers::local_files::ensure_inside_download_dir;
use crate::server::handlers::ApiResponse;
use crate::server::{ApiError, AppState};

#[derive(Debug, Deserialize)]
pub struct IssueTicketRequest {
    /// 文件所属账号：严格按它取客户端，不回退到当前活跃账号
    pub uid: Uid,
    pub fs_id: u64,
    pub path: String,
    #[serde(default)]
    pub purpose: TicketPurpose,
}

#[derive(Debug, Serialize)]
pub struct IssueTicketResponse {
    pub ticket: String,
    /// 媒体 URL（相对路径），可直接用作 `<video src>` 或交给外部播放器
    pub url: String,
    pub expires_in_secs: u64,
    pub size: u64,
    pub mime: String,
}

/// 签发播放票据：按 uid 严格取客户端，校验 fs_id 与 path 对应
pub async fn issue_ticket(
    State(state): State<AppState>,
    Json(req): Json<IssueTicketRequest>,
) -> Result<Json<ApiResponse<IssueTicketResponse>>, ApiError> {
    let client = state
        .client_pool
        .read()
        .await
        .get_client(req.uid)
        .ok_or(ApiError::AccountNotAvailable)?;

    let file_name = req.path.rsplit('/').next().unwrap_or_default();
    if EncryptionService::is_encrypted_filename(file_name) {
        return Err(ApiError::BadRequest("加密文件暂不支持在线播放".into()));
    }

    let metas = client
        .filemetas(std::slice::from_ref(&req.path))
        .await
        .map_err(ApiError::Internal)?;
    let meta = metas
        .list
        .into_iter()
        .find(|m| m.fs_id == req.fs_id && m.isdir == 0)
        .ok_or_else(|| ApiError::NotFound("文件不存在或与 fs_id 不符".into()))?;

    let mime = guess_mime(&meta.server_filename);
    let ticket = state.stream.tickets.issue(
        TicketSource::Remote(RemoteSource {
            uid: req.uid,
            fs_id: meta.fs_id,
            path: meta.path,
            size: meta.size,
        }),
        mime.clone(),
        meta.server_filename.clone(),
        req.purpose,
    );
    info!(
        "签发播放票据: ticket={}…, uid={}, fs_id={}, size={}, mime={}, purpose={:?}",
        redact(&ticket),
        req.uid,
        meta.fs_id,
        meta.size,
        mime,
        req.purpose
    );

    Ok(Json(ApiResponse::success(ticket_response(
        ticket,
        &meta.server_filename,
        req.purpose,
        meta.size,
        mime,
    ))))
}

#[derive(Debug, Deserialize)]
pub struct IssueLocalTicketRequest {
    /// 下载目录内的文件路径（本地文件列表返回的 path）
    pub path: String,
    #[serde(default)]
    pub purpose: TicketPurpose,
}

/// 签发本地文件播放票据：只允许下载目录内、已下载完成的普通文件
pub async fn issue_local_ticket(
    State(state): State<AppState>,
    Json(req): Json<IssueLocalTicketRequest>,
) -> Result<Json<ApiResponse<IssueTicketResponse>>, ApiError> {
    let download_dir = state.config.read().await.download.download_dir.clone();
    let (path, size) = resolve_local_file(&download_dir, std::path::Path::new(&req.path))?;
    let display_name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mime = guess_mime(&display_name);
    let ticket = state.stream.tickets.issue(
        TicketSource::Local(LocalSource { path }),
        mime.clone(),
        display_name.clone(),
        req.purpose,
    );
    info!(
        "签发本地文件播放票据: ticket={}…, size={}, mime={}, purpose={:?}",
        redact(&ticket),
        size,
        mime,
        req.purpose
    );

    Ok(Json(ApiResponse::success(ticket_response(
        ticket,
        &display_name,
        req.purpose,
        size,
        mime,
    ))))
}

fn guess_mime(file_name: &str) -> String {
    mime_guess::from_path(file_name)
        .first_or_octet_stream()
        .essence_str()
        .to_string()
}

fn ticket_response(
    ticket: String,
    display_name: &str,
    purpose: TicketPurpose,
    size: u64,
    mime: String,
) -> IssueTicketResponse {
    IssueTicketResponse {
        url: format!(
            "/api/v1/stream/play/{}/{}",
            ticket,
            urlencoding::encode(display_name)
        ),
        ticket,
        expires_in_secs: purpose.ttl().as_secs(),
        size,
        mime,
    }
}

/// 下载中（`.downloading`）或解密中（`.decrypt-{epoch}.tmp`）的临时文件
fn is_incomplete_local_file(name: &str) -> bool {
    name.ends_with(DOWNLOADING_EXTENSION)
        || name
            .rsplit_once(".decrypt-")
            .is_some_and(|(_, tail)| tail.ends_with(".tmp"))
}

/// 解析本地文件：必须在下载目录内、是普通文件、不是下载 / 解密中的临时文件。
/// 返回规范化后的路径和文件大小
fn resolve_local_file(
    download_dir: &std::path::Path,
    path: &std::path::Path,
) -> Result<(PathBuf, u64), ApiError> {
    let canonical = ensure_inside_download_dir(download_dir, path)
        .ok_or_else(|| ApiError::NotFound("文件不存在或不在下载目录内".into()))?;
    let name = canonical
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    if is_incomplete_local_file(&name) {
        return Err(ApiError::BadRequest("文件尚未下载或解密完成".into()));
    }
    let meta = std::fs::metadata(&canonical)
        .map_err(|_| ApiError::NotFound("文件不存在或不在下载目录内".into()))?;
    if !meta.is_file() {
        return Err(ApiError::BadRequest("只能预览文件".into()));
    }
    Ok((canonical, meta.len()))
}

/// 按票据流式返回文件内容，支持 Range / HEAD
pub async fn play(
    State(state): State<AppState>,
    Path((ticket_id, _filename)): Path<(String, String)>,
    req: Request,
) -> Response {
    let Some(ticket) = state.stream.tickets.get_and_touch(&ticket_id) else {
        return (StatusCode::NOT_FOUND, "播放链接无效或已过期").into_response();
    };
    match &ticket.source {
        TicketSource::Remote(remote) => {
            play_remote(
                &state,
                &ticket_id,
                &ticket,
                remote,
                req.method(),
                req.headers(),
            )
            .await
        }
        TicketSource::Local(local) => play_local(&state, &ticket, &local.path, req).await,
    }
}

/// 本地文件直接交给 `ServeFile`：它自带 Range / HEAD / 416 / Last-Modified
async fn play_local(
    state: &AppState,
    ticket: &StreamTicket,
    path: &std::path::Path,
    req: Request,
) -> Response {
    // 签发后文件可能被删除、替换成指向外部的符号链接，下载目录也可能被改：每次按当前配置重新校验
    let download_dir = state.config.read().await.download.download_dir.clone();
    let path = match resolve_local_file(&download_dir, path) {
        Ok((path, _)) => path,
        Err(_) => return (StatusCode::NOT_FOUND, "文件不存在或已移出下载目录").into_response(),
    };
    serve_local(ticket, path, req).await
}

async fn serve_local(ticket: &StreamTicket, path: PathBuf, req: Request) -> Response {
    let resp = match ServeFile::new(path).oneshot(req).await {
        Ok(resp) => resp,
        Err(never) => match never {},
    };
    let mut resp = resp.map(Body::new);
    if resp.status().is_success() {
        // 覆盖 ServeFile 推断的 Content-Type，统一加上安全相关的头
        resp.headers_mut().extend(content_headers(ticket));
    }
    resp
}

async fn play_remote(
    state: &AppState,
    ticket_id: &str,
    ticket: &StreamTicket,
    remote: &RemoteSource,
    method: &Method,
    headers: &HeaderMap,
) -> Response {
    let range_header = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let head = match response_head(ticket, remote.size, range_header) {
        Some(head) => head,
        None => return range_not_satisfiable(remote.size),
    };
    let (status, start, end, size) = (head.status, head.start, head.end, remote.size);
    let builder = head.builder;

    // HEAD 与空文件不碰上游
    if method == Method::HEAD || head.content_length == 0 {
        return builder.body(Body::empty()).unwrap();
    }

    let Some(netdisk) = state.client_pool.read().await.get_client(remote.uid) else {
        return (StatusCode::GONE, "文件所属账号已不可用").into_response();
    };
    let http = match state.stream.http_client(state).await {
        Ok(c) => c,
        Err(e) => {
            warn!("构建播放上游客户端失败: {:#}", e);
            return (StatusCode::INTERNAL_SERVER_ERROR, "构建上游客户端失败").into_response();
        }
    };

    // 先取链（命中缓存时无开销）：取链失败 / 限速在发响应头之前报出来
    let key = (remote.uid, remote.fs_id);
    if let Err(e) = state
        .stream
        .links
        .get(key, &netdisk, &remote.path, None)
        .await
    {
        if e.downcast_ref::<LocateRateLimited>().is_some() {
            return (StatusCode::TOO_MANY_REQUESTS, "取链过于频繁，请稍后再试").into_response();
        }
        warn!(
            "播放取链失败: ticket={}…, fs_id={}: {:#}",
            redact(ticket_id),
            remote.fs_id,
            e
        );
        return (StatusCode::BAD_GATEWAY, "获取下载链接失败").into_response();
    }

    let vip = VipType::from_u32(netdisk.user_auth().vip_type.unwrap_or(0));
    info!(
        "播放请求: ticket={}…, fs_id={}, {} bytes={}-{}/{}",
        redact(ticket_id),
        remote.fs_id,
        status.as_u16(),
        start,
        end,
        size
    );
    let ctx = Arc::new(FetchCtx {
        uid: remote.uid,
        fs_id: remote.fs_id,
        path: remote.path.clone(),
        netdisk,
        http,
        links: state.stream.links.clone(),
        upstream_permits: state.stream.upstream_permits.clone(),
        sub_size: sub_request_size(vip),
        prefetch_depth: state.stream.prefetch_depth,
        link_offset: state
            .stream
            .next_link_offset
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    });
    builder
        .body(Body::from_stream(fetch_range_stream(ctx, start, end)))
        .unwrap()
}

/// 按 Range 算出的响应头
struct ResponseHead {
    builder: axum::http::response::Builder,
    status: StatusCode,
    start: u64,
    end: u64,
    content_length: u64,
}

fn range_not_satisfiable(size: u64) -> Response {
    Response::builder()
        .status(StatusCode::RANGE_NOT_SATISFIABLE)
        .header(header::CONTENT_RANGE, format!("bytes */{}", size))
        .header(header::ACCEPT_RANGES, "bytes")
        .body(Body::empty())
        .unwrap()
}

/// 播放响应共用的内容相关头
fn content_headers(ticket: &StreamTicket) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(&ticket.mime)
            .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream")),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!(
            "inline; filename*=UTF-8''{}",
            urlencoding::encode(&ticket.display_name)
        ))
        .unwrap_or_else(|_| HeaderValue::from_static("inline")),
    );
    // 播放链接与前端同源：直接打开 .html / .svg 等文件时，脚本会拿到前端 localStorage 里的令牌。
    // sandbox 让文档落到唯一源且不执行脚本；PDF 例外——浏览器内置阅读器在 sandbox 下拒绝渲染
    if ticket.mime != "application/pdf" {
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static("sandbox"),
        );
    }
    headers
}

/// 根据票据和 Range 头构造响应头；区间不可满足（416）时返回 None
fn response_head(
    ticket: &StreamTicket,
    size: u64,
    range_header: Option<&str>,
) -> Option<ResponseHead> {
    let (status, start, end) = match parse_range(range_header, size) {
        RangeSpec::Unsatisfiable => return None,
        RangeSpec::Full => (StatusCode::OK, 0, size.saturating_sub(1)),
        RangeSpec::Partial { start, end } => (StatusCode::PARTIAL_CONTENT, start, end),
    };
    let content_length = if size == 0 { 0 } else { end - start + 1 };

    let mut builder = Response::builder()
        .status(status)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, content_length);
    if let Some(headers) = builder.headers_mut() {
        headers.extend(content_headers(ticket));
    }
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {}-{}/{}", start, end, size),
        );
    }

    Some(ResponseHead {
        builder,
        status,
        start,
        end,
        content_length,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ticket(size: u64) -> StreamTicket {
        ticket_with_mime(size, "video/mp4")
    }

    fn ticket_with_mime(size: u64, mime: &str) -> StreamTicket {
        StreamTicket {
            source: TicketSource::Remote(RemoteSource {
                uid: Uid::new(1),
                fs_id: 9,
                path: "/视频/a b.mp4".into(),
                size,
            }),
            mime: mime.into(),
            display_name: "a b.mp4".into(),
            purpose: TicketPurpose::InBrowser,
            expires_at: std::time::Instant::now(),
        }
    }

    fn header_of(resp: &Response, name: header::HeaderName) -> Option<&str> {
        resp.headers().get(name).and_then(|v| v.to_str().ok())
    }

    #[test]
    fn test_partial_head() {
        let head = response_head(&ticket(100), 100, Some("bytes=-10")).unwrap();
        assert_eq!(
            (head.status, head.start, head.end),
            (StatusCode::PARTIAL_CONTENT, 90, 99)
        );
        let resp = head.builder.body(Body::empty()).unwrap();
        assert_eq!(
            header_of(&resp, header::CONTENT_RANGE),
            Some("bytes 90-99/100")
        );
        assert_eq!(header_of(&resp, header::CONTENT_LENGTH), Some("10"));
        assert_eq!(header_of(&resp, header::ACCEPT_RANGES), Some("bytes"));
        assert_eq!(
            header_of(&resp, header::CONTENT_DISPOSITION),
            Some("inline; filename*=UTF-8''a%20b.mp4")
        );
    }

    #[test]
    fn test_full_head_has_no_content_range() {
        let head = response_head(&ticket(100), 100, None).unwrap();
        assert_eq!((head.status, head.start, head.end), (StatusCode::OK, 0, 99));
        let resp = head.builder.body(Body::empty()).unwrap();
        assert_eq!(header_of(&resp, header::CONTENT_LENGTH), Some("100"));
        assert!(resp.headers().get(header::CONTENT_RANGE).is_none());
    }

    #[test]
    fn test_unsatisfiable_and_empty_file() {
        assert!(response_head(&ticket(100), 100, Some("bytes=100-")).is_none());
        let resp = range_not_satisfiable(100);
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(header_of(&resp, header::CONTENT_RANGE), Some("bytes */100"));

        let head = response_head(&ticket(0), 0, None).unwrap();
        assert_eq!((head.status, head.content_length), (StatusCode::OK, 0));
        assert!(response_head(&ticket(0), 0, Some("bytes=0-")).is_none());
    }

    #[test]
    fn test_sandbox_csp_except_pdf() {
        for (mime, sandboxed) in [
            ("text/html", true),
            ("image/svg+xml", true),
            ("video/mp4", true),
            ("application/pdf", false),
        ] {
            let resp = response_head(&ticket_with_mime(10, mime), 10, None)
                .unwrap()
                .builder
                .body(Body::empty())
                .unwrap();
            assert_eq!(
                header_of(&resp, header::CONTENT_SECURITY_POLICY),
                sandboxed.then_some("sandbox"),
                "{mime}"
            );
        }
    }

    #[test]
    fn test_incomplete_local_file() {
        assert!(is_incomplete_local_file("a.mp4.downloading"));
        assert!(is_incomplete_local_file("a.mp4.3.downloading"));
        assert!(is_incomplete_local_file("a.mp4.decrypt-7.tmp"));
        assert!(!is_incomplete_local_file("a.mp4"));
        assert!(!is_incomplete_local_file("notes.tmp"));
    }

    #[test]
    fn test_resolve_local_file() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("downloads");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("sub/a.mp4"), b"12345").unwrap();
        std::fs::write(dir.join("b.mp4.downloading"), b"1").unwrap();
        std::fs::write(root.path().join("secret.txt"), b"s").unwrap();

        let (path, size) = resolve_local_file(&dir, &dir.join("sub/a.mp4")).unwrap();
        assert!(path.ends_with("a.mp4"));
        assert_eq!(size, 5);
        for bad in [
            dir.join("sub"),
            dir.join("b.mp4.downloading"),
            dir.join("../secret.txt"),
            dir.join("missing.mp4"),
        ] {
            assert!(resolve_local_file(&dir, &bad).is_err(), "{bad:?}");
        }
    }

    /// 本地文件走 ServeFile：Range 返回 206，并带上与网盘文件一致的内容头
    #[tokio::test]
    async fn test_serve_local_file_range_and_headers() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("a.html");
        std::fs::write(&file, b"0123456789").unwrap();
        let ticket = StreamTicket {
            source: TicketSource::Local(LocalSource { path: file.clone() }),
            // 与 ServeFile 按扩展名推断的 text/html 不同，验证会被票据里的 mime 覆盖
            mime: "text/plain".into(),
            display_name: "a.html".into(),
            purpose: TicketPurpose::InBrowser,
            expires_at: std::time::Instant::now(),
        };
        let req = Request::builder()
            .uri("/ignored")
            .header(header::RANGE, "bytes=2-4")
            .body(Body::empty())
            .unwrap();
        let resp = serve_local(&ticket, file, req).await;
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(header_of(&resp, header::CONTENT_TYPE), Some("text/plain"));
        assert_eq!(
            header_of(&resp, header::CONTENT_RANGE),
            Some("bytes 2-4/10")
        );
        assert_eq!(
            header_of(&resp, header::CONTENT_SECURITY_POLICY),
            Some("sandbox")
        );
        assert_eq!(
            header_of(&resp, header::CACHE_CONTROL),
            Some("private, no-store")
        );
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..], b"234");
    }
}
