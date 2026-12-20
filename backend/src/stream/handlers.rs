//! 播放相关 HTTP 接口
//!
//! 鉴权方式（新增路由时必须在这里登记）：
//! - `POST /api/v1/stream/ticket`：Bearer（`route_layer` 单独套 `web_auth_middleware`）
//! - `GET|HEAD /api/v1/stream/play/:ticket/:filename`：票据自鉴权，不过 web_auth / readonly

use std::sync::Arc;

use axum::{
    body::Body,
    extract::{Path, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use super::fetcher::{fetch_range_stream, sub_request_size, FetchCtx};
use super::link_cache::LocateRateLimited;
use super::range::{parse_range, RangeSpec};
use super::ticket::{redact, RemoteSource, StreamTicket, TicketPurpose};
use crate::auth::Uid;
use crate::config::VipType;
use crate::encryption::EncryptionService;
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

    let mime = mime_guess::from_path(&meta.server_filename)
        .first_or_octet_stream()
        .essence_str()
        .to_string();
    let ticket = state.stream.tickets.issue(
        req.uid,
        RemoteSource {
            fs_id: meta.fs_id,
            path: meta.path,
            size: meta.size,
        },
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

    Ok(Json(ApiResponse::success(IssueTicketResponse {
        url: format!(
            "/api/v1/stream/play/{}/{}",
            ticket,
            urlencoding::encode(&meta.server_filename)
        ),
        ticket,
        expires_in_secs: req.purpose.ttl().as_secs(),
        size: meta.size,
        mime,
    })))
}

/// 按票据流式返回文件内容，支持 Range / HEAD
pub async fn play(
    State(state): State<AppState>,
    Path((ticket_id, _filename)): Path<(String, String)>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let Some(ticket) = state.stream.tickets.get_and_touch(&ticket_id) else {
        return (StatusCode::NOT_FOUND, "播放链接无效或已过期").into_response();
    };
    let range_header = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let head = match response_head(&ticket, range_header) {
        Some(head) => head,
        None => return range_not_satisfiable(ticket.source.size),
    };
    let (status, start, end, size) = (head.status, head.start, head.end, ticket.source.size);
    let builder = head.builder;

    // HEAD 与空文件不碰上游
    if method == Method::HEAD || head.content_length == 0 {
        return builder.body(Body::empty()).unwrap();
    }

    let Some(netdisk) = state.client_pool.read().await.get_client(ticket.uid) else {
        return (StatusCode::GONE, "文件所属账号已不可用").into_response();
    };
    let http = match state.stream.http_client(&state).await {
        Ok(c) => c,
        Err(e) => {
            warn!("构建播放上游客户端失败: {:#}", e);
            return (StatusCode::INTERNAL_SERVER_ERROR, "构建上游客户端失败").into_response();
        }
    };

    // 先取链（命中缓存时无开销）：取链失败 / 限速在发响应头之前报出来
    let key = (ticket.uid, ticket.source.fs_id);
    if let Err(e) = state
        .stream
        .links
        .get(key, &netdisk, &ticket.source.path, None)
        .await
    {
        if e.downcast_ref::<LocateRateLimited>().is_some() {
            return (StatusCode::TOO_MANY_REQUESTS, "取链过于频繁，请稍后再试").into_response();
        }
        warn!(
            "播放取链失败: ticket={}…, fs_id={}: {:#}",
            redact(&ticket_id),
            ticket.source.fs_id,
            e
        );
        return (StatusCode::BAD_GATEWAY, "获取下载链接失败").into_response();
    }

    let vip = VipType::from_u32(netdisk.user_auth().vip_type.unwrap_or(0));
    info!(
        "播放请求: ticket={}…, fs_id={}, {} bytes={}-{}/{}",
        redact(&ticket_id),
        ticket.source.fs_id,
        status.as_u16(),
        start,
        end,
        size
    );
    let ctx = Arc::new(FetchCtx {
        uid: ticket.uid,
        fs_id: ticket.source.fs_id,
        path: ticket.source.path,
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

/// 根据票据和 Range 头构造响应头；区间不可满足（416）时返回 None
fn response_head(ticket: &StreamTicket, range_header: Option<&str>) -> Option<ResponseHead> {
    let size = ticket.source.size;

    let (status, start, end) = match parse_range(range_header, size) {
        RangeSpec::Unsatisfiable => return None,
        RangeSpec::Full => (StatusCode::OK, 0, size.saturating_sub(1)),
        RangeSpec::Partial { start, end } => (StatusCode::PARTIAL_CONTENT, start, end),
    };
    let content_length = if size == 0 { 0 } else { end - start + 1 };

    let mut builder = Response::builder()
        .status(status)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_TYPE, ticket.mime.as_str())
        .header(header::CONTENT_LENGTH, content_length)
        .header(header::CACHE_CONTROL, "private, no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(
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
        builder = builder.header(header::CONTENT_SECURITY_POLICY, "sandbox");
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
            uid: Uid::new(1),
            source: RemoteSource {
                fs_id: 9,
                path: "/视频/a b.mp4".into(),
                size,
            },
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
        let head = response_head(&ticket(100), Some("bytes=-10")).unwrap();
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
        let head = response_head(&ticket(100), None).unwrap();
        assert_eq!((head.status, head.start, head.end), (StatusCode::OK, 0, 99));
        let resp = head.builder.body(Body::empty()).unwrap();
        assert_eq!(header_of(&resp, header::CONTENT_LENGTH), Some("100"));
        assert!(resp.headers().get(header::CONTENT_RANGE).is_none());
    }

    #[test]
    fn test_unsatisfiable_and_empty_file() {
        assert!(response_head(&ticket(100), Some("bytes=100-")).is_none());
        let resp = range_not_satisfiable(100);
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(header_of(&resp, header::CONTENT_RANGE), Some("bytes */100"));

        let head = response_head(&ticket(0), None).unwrap();
        assert_eq!((head.status, head.content_length), (StatusCode::OK, 0));
        assert!(response_head(&ticket(0), Some("bytes=0-")).is_none());
    }

    #[test]
    fn test_sandbox_csp_except_pdf() {
        for (mime, sandboxed) in [
            ("text/html", true),
            ("image/svg+xml", true),
            ("video/mp4", true),
            ("application/pdf", false),
        ] {
            let resp = response_head(&ticket_with_mime(10, mime), None)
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
}
