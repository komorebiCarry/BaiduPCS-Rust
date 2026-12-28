use axum::{
    extract::{Query, State},
    http::StatusCode,
    Json,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tracing::{error, info};

use crate::filesystem::{
    FilesystemConfig, FilesystemService, FsError, FsErrorCode, ListRequest, ListResponse,
    PathGuard, SortField, SortOrder,
};
use crate::server::handlers::ApiResponse;
use crate::server::AppState;

#[derive(Debug, Deserialize)]
pub struct LocalFileListQuery {
    /// 绝对路径，或相对下载目录的路径（页面链接使用）；空表示下载目录
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub page: usize,
    #[serde(default = "default_page_size")]
    pub page_size: usize,
    #[serde(default)]
    pub sort_field: SortField,
    #[serde(default)]
    pub sort_order: SortOrder,
}

fn default_page_size() -> usize {
    100
}

/// 规范化 `path` 并确认它位于下载目录内（`..`、符号链接逃逸都会被 canonicalize 解开）。
/// 路径不存在或在下载目录外时返回 None
pub fn ensure_inside_download_dir(download_dir: &Path, path: &Path) -> Option<PathBuf> {
    let root = download_dir
        .canonicalize()
        .unwrap_or_else(|_| download_dir.to_path_buf());
    let canonical = path.canonicalize().ok()?;
    canonical.starts_with(&root).then_some(canonical)
}

/// 本地文件列表响应：目录内容 + 下载根目录
#[derive(Debug, Serialize)]
pub struct LocalFileListData {
    #[serde(flatten)]
    pub list: ListResponse,
    /// 下载根目录，格式与 `currentPath` 一致；直达子目录时前端据此计算层级
    #[serde(rename = "rootPath")]
    pub root_path: String,
}

/// 目录不可用（不存在 / 不是目录 / 不在下载目录内）返回 404，前端据此回退到上级目录
fn list_error_code(code: FsErrorCode) -> i32 {
    match code {
        FsErrorCode::DirectoryNotFound
        | FsErrorCode::FileNotFound
        | FsErrorCode::NotADirectory
        | FsErrorCode::PathNotAllowed
        | FsErrorCode::PathTraversalDetected
        | FsErrorCode::SymlinkRejected
        | FsErrorCode::InvalidPathFormat => 404,
        _ => 500,
    }
}

fn list_in_download_dir(
    download_dir: PathBuf,
    query: LocalFileListQuery,
) -> Result<LocalFileListData, FsError> {
    let download_dir = download_dir.canonicalize().unwrap_or(download_dir);

    let download_dir_str = download_dir.to_string_lossy().to_string();

    let config = FilesystemConfig {
        allowed_paths: vec![download_dir_str.clone()],
        default_path: Some(download_dir_str.clone()),
        ..Default::default()
    };
    let root_path = PathGuard::new(config.clone())
        .normalize(&download_dir_str)?
        .to_string_lossy()
        .to_string();
    let service = FilesystemService::new(config);

    let list_path = if query.path.is_empty() {
        download_dir_str
    } else {
        // join 遇到绝对路径会直接采用该路径；是否越界由 PathGuard 校验。
        // `..` 必须在 join 之前拒绝，join 可能把它化简掉
        if Path::new(&query.path)
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(FsError::new(FsErrorCode::PathTraversalDetected).with_path(query.path));
        }
        download_dir.join(&query.path).to_string_lossy().to_string()
    };

    let req = ListRequest {
        path: list_path,
        page: query.page,
        page_size: query.page_size,
        sort_field: query.sort_field,
        sort_order: query.sort_order,
        keyword: None,
    };

    let list = service.list_directory(&req)?;
    Ok(LocalFileListData { list, root_path })
}

pub async fn list_local_files(
    State(state): State<AppState>,
    Query(query): Query<LocalFileListQuery>,
) -> Result<Json<ApiResponse<LocalFileListData>>, StatusCode> {
    let download_dir = state.config.read().await.download.download_dir.clone();

    match list_in_download_dir(download_dir, query) {
        Ok(data) => Ok(Json(ApiResponse::success(data))),
        Err(e) => {
            error!("列出本地文件失败: {}", e);
            Ok(Json(ApiResponse::error(
                list_error_code(e.code),
                format!("列出本地文件失败: {}", e),
            )))
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct DeleteLocalFilesRequest {
    pub paths: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct DeleteLocalFilesData {
    pub deleted_count: usize,
    pub failed_paths: Vec<String>,
}

pub async fn delete_local_files(
    State(state): State<AppState>,
    Json(request): Json<DeleteLocalFilesRequest>,
) -> Result<Json<ApiResponse<DeleteLocalFilesData>>, StatusCode> {
    info!("API: 删除本地文件 paths={:?}", request.paths);

    if request.paths.is_empty() {
        return Ok(Json(ApiResponse::error(
            400,
            "路径列表不能为空".to_string(),
        )));
    }

    let download_dir = state.config.read().await.download.download_dir.clone();

    let mut deleted_count = 0usize;
    let mut failed_paths = Vec::new();

    for path_str in &request.paths {
        let Some(canonical) = ensure_inside_download_dir(&download_dir, Path::new(path_str)) else {
            error!("路径不存在或不在下载目录内: {}", path_str);
            failed_paths.push(path_str.clone());
            continue;
        };

        let result = if canonical.is_dir() {
            std::fs::remove_dir_all(&canonical)
        } else {
            std::fs::remove_file(&canonical)
        };

        match result {
            Ok(()) => deleted_count += 1,
            Err(e) => {
                error!("删除失败 {}: {}", path_str, e);
                failed_paths.push(path_str.clone());
            }
        }
    }

    info!(
        "本地文件删除完成: 成功={}, 失败={}",
        deleted_count,
        failed_paths.len()
    );
    Ok(Json(ApiResponse::success(DeleteLocalFilesData {
        deleted_count,
        failed_paths,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ensure_inside_download_dir() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("downloads");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("sub/a.txt"), b"a").unwrap();
        std::fs::write(root.path().join("secret.txt"), b"s").unwrap();

        let inside = ensure_inside_download_dir(&dir, &dir.join("sub/a.txt")).unwrap();
        assert!(inside.ends_with("a.txt"));
        // `..` 逃逸到下载目录外
        assert!(ensure_inside_download_dir(&dir, &dir.join("sub/../../secret.txt")).is_none());
        // 不存在
        assert!(ensure_inside_download_dir(&dir, &dir.join("nope.txt")).is_none());
    }

    fn query(path: &str, page_size: usize) -> LocalFileListQuery {
        LocalFileListQuery {
            path: path.to_string(),
            page: 0,
            page_size,
            sort_field: SortField::default(),
            sort_order: SortOrder::default(),
        }
    }

    #[test]
    fn test_list_in_download_dir_relative_path_and_stats() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("downloads");
        std::fs::create_dir_all(dir.join("剧集/第一季")).unwrap();
        std::fs::write(dir.join("剧集/a.mkv"), vec![0u8; 10]).unwrap();
        std::fs::write(dir.join("剧集/b.mkv"), vec![0u8; 20]).unwrap();
        std::fs::write(dir.join("剧集/第一季/c.mkv"), vec![0u8; 100]).unwrap();

        let at_root = list_in_download_dir(dir.clone(), query("", 100)).unwrap();
        assert_eq!(at_root.list.current_path, at_root.root_path);

        // 相对路径用 `/` 分隔，各平台通用；统计覆盖整个目录而非当前页，且不含子文件夹内容
        let sub = list_in_download_dir(dir.clone(), query("剧集", 1)).unwrap();
        assert_eq!(sub.root_path, at_root.root_path);
        assert_eq!(sub.list.entries.len(), 1);
        assert!(sub.list.has_more);
        assert_eq!((sub.list.total, sub.list.folder_count), (3, 1));
        assert_eq!((sub.list.file_count, sub.list.total_size), (2, 30));

        // 深层相对路径与列表返回的绝对路径等价
        let deep = list_in_download_dir(dir.clone(), query("剧集/第一季", 100)).unwrap();
        let abs = list_in_download_dir(dir, query(&deep.list.current_path, 100)).unwrap();
        assert_eq!(abs.list.current_path, deep.list.current_path);

        let json = serde_json::to_value(&sub).unwrap();
        for key in [
            "entries",
            "currentPath",
            "rootPath",
            "folderCount",
            "fileCount",
            "totalSize",
        ] {
            assert!(json.get(key).is_some(), "缺少字段 {key}");
        }
    }

    #[test]
    fn test_list_in_download_dir_unavailable_is_404() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("downloads");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("a.txt"), b"a").unwrap();
        let outside = root.path().to_string_lossy().to_string();

        for path in [
            "nope",
            "sub/nope",
            "a.txt",
            "..",
            "sub/../..",
            outside.as_str(),
        ] {
            let err = list_in_download_dir(dir.clone(), query(path, 100)).unwrap_err();
            assert_eq!(list_error_code(err.code), 404, "path={path}");
        }
    }
}
