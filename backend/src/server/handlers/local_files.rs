use axum::{
    extract::{Query, State},
    http::StatusCode,
    Json,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tracing::{error, info};

use crate::filesystem::{
    FilesystemConfig, FilesystemService, ListRequest, ListResponse, SortField, SortOrder,
};
use crate::server::handlers::ApiResponse;
use crate::server::AppState;

#[derive(Debug, Deserialize)]
pub struct LocalFileListQuery {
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

pub async fn list_local_files(
    State(state): State<AppState>,
    Query(query): Query<LocalFileListQuery>,
) -> Result<Json<ApiResponse<ListResponse>>, StatusCode> {
    let download_dir = state.config.read().await.download.download_dir.clone();
    let download_dir = download_dir.canonicalize().unwrap_or(download_dir);

    let download_dir_str = download_dir.to_string_lossy().to_string();

    let service = FilesystemService::new(FilesystemConfig {
        allowed_paths: vec![download_dir_str.clone()],
        default_path: Some(download_dir_str.clone()),
        ..Default::default()
    });

    let list_path = if query.path.is_empty() {
        download_dir_str
    } else {
        query.path.clone()
    };

    let req = ListRequest {
        path: list_path,
        page: query.page,
        page_size: query.page_size,
        sort_field: query.sort_field,
        sort_order: query.sort_order,
        keyword: None,
    };

    match service.list_directory(&req) {
        Ok(response) => Ok(Json(ApiResponse::success(response))),
        Err(e) => {
            error!("列出本地文件失败: {}", e);
            Ok(Json(ApiResponse::error(
                500,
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
}
