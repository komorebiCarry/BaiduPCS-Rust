//! 历史记录 SQLite 数据库模块
//!
//! 将历史归档从 JSONL 文件迁移到 SQLite 数据库
//! - task_history: 文件任务历史
//! - folder_history: 文件夹历史

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{anyhow, Result};
use chrono::{Duration, TimeZone, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use tracing::{debug, info, warn};

use super::folder::FolderPersisted;
use super::types::{TaskMetadata, TaskPersistenceStatus, TaskType};
use crate::downloader::folder::FolderStatus;

/// 文件夹下载里一个已成功完成的文件（来自子任务历史，见 `get_completed_files_by_group`）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedGroupFile {
    /// 相对文件夹根目录的路径
    pub relative_path: String,
    /// 网盘侧文件身份；历史记录缺失或为 0 时为 `None`
    pub fs_id: Option<u64>,
    /// 文件大小（字节）
    pub file_size: u64,
}

/// 历史数据库管理器
pub struct HistoryDbManager {
    /// SQLite 连接
    conn: Mutex<Connection>,
}

impl HistoryDbManager {
    /// 创建新的历史数据库管理器
    pub fn new(db_path: &Path) -> Result<Self> {
        // 确保父目录存在
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let conn = Connection::open(db_path)?;
        let manager = Self {
            conn: Mutex::new(conn),
        };

        // 初始化表结构
        manager.init_tables()?;

        Ok(manager)
    }

    /// 初始化数据库表
    fn init_tables(&self) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        // 创建 task_history 表
        conn.execute(
            r#"
            CREATE TABLE IF NOT EXISTS task_history (
                task_id TEXT PRIMARY KEY,
                task_type TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                completed_at INTEGER,
                -- 下载任务字段
                fs_id INTEGER,
                remote_path TEXT,
                local_path TEXT,
                -- 上传任务字段
                source_path TEXT,
                target_path TEXT,
                upload_id TEXT,
                -- 转存任务字段
                share_link TEXT,
                share_pwd TEXT,
                transfer_target_path TEXT,
                transfer_status TEXT,
                transfer_file_name TEXT,
                auto_download INTEGER,
                -- 分享直下字段
                file_list_json TEXT,
                is_share_direct_download INTEGER,
                -- 共用字段
                file_size INTEGER,
                chunk_size INTEGER,
                total_chunks INTEGER,
                error_msg TEXT,
                -- 文件夹组信息
                group_id TEXT,
                group_root TEXT,
                relative_path TEXT,
                -- 备份字段
                is_backup INTEGER DEFAULT 0,
                backup_config_id TEXT,
                -- 关联字段
                transfer_task_id TEXT,
                download_task_ids TEXT,
                -- 兜底 JSON（用于存储不常用字段）
                metadata_json TEXT
            )
            "#,
            [],
        )?;

        // 创建 task_history 索引
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_task_history_type_completed ON task_history(task_type, completed_at)",
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_task_history_backup ON task_history(is_backup, backup_config_id, completed_at)",
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_task_history_status ON task_history(status, completed_at)",
            [],
        )?;
        // 文件夹恢复对账按 group_id 查已完成子任务（`get_completed_files_by_group`）
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_task_history_group ON task_history(group_id)",
            [],
        )?;

        // 创建 folder_history 表
        conn.execute(
            r#"
            CREATE TABLE IF NOT EXISTS folder_history (
                folder_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                remote_root TEXT NOT NULL,
                local_root TEXT NOT NULL,
                status TEXT NOT NULL,
                total_files INTEGER DEFAULT 0,
                total_size INTEGER DEFAULT 0,
                created_count INTEGER DEFAULT 0,
                completed_count INTEGER DEFAULT 0,
                downloaded_size INTEGER DEFAULT 0,
                scan_completed INTEGER DEFAULT 0,
                scan_progress TEXT,
                created_at INTEGER NOT NULL,
                started_at INTEGER,
                completed_at INTEGER,
                error TEXT,
                transfer_task_id TEXT,
                pending_files_json TEXT,
                skipped_count INTEGER DEFAULT 0,
                skipped_size INTEGER DEFAULT 0,
                skipped_entries_json TEXT
            )
            "#,
            [],
        )?;

        // 创建 folder_history 索引
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_folder_history_status ON folder_history(status, completed_at)",
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_folder_history_completed ON folder_history(completed_at)",
            [],
        )?;

        // 创建 cloud_dl_auto_download 表（离线下载自动下载配置）
        conn.execute(
            r#"
            CREATE TABLE IF NOT EXISTS cloud_dl_auto_download (
                task_id INTEGER PRIMARY KEY,
                enabled INTEGER NOT NULL DEFAULT 1,
                local_path TEXT,
                ask_each_time INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                triggered INTEGER NOT NULL DEFAULT 0,
                triggered_at INTEGER
            )
            "#,
            [],
        )?;

        // 兼容旧数据库：添加新列（已存在则忽略）
        let _ = conn.execute(
            "ALTER TABLE task_history ADD COLUMN file_list_json TEXT",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE task_history ADD COLUMN is_share_direct_download INTEGER",
            [],
        );
        let _ = conn.execute("ALTER TABLE task_history ADD COLUMN temp_dir TEXT", []);
        let _ = conn.execute(
            "ALTER TABLE task_history ADD COLUMN cleanup_status TEXT",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE task_history ADD COLUMN share_root_path TEXT",
            [],
        );
        // 🔥 多账号归属 — sqlite history 表也要支持 owner_uid，
        // 否则 row_to_task_metadata 永远返回 None，前端 DownloadsView/UploadsView 显示 UID:0
        let _ = conn.execute("ALTER TABLE task_history ADD COLUMN owner_uid INTEGER", []);
        let _ = conn.execute(
            "ALTER TABLE folder_history ADD COLUMN owner_uid INTEGER",
            [],
        );
        // 🔥 分享同步：文件夹下载也需要 backup_config_id 归属，否则重启后
        // 内部隐藏文件夹会退回 None 而重新泄漏进「下载管理」。
        let _ = conn.execute(
            "ALTER TABLE folder_history ADD COLUMN backup_config_id TEXT",
            [],
        );
        // 🔥 跳过统计与明细：已完成的文件夹归档到本表后，重启会从这里加载。
        //    不建列就会丢掉「跳过了几个/多少字节/哪些文件」，表现为重启后进度回到 0%、
        //    详情里的跳过行全部消失（issue #141 用户反馈）。
        let _ = conn.execute(
            "ALTER TABLE folder_history ADD COLUMN skipped_count INTEGER DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE folder_history ADD COLUMN skipped_size INTEGER DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE folder_history ADD COLUMN skipped_entries_json TEXT",
            [],
        );

        info!("历史数据库表初始化完成");
        Ok(())
    }

    // ========================================================================
    // task_history 操作
    // ========================================================================

    /// 添加任务到历史
    pub fn add_task_to_history(&self, metadata: &TaskMetadata) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let task_type = metadata.task_type.as_str();
        let status = metadata
            .status
            .map(|s| s.to_string())
            .unwrap_or_else(|| "completed".to_string());
        let download_task_ids = if metadata.download_task_ids.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&metadata.download_task_ids).unwrap_or_default())
        };

        conn.execute(
            r#"
            INSERT OR REPLACE INTO task_history (
                task_id, task_type, status, created_at, updated_at, completed_at,
                fs_id, remote_path, local_path,
                source_path, target_path, upload_id,
                share_link, share_pwd, transfer_target_path, transfer_status, transfer_file_name, auto_download,
                file_size, chunk_size, total_chunks, error_msg,
                group_id, group_root, relative_path,
                is_backup, backup_config_id,
                transfer_task_id, download_task_ids,
                file_list_json, is_share_direct_download,
                temp_dir, cleanup_status, share_root_path, owner_uid
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6,
                ?7, ?8, ?9,
                ?10, ?11, ?12,
                ?13, ?14, ?15, ?16, ?17, ?18,
                ?19, ?20, ?21, ?22,
                ?23, ?24, ?25,
                ?26, ?27,
                ?28, ?29,
                ?30, ?31,
                ?32, ?33, ?34, ?35
            )
            "#,
            params![
                metadata.task_id,
                task_type,
                status,
                metadata.created_at.timestamp(),
                metadata.updated_at.timestamp(),
                metadata.completed_at.map(|t| t.timestamp()),
                metadata.fs_id.map(|id| id as i64),
                metadata.remote_path,
                metadata.local_path.as_ref().map(|p| p.to_string_lossy().to_string()),
                metadata.source_path.as_ref().map(|p| p.to_string_lossy().to_string()),
                metadata.target_path,
                metadata.upload_id,
                metadata.share_link,
                metadata.share_pwd,
                metadata.transfer_target_path,
                metadata.transfer_status,
                metadata.transfer_file_name,
                metadata.auto_download.map(|b| if b { 1 } else { 0 }),
                metadata.file_size.map(|s| s as i64),
                metadata.chunk_size.map(|s| s as i64),
                metadata.total_chunks.map(|c| c as i64),
                metadata.error_msg,
                metadata.group_id,
                metadata.group_root,
                metadata.relative_path,
                if metadata.is_backup { 1 } else { 0 },
                metadata.backup_config_id,
                metadata.transfer_task_id,
                download_task_ids,
                metadata.file_list_json,
                metadata.is_share_direct_download.map(|b| if b { 1 } else { 0 }),
                metadata.temp_dir,
                metadata.cleanup_status.and_then(|s| serde_json::to_value(s).ok().and_then(|v| v.as_str().map(String::from))),
                metadata.share_root_path,
                // 🔥 多账号归属：Some(0) 也当作 None 写入（避免遗留 0 值被后续读成 Uid(0)）
                metadata.owner_uid.filter(|u| *u != 0).map(|u| u as i64),
            ],
        )?;

        debug!("已添加任务到历史数据库: {}", metadata.task_id);
        Ok(())
    }

    /// 批量添加任务到历史（使用事务）
    pub fn add_tasks_to_history_batch(&self, tasks: &[TaskMetadata]) -> Result<usize> {
        if tasks.is_empty() {
            return Ok(0);
        }

        let mut conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let tx = conn.transaction()?;
        let mut count = 0;

        {
            let mut stmt = tx.prepare(
                r#"
                INSERT OR REPLACE INTO task_history (
                    task_id, task_type, status, created_at, updated_at, completed_at,
                    fs_id, remote_path, local_path,
                    source_path, target_path, upload_id,
                    share_link, share_pwd, transfer_target_path, transfer_status, transfer_file_name, auto_download,
                    file_size, chunk_size, total_chunks, error_msg,
                    group_id, group_root, relative_path,
                    is_backup, backup_config_id,
                    transfer_task_id, download_task_ids,
                    file_list_json, is_share_direct_download,
                    temp_dir, cleanup_status, share_root_path, owner_uid
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6,
                    ?7, ?8, ?9,
                    ?10, ?11, ?12,
                    ?13, ?14, ?15, ?16, ?17, ?18,
                    ?19, ?20, ?21, ?22,
                    ?23, ?24, ?25,
                    ?26, ?27,
                    ?28, ?29,
                    ?30, ?31,
                    ?32, ?33, ?34, ?35
                )
                "#,
            )?;

            for metadata in tasks {
                let task_type = metadata.task_type.as_str();
                let status = metadata
                    .status
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| "completed".to_string());
                let download_task_ids = if metadata.download_task_ids.is_empty() {
                    None
                } else {
                    Some(serde_json::to_string(&metadata.download_task_ids).unwrap_or_default())
                };

                stmt.execute(params![
                    metadata.task_id,
                    task_type,
                    status,
                    metadata.created_at.timestamp(),
                    metadata.updated_at.timestamp(),
                    metadata.completed_at.map(|t| t.timestamp()),
                    metadata.fs_id.map(|id| id as i64),
                    metadata.remote_path,
                    metadata
                        .local_path
                        .as_ref()
                        .map(|p| p.to_string_lossy().to_string()),
                    metadata
                        .source_path
                        .as_ref()
                        .map(|p| p.to_string_lossy().to_string()),
                    metadata.target_path,
                    metadata.upload_id,
                    metadata.share_link,
                    metadata.share_pwd,
                    metadata.transfer_target_path,
                    metadata.transfer_status,
                    metadata.transfer_file_name,
                    metadata.auto_download.map(|b| if b { 1 } else { 0 }),
                    metadata.file_size.map(|s| s as i64),
                    metadata.chunk_size.map(|s| s as i64),
                    metadata.total_chunks.map(|c| c as i64),
                    metadata.error_msg,
                    metadata.group_id,
                    metadata.group_root,
                    metadata.relative_path,
                    if metadata.is_backup { 1 } else { 0 },
                    metadata.backup_config_id,
                    metadata.transfer_task_id,
                    download_task_ids,
                    metadata.file_list_json,
                    metadata
                        .is_share_direct_download
                        .map(|b| if b { 1 } else { 0 }),
                    metadata.temp_dir,
                    metadata.cleanup_status.and_then(|s| serde_json::to_value(s)
                        .ok()
                        .and_then(|v| v.as_str().map(String::from))),
                    metadata.share_root_path,
                    // 🔥 多账号归属：Some(0) 也当作 None 写入
                    metadata.owner_uid.filter(|u| *u != 0).map(|u| u as i64),
                ])?;
                count += 1;
            }
        }

        tx.commit()?;
        info!("批量添加 {} 个任务到历史数据库", count);
        Ok(count)
    }

    /// 加载所有任务历史到 DashMap
    pub fn load_all_task_history(&self) -> Result<Vec<TaskMetadata>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let mut stmt = conn.prepare(
            r#"
            SELECT
                task_id, task_type, status, created_at, updated_at, completed_at,
                fs_id, remote_path, local_path,
                source_path, target_path, upload_id,
                share_link, share_pwd, transfer_target_path, transfer_status, transfer_file_name, auto_download, file_list_json, is_share_direct_download,
                file_size, chunk_size, total_chunks, error_msg,
                group_id, group_root, relative_path,
                is_backup, backup_config_id,
                transfer_task_id, download_task_ids,
                temp_dir, cleanup_status, share_root_path, owner_uid
            FROM task_history
            ORDER BY completed_at DESC
            "#,
        )?;

        let rows = stmt.query_map([], |row| {
            Ok(TaskHistoryRow {
                task_id: row.get(0)?,
                task_type: row.get(1)?,
                status: row.get(2)?,
                created_at: row.get(3)?,
                updated_at: row.get(4)?,
                completed_at: row.get(5)?,
                fs_id: row.get(6)?,
                remote_path: row.get(7)?,
                local_path: row.get(8)?,
                source_path: row.get(9)?,
                target_path: row.get(10)?,
                upload_id: row.get(11)?,
                share_link: row.get(12)?,
                share_pwd: row.get(13)?,
                transfer_target_path: row.get(14)?,
                transfer_status: row.get(15)?,
                transfer_file_name: row.get(16)?,
                auto_download: row.get(17)?,
                file_list_json: row.get(18)?,
                is_share_direct_download: row.get(19)?,
                file_size: row.get(20)?,
                chunk_size: row.get(21)?,
                total_chunks: row.get(22)?,
                error_msg: row.get(23)?,
                group_id: row.get(24)?,
                group_root: row.get(25)?,
                relative_path: row.get(26)?,
                is_backup: row.get(27)?,
                backup_config_id: row.get(28)?,
                transfer_task_id: row.get(29)?,
                download_task_ids: row.get(30)?,
                temp_dir: row.get(31)?,
                cleanup_status: row.get(32)?,
                share_root_path: row.get(33)?,
                owner_uid: row.get(34)?,
            })
        })?;

        let mut tasks = Vec::new();
        for row in rows {
            match row {
                Ok(r) => match self.row_to_task_metadata(r) {
                    Ok(metadata) => tasks.push(metadata),
                    Err(e) => warn!("转换任务历史失败: {}", e),
                },
                Err(e) => warn!("读取任务历史行失败: {}", e),
            }
        }

        info!("从数据库加载了 {} 条任务历史", tasks.len());
        Ok(tasks)
    }

    /// 检查任务是否存在于历史中
    pub fn task_exists_in_history(&self, task_id: &str) -> Result<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM task_history WHERE task_id = ?1",
                params![task_id],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);

        Ok(exists)
    }

    /// 获取单个任务历史
    pub fn get_task_history(&self, task_id: &str) -> Result<Option<TaskMetadata>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let row: Option<TaskHistoryRow> = conn
            .query_row(
                r#"
                SELECT
                    task_id, task_type, status, created_at, updated_at, completed_at,
                    fs_id, remote_path, local_path,
                    source_path, target_path, upload_id,
                    share_link, share_pwd, transfer_target_path, transfer_status, transfer_file_name, auto_download, file_list_json, is_share_direct_download,
                    file_size, chunk_size, total_chunks, error_msg,
                    group_id, group_root, relative_path,
                    is_backup, backup_config_id,
                    transfer_task_id, download_task_ids,
                    temp_dir, cleanup_status, share_root_path, owner_uid
                FROM task_history
                WHERE task_id = ?1
                "#,
                params![task_id],
                |row| {
                    Ok(TaskHistoryRow {
                        task_id: row.get(0)?,
                        task_type: row.get(1)?,
                        status: row.get(2)?,
                        created_at: row.get(3)?,
                        updated_at: row.get(4)?,
                        completed_at: row.get(5)?,
                        fs_id: row.get(6)?,
                        remote_path: row.get(7)?,
                        local_path: row.get(8)?,
                        source_path: row.get(9)?,
                        target_path: row.get(10)?,
                        upload_id: row.get(11)?,
                        share_link: row.get(12)?,
                        share_pwd: row.get(13)?,
                        transfer_target_path: row.get(14)?,
                        transfer_status: row.get(15)?,
                        transfer_file_name: row.get(16)?,
                        auto_download: row.get(17)?,
                        file_list_json: row.get(18)?,
                        is_share_direct_download: row.get(19)?,
                        file_size: row.get(20)?,
                        chunk_size: row.get(21)?,
                        total_chunks: row.get(22)?,
                        error_msg: row.get(23)?,
                        group_id: row.get(24)?,
                        group_root: row.get(25)?,
                        relative_path: row.get(26)?,
                        is_backup: row.get(27)?,
                        backup_config_id: row.get(28)?,
                        transfer_task_id: row.get(29)?,
                        download_task_ids: row.get(30)?,
                        temp_dir: row.get(31)?,
                        cleanup_status: row.get(32)?,
                        share_root_path: row.get(33)?,
                        owner_uid: row.get(34)?,
                    })
                },
            )
            .optional()?;

        match row {
            Some(r) => Ok(Some(self.row_to_task_metadata(r)?)),
            None => Ok(None),
        }
    }

    /// 分页获取任务历史
    ///
    /// # Arguments
    /// * `offset` - 偏移量
    /// * `limit` - 每页数量
    ///
    /// # Returns
    /// * `(Vec<TaskMetadata>, usize)` - (任务列表, 总数)
    pub fn get_task_history_paginated(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<TaskMetadata>, usize)> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        // 获取总数
        let total: usize =
            conn.query_row("SELECT COUNT(*) FROM task_history", [], |row| row.get(0))?;

        // 获取分页数据
        let mut stmt = conn.prepare(
            r#"
            SELECT
                task_id, task_type, status, created_at, updated_at, completed_at,
                fs_id, remote_path, local_path,
                source_path, target_path, upload_id,
                share_link, share_pwd, transfer_target_path, transfer_status, transfer_file_name, auto_download, file_list_json, is_share_direct_download,
                file_size, chunk_size, total_chunks, error_msg,
                group_id, group_root, relative_path,
                is_backup, backup_config_id,
                transfer_task_id, download_task_ids,
                temp_dir, cleanup_status, share_root_path, owner_uid
            FROM task_history
            ORDER BY completed_at DESC
            LIMIT ?1 OFFSET ?2
            "#,
        )?;

        let rows = stmt.query_map(params![limit as i64, offset as i64], |row| {
            Ok(TaskHistoryRow {
                task_id: row.get(0)?,
                task_type: row.get(1)?,
                status: row.get(2)?,
                created_at: row.get(3)?,
                updated_at: row.get(4)?,
                completed_at: row.get(5)?,
                fs_id: row.get(6)?,
                remote_path: row.get(7)?,
                local_path: row.get(8)?,
                source_path: row.get(9)?,
                target_path: row.get(10)?,
                upload_id: row.get(11)?,
                share_link: row.get(12)?,
                share_pwd: row.get(13)?,
                transfer_target_path: row.get(14)?,
                transfer_status: row.get(15)?,
                transfer_file_name: row.get(16)?,
                auto_download: row.get(17)?,
                file_list_json: row.get(18)?,
                is_share_direct_download: row.get(19)?,
                file_size: row.get(20)?,
                chunk_size: row.get(21)?,
                total_chunks: row.get(22)?,
                error_msg: row.get(23)?,
                group_id: row.get(24)?,
                group_root: row.get(25)?,
                relative_path: row.get(26)?,
                is_backup: row.get(27)?,
                backup_config_id: row.get(28)?,
                transfer_task_id: row.get(29)?,
                download_task_ids: row.get(30)?,
                temp_dir: row.get(31)?,
                cleanup_status: row.get(32)?,
                share_root_path: row.get(33)?,
                owner_uid: row.get(34)?,
            })
        })?;

        let mut tasks = Vec::new();
        for row in rows {
            match row {
                Ok(r) => match self.row_to_task_metadata(r) {
                    Ok(metadata) => tasks.push(metadata),
                    Err(e) => warn!("转换任务历史失败: {}", e),
                },
                Err(e) => warn!("读取任务历史行失败: {}", e),
            }
        }

        Ok((tasks, total))
    }

    /// 按任务类型和状态获取任务历史
    ///
    /// # Arguments
    /// * `task_type` - 任务类型 (download, upload, transfer)
    /// * `status` - 任务状态 (completed, failed, etc.)
    /// * `offset` - 偏移量
    /// * `limit` - 每页数量
    ///
    /// # Returns
    /// * `(Vec<TaskMetadata>, usize)` - (任务列表, 总数)
    pub fn get_task_history_by_type_and_status(
        &self,
        task_type: &str,
        status: &str,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<TaskMetadata>, usize)> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        // 获取总数
        let total: usize = conn.query_row(
            "SELECT COUNT(*) FROM task_history WHERE task_type = ?1 AND status = ?2",
            params![task_type, status],
            |row| row.get(0),
        )?;

        // 获取分页数据
        let mut stmt = conn.prepare(
            r#"
            SELECT
                task_id, task_type, status, created_at, updated_at, completed_at,
                fs_id, remote_path, local_path,
                source_path, target_path, upload_id,
                share_link, share_pwd, transfer_target_path, transfer_status, transfer_file_name, auto_download, file_list_json, is_share_direct_download,
                file_size, chunk_size, total_chunks, error_msg,
                group_id, group_root, relative_path,
                is_backup, backup_config_id,
                transfer_task_id, download_task_ids,
                temp_dir, cleanup_status, share_root_path, owner_uid
            FROM task_history
            WHERE task_type = ?1 AND status = ?2
            ORDER BY completed_at DESC
            LIMIT ?3 OFFSET ?4
            "#,
        )?;

        let rows = stmt.query_map(
            params![task_type, status, limit as i64, offset as i64],
            |row| {
                Ok(TaskHistoryRow {
                    task_id: row.get(0)?,
                    task_type: row.get(1)?,
                    status: row.get(2)?,
                    created_at: row.get(3)?,
                    updated_at: row.get(4)?,
                    completed_at: row.get(5)?,
                    fs_id: row.get(6)?,
                    remote_path: row.get(7)?,
                    local_path: row.get(8)?,
                    source_path: row.get(9)?,
                    target_path: row.get(10)?,
                    upload_id: row.get(11)?,
                    share_link: row.get(12)?,
                    share_pwd: row.get(13)?,
                    transfer_target_path: row.get(14)?,
                    transfer_status: row.get(15)?,
                    transfer_file_name: row.get(16)?,
                    auto_download: row.get(17)?,
                    file_list_json: row.get(18)?,
                    is_share_direct_download: row.get(19)?,
                    file_size: row.get(20)?,
                    chunk_size: row.get(21)?,
                    total_chunks: row.get(22)?,
                    error_msg: row.get(23)?,
                    group_id: row.get(24)?,
                    group_root: row.get(25)?,
                    relative_path: row.get(26)?,
                    is_backup: row.get(27)?,
                    backup_config_id: row.get(28)?,
                    transfer_task_id: row.get(29)?,
                    download_task_ids: row.get(30)?,
                    temp_dir: row.get(31)?,
                    cleanup_status: row.get(32)?,
                    share_root_path: row.get(33)?,
                    owner_uid: row.get(34)?,
                })
            },
        )?;

        let mut tasks = Vec::new();
        for row in rows {
            match row {
                Ok(r) => match self.row_to_task_metadata(r) {
                    Ok(metadata) => tasks.push(metadata),
                    Err(e) => warn!("转换任务历史失败: {}", e),
                },
                Err(e) => warn!("读取任务历史行失败: {}", e),
            }
        }

        Ok((tasks, total))
    }

    /// 最近已完成的非备份任务：只取 `(task_id, 是否属于文件夹)` 两列
    ///
    /// 供菜单进度轮询统计「列表里的已完成任务」：排序和条数与
    /// `get_task_history_by_type_status_exclude_backup` 取列表时一致，但不读整行。
    pub fn list_recent_completed_task_ids(
        &self,
        task_type: &str,
        limit: usize,
    ) -> Result<Vec<(String, bool)>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let mut stmt = conn.prepare(
            r#"
            SELECT task_id, group_id IS NOT NULL
            FROM task_history
            WHERE task_type = ?1 AND status = 'completed' AND is_backup = 0
            ORDER BY completed_at DESC
            LIMIT ?2
            "#,
        )?;
        let rows = stmt.query_map(params![task_type, limit as i64], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// 全部文件夹历史的 `(folder_id, status)`
    ///
    /// 供菜单进度轮询统计，不读 `pending_files_json` 等大字段。
    pub fn list_folder_history_statuses(&self) -> Result<Vec<(String, String)>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let mut stmt = conn.prepare("SELECT folder_id, status FROM folder_history")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// 按任务类型和状态获取任务历史（排除备份任务）
    ///
    /// # Arguments
    /// * `task_type` - 任务类型 (download, upload, transfer)
    /// * `status` - 任务状态 (completed, failed, etc.)
    /// * `exclude_backup` - 是否排除备份任务
    /// * `offset` - 偏移量
    /// * `limit` - 每页数量
    ///
    /// # Returns
    /// * `(Vec<TaskMetadata>, usize)` - (任务列表, 总数)
    pub fn get_task_history_by_type_status_exclude_backup(
        &self,
        task_type: &str,
        status: &str,
        exclude_backup: bool,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<TaskMetadata>, usize)> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let backup_filter = if exclude_backup {
            "AND is_backup = 0"
        } else {
            ""
        };

        // 获取总数
        let count_sql = format!(
            "SELECT COUNT(*) FROM task_history WHERE task_type = ?1 AND status = ?2 {}",
            backup_filter
        );
        let total: usize =
            conn.query_row(&count_sql, params![task_type, status], |row| row.get(0))?;

        // 获取分页数据
        let query_sql = format!(
            r#"
            SELECT
                task_id, task_type, status, created_at, updated_at, completed_at,
                fs_id, remote_path, local_path,
                source_path, target_path, upload_id,
                share_link, share_pwd, transfer_target_path, transfer_status, transfer_file_name, auto_download, file_list_json, is_share_direct_download,
                file_size, chunk_size, total_chunks, error_msg,
                group_id, group_root, relative_path,
                is_backup, backup_config_id,
                transfer_task_id, download_task_ids,
                temp_dir, cleanup_status, share_root_path, owner_uid
            FROM task_history
            WHERE task_type = ?1 AND status = ?2 {}
            ORDER BY completed_at DESC
            LIMIT ?3 OFFSET ?4
            "#,
            backup_filter
        );

        let mut stmt = conn.prepare(&query_sql)?;
        let rows = stmt.query_map(
            params![task_type, status, limit as i64, offset as i64],
            |row| {
                Ok(TaskHistoryRow {
                    task_id: row.get(0)?,
                    task_type: row.get(1)?,
                    status: row.get(2)?,
                    created_at: row.get(3)?,
                    updated_at: row.get(4)?,
                    completed_at: row.get(5)?,
                    fs_id: row.get(6)?,
                    remote_path: row.get(7)?,
                    local_path: row.get(8)?,
                    source_path: row.get(9)?,
                    target_path: row.get(10)?,
                    upload_id: row.get(11)?,
                    share_link: row.get(12)?,
                    share_pwd: row.get(13)?,
                    transfer_target_path: row.get(14)?,
                    transfer_status: row.get(15)?,
                    transfer_file_name: row.get(16)?,
                    auto_download: row.get(17)?,
                    file_list_json: row.get(18)?,
                    is_share_direct_download: row.get(19)?,
                    file_size: row.get(20)?,
                    chunk_size: row.get(21)?,
                    total_chunks: row.get(22)?,
                    error_msg: row.get(23)?,
                    group_id: row.get(24)?,
                    group_root: row.get(25)?,
                    relative_path: row.get(26)?,
                    is_backup: row.get(27)?,
                    backup_config_id: row.get(28)?,
                    transfer_task_id: row.get(29)?,
                    download_task_ids: row.get(30)?,
                    temp_dir: row.get(31)?,
                    cleanup_status: row.get(32)?,
                    share_root_path: row.get(33)?,
                    owner_uid: row.get(34)?,
                })
            },
        )?;

        let mut tasks = Vec::new();
        for row in rows {
            match row {
                Ok(r) => match self.row_to_task_metadata(r) {
                    Ok(metadata) => tasks.push(metadata),
                    Err(e) => warn!("转换任务历史失败: {}", e),
                },
                Err(e) => warn!("读取任务历史行失败: {}", e),
            }
        }

        Ok((tasks, total))
    }

    /// 批量删除任务历史（按任务类型和状态）
    pub fn remove_tasks_by_type_and_status(&self, task_type: &str, status: &str) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = conn.execute(
            "DELETE FROM task_history WHERE task_type = ?1 AND status = ?2
             AND (task_type != 'upload' OR is_backup = 0)",
            params![task_type, status],
        )?;

        if deleted > 0 {
            info!(
                "已从历史数据库中删除 {} 个 {} 类型的 {} 状态任务",
                deleted, task_type, status
            );
        }
        Ok(deleted)
    }

    /// 批量删除任务历史（按任务类型 + 状态 + 归属 UID 过滤）
    ///
    /// 共享 manager 设计下「清除已完成 / 清除失败」
    /// 必须按 owner_uid 严格过滤，避免跨账号误删历史。
    ///
    /// - `owner_uid = Some(uid)` → 仅删该账号的记录
    /// - `owner_uid = None`      → 行为同 `remove_tasks_by_type_and_status`（跨账号清理）
    pub fn remove_tasks_by_type_status_owner(
        &self,
        task_type: &str,
        status: &str,
        owner_uid: Option<u64>,
    ) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = match owner_uid {
            Some(uid) => conn.execute(
                "DELETE FROM task_history WHERE task_type = ?1 AND status = ?2 AND owner_uid = ?3
                 AND (task_type != 'upload' OR is_backup = 0)",
                params![task_type, status, uid as i64],
            )?,
            None => conn.execute(
                "DELETE FROM task_history WHERE task_type = ?1 AND status = ?2
                 AND (task_type != 'upload' OR is_backup = 0)",
                params![task_type, status],
            )?,
        };

        if deleted > 0 {
            info!(
                "已从历史数据库中删除 {} 个 {} 类型的 {} 状态任务（owner_uid={:?}）",
                deleted, task_type, status, owner_uid
            );
        }
        Ok(deleted)
    }

    /// 按 task_type + owner_uid 删除全部任务历史（无状态过滤）
    ///
    /// 用于 `force_delete_account` 链路彻底清理
    /// 该账号的所有 transfer/download/upload 历史（不论状态）。
    ///
    /// - `owner_uid = Some(uid)` → 仅删该账号的记录
    /// - `owner_uid = None`      → 跨账号清理（仅按 task_type 过滤）
    pub fn remove_tasks_by_type_owner(
        &self,
        task_type: &str,
        owner_uid: Option<u64>,
    ) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = match owner_uid {
            Some(uid) => conn.execute(
                "DELETE FROM task_history WHERE task_type = ?1 AND owner_uid = ?2",
                params![task_type, uid as i64],
            )?,
            None => conn.execute(
                "DELETE FROM task_history WHERE task_type = ?1",
                params![task_type],
            )?,
        };

        if deleted > 0 {
            info!(
                "已从历史数据库中删除 {} 个 {} 类型任务（owner_uid={:?}, 无状态过滤）",
                deleted, task_type, owner_uid
            );
        }
        Ok(deleted)
    }

    /// 按 owner_uid 删除全部文件夹历史（用于账号级清理）
    pub fn remove_folders_by_owner(&self, owner_uid: u64) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = conn.execute(
            "DELETE FROM folder_history WHERE owner_uid = ?1",
            params![owner_uid as i64],
        )?;

        if deleted > 0 {
            info!(
                "已从历史数据库中删除 {} 个文件夹历史（owner_uid={}）",
                deleted, owner_uid
            );
        }
        Ok(deleted)
    }

    /// 从历史中删除任务
    pub fn remove_task_from_history(&self, task_id: &str) -> Result<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = conn.execute(
            "DELETE FROM task_history WHERE task_id = ?1",
            params![task_id],
        )?;

        if deleted > 0 {
            info!("已从历史数据库中删除任务: {}", task_id);
        }
        Ok(deleted > 0)
    }

    /// 🔥 按 group_id 查询已成功完成的子任务（每个文件一条）
    ///
    /// 用于文件夹下载恢复时对账：已完成的子任务在归档后会从活跃任务表移除，仅存在于
    /// 本历史库。据此可以
    /// - 剔除陈旧 `pending_files` 快照里已下完的文件，避免重复下载（issue #141）；
    /// - 补回快照里漏记的完成数 —— 子任务归档在先、文件夹快照落盘在后，强杀落在两者
    ///   之间时，快照里的 `completed_count` 会少记，文件夹永远凑不满 `total_files`。
    ///
    /// 同一个文件可能被重复建过任务，这里按 `relative_path` 去重。只返回
    /// `relative_path` 非空的记录（单文件下载无此字段）。
    pub fn get_completed_files_by_group(&self, group_id: &str) -> Result<Vec<CompletedGroupFile>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let mut stmt = conn.prepare(
            "SELECT relative_path, MAX(fs_id), MAX(file_size) FROM task_history \
             WHERE group_id = ?1 AND status = 'completed' \
             AND relative_path IS NOT NULL AND relative_path != '' \
             GROUP BY relative_path",
        )?;

        let rows = stmt.query_map(params![group_id], |row| {
            Ok(CompletedGroupFile {
                relative_path: row.get::<_, String>(0)?,
                fs_id: row
                    .get::<_, Option<i64>>(1)?
                    .filter(|id| *id > 0)
                    .map(|id| id as u64),
                file_size: row.get::<_, Option<i64>>(2)?.unwrap_or(0).max(0) as u64,
            })
        })?;

        let mut result = Vec::new();
        for row in rows {
            match row {
                Ok(file) => result.push(file),
                Err(e) => warn!("读取已完成子任务记录失败: {}", e),
            }
        }

        Ok(result)
    }

    /// 按 group_id 查询已成功完成的子任务落盘的本地路径（去重）
    ///
    /// 用于"取消文件夹下载并删除文件"：只删除本次文件夹下载产生的文件，而不是把
    /// 整个本地目录连同用户原有文件一起删掉。已完成子任务归档后不在活跃任务表里，
    /// 只能从这里拿到它们的本地路径（加密文件为解密后的路径）。
    pub fn get_completed_local_paths_by_group(&self, group_id: &str) -> Result<Vec<PathBuf>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let mut stmt = conn.prepare(
            "SELECT DISTINCT local_path FROM task_history \
             WHERE group_id = ?1 AND task_type = 'download' AND status = 'completed' \
             AND local_path IS NOT NULL AND local_path != ''",
        )?;
        let rows = stmt.query_map(params![group_id], |row| row.get::<_, String>(0))?;

        let mut result = Vec::new();
        for row in rows {
            match row {
                Ok(path) => result.push(PathBuf::from(path)),
                Err(e) => warn!("读取已完成子任务本地路径失败: {}", e),
            }
        }
        Ok(result)
    }

    /// 按 group_id 删除任务
    pub fn remove_tasks_by_group(&self, group_id: &str) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = conn.execute(
            "DELETE FROM task_history WHERE group_id = ?1",
            params![group_id],
        )?;

        if deleted > 0 {
            info!(
                "已从历史数据库中删除文件夹 {} 的 {} 个子任务",
                group_id, deleted
            );
        }
        Ok(deleted)
    }

    /// 按 backup_config_id 删除任务历史
    ///
    /// 用于删除分享同步订阅时,清掉其名下 `share-sync:{订阅id}` 归属的内部转存/下载
    /// 历史记录,避免订阅删除后留下孤儿脏数据。
    pub fn remove_tasks_by_backup_config(&self, backup_config_id: &str) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = conn.execute(
            "DELETE FROM task_history WHERE backup_config_id = ?1",
            params![backup_config_id],
        )?;

        if deleted > 0 {
            info!(
                "已从历史数据库删除归属 {} 的 {} 个任务",
                backup_config_id, deleted
            );
        }
        Ok(deleted)
    }

    /// 清理过期的任务历史
    pub fn cleanup_expired_task_history(&self, retention_days: u64) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let cutoff_timestamp = (Utc::now() - Duration::days(retention_days as i64)).timestamp();

        let deleted = conn.execute(
            "DELETE FROM task_history WHERE completed_at IS NOT NULL AND completed_at < ?1",
            params![cutoff_timestamp],
        )?;

        if deleted > 0 {
            info!(
                "已清理 {} 条过期任务历史（超过 {} 天）",
                deleted, retention_days
            );
        }
        Ok(deleted)
    }

    // ========================================================================
    // folder_history 操作
    // ========================================================================

    /// 添加文件夹到历史
    pub fn add_folder_to_history(&self, folder: &FolderPersisted) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let status = format!("{:?}", folder.status).to_lowercase();
        // 🔥 跳过明细：空数组存 NULL，避免每行都塞一个 "[]"
        let skipped_entries_json = if folder.skipped_entries.is_empty() {
            None
        } else {
            serde_json::to_string(&folder.skipped_entries).ok()
        };
        let pending_files_json = if folder.pending_files.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&folder.pending_files).unwrap_or_default())
        };

        conn.execute(
            r#"
            INSERT OR REPLACE INTO folder_history (
                folder_id, name, remote_root, local_root, status,
                total_files, total_size, created_count, completed_count, downloaded_size,
                scan_completed, scan_progress,
                created_at, started_at, completed_at, error,
                transfer_task_id, pending_files_json, owner_uid, backup_config_id,
                skipped_count, skipped_size, skipped_entries_json
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5,
                ?6, ?7, ?8, ?9, ?10,
                ?11, ?12,
                ?13, ?14, ?15, ?16,
                ?17, ?18, ?19, ?20,
                ?21, ?22, ?23
            )
            "#,
            params![
                folder.id,
                folder.name,
                folder.remote_root,
                folder.local_root.to_string_lossy().to_string(),
                status,
                folder.total_files as i64,
                folder.total_size as i64,
                folder.created_count as i64,
                folder.completed_count as i64,
                folder.downloaded_size as i64,
                if folder.scan_completed { 1 } else { 0 },
                folder.scan_progress,
                folder.created_at,
                folder.started_at,
                folder.completed_at,
                folder.error,
                folder.transfer_task_id,
                pending_files_json,
                // 🔥 多账号归属：Some(0) 也当 None 写入
                folder.owner_uid.filter(|u| *u != 0).map(|u| u as i64),
                folder.backup_config_id,
                folder.skipped_count as i64,
                folder.skipped_size as i64,
                skipped_entries_json,
            ],
        )?;

        debug!("已添加文件夹到历史数据库: {}", folder.id);
        Ok(())
    }

    /// 批量添加文件夹到历史
    pub fn add_folders_to_history_batch(&self, folders: &[FolderPersisted]) -> Result<usize> {
        if folders.is_empty() {
            return Ok(0);
        }

        let mut conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let tx = conn.transaction()?;
        let mut count = 0;

        {
            let mut stmt = tx.prepare(
                r#"
                INSERT OR REPLACE INTO folder_history (
                    folder_id, name, remote_root, local_root, status,
                    total_files, total_size, created_count, completed_count, downloaded_size,
                    scan_completed, scan_progress,
                    created_at, started_at, completed_at, error,
                    transfer_task_id, pending_files_json, owner_uid, backup_config_id,
                    skipped_count, skipped_size, skipped_entries_json
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5,
                    ?6, ?7, ?8, ?9, ?10,
                    ?11, ?12,
                    ?13, ?14, ?15, ?16,
                    ?17, ?18, ?19, ?20,
                    ?21, ?22, ?23
                )
                "#,
            )?;

            for folder in folders {
                let status = format!("{:?}", folder.status).to_lowercase();
                // 🔥 跳过明细：空数组存 NULL，避免每行都塞一个 "[]"
                let skipped_entries_json = if folder.skipped_entries.is_empty() {
                    None
                } else {
                    serde_json::to_string(&folder.skipped_entries).ok()
                };
                let pending_files_json = if folder.pending_files.is_empty() {
                    None
                } else {
                    Some(serde_json::to_string(&folder.pending_files).unwrap_or_default())
                };

                stmt.execute(params![
                    folder.id,
                    folder.name,
                    folder.remote_root,
                    folder.local_root.to_string_lossy().to_string(),
                    status,
                    folder.total_files as i64,
                    folder.total_size as i64,
                    folder.created_count as i64,
                    folder.completed_count as i64,
                    folder.downloaded_size as i64,
                    if folder.scan_completed { 1 } else { 0 },
                    folder.scan_progress,
                    folder.created_at,
                    folder.started_at,
                    folder.completed_at,
                    folder.error,
                    folder.transfer_task_id,
                    pending_files_json,
                    // 🔥 多账号归属：Some(0) 也当 None 写入
                    folder.owner_uid.filter(|u| *u != 0).map(|u| u as i64),
                    folder.backup_config_id,
                    folder.skipped_count as i64,
                    folder.skipped_size as i64,
                    skipped_entries_json,
                ])?;
                count += 1;
            }
        }

        tx.commit()?;
        info!("批量添加 {} 个文件夹到历史数据库", count);
        Ok(count)
    }

    /// 加载所有文件夹历史
    pub fn load_all_folder_history(&self) -> Result<Vec<FolderPersisted>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let mut stmt = conn.prepare(
            r#"
            SELECT
                folder_id, name, remote_root, local_root, status,
                total_files, total_size, created_count, completed_count, downloaded_size,
                scan_completed, scan_progress,
                created_at, started_at, completed_at, error,
                transfer_task_id, pending_files_json, owner_uid, backup_config_id,
                skipped_count, skipped_size, skipped_entries_json
            FROM folder_history
            ORDER BY completed_at DESC
            "#,
        )?;

        let rows = stmt.query_map([], |row| {
            Ok(FolderHistoryRow {
                folder_id: row.get(0)?,
                name: row.get(1)?,
                remote_root: row.get(2)?,
                local_root: row.get(3)?,
                status: row.get(4)?,
                total_files: row.get(5)?,
                total_size: row.get(6)?,
                created_count: row.get(7)?,
                completed_count: row.get(8)?,
                downloaded_size: row.get(9)?,
                scan_completed: row.get(10)?,
                scan_progress: row.get(11)?,
                created_at: row.get(12)?,
                started_at: row.get(13)?,
                completed_at: row.get(14)?,
                error: row.get(15)?,
                transfer_task_id: row.get(16)?,
                pending_files_json: row.get(17)?,
                owner_uid: row.get(18)?,
                backup_config_id: row.get(19)?,
                skipped_count: row.get(20).unwrap_or(0),
                skipped_size: row.get(21).unwrap_or(0),
                skipped_entries_json: row.get(22).unwrap_or(None),
            })
        })?;

        let mut folders = Vec::new();
        for row in rows {
            match row {
                Ok(r) => match self.row_to_folder_persisted(r) {
                    Ok(folder) => folders.push(folder),
                    Err(e) => warn!("转换文件夹历史失败: {}", e),
                },
                Err(e) => warn!("读取文件夹历史行失败: {}", e),
            }
        }

        info!("从数据库加载了 {} 条文件夹历史", folders.len());
        Ok(folders)
    }

    /// 检查文件夹是否存在于历史中
    pub fn folder_exists_in_history(&self, folder_id: &str) -> Result<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM folder_history WHERE folder_id = ?1",
                params![folder_id],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);

        Ok(exists)
    }

    /// 从历史中删除文件夹
    pub fn remove_folder_from_history(&self, folder_id: &str) -> Result<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = conn.execute(
            "DELETE FROM folder_history WHERE folder_id = ?1",
            params![folder_id],
        )?;

        if deleted > 0 {
            info!("已从历史数据库中删除文件夹: {}", folder_id);
        }
        Ok(deleted > 0)
    }

    /// 删除所有已完成的文件夹历史
    pub fn remove_completed_folders(&self) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = conn.execute("DELETE FROM folder_history WHERE status = 'completed'", [])?;

        if deleted > 0 {
            info!("已从历史数据库中删除 {} 个已完成的文件夹", deleted);
        }
        Ok(deleted)
    }

    /// 删除指定 owner_uid 下已完成的文件夹历史
    ///
    /// - `owner_uid = Some(uid)` → 仅删该账号的记录
    /// - `owner_uid = None`      → 行为同 `remove_completed_folders`
    pub fn remove_completed_folders_for_owner(&self, owner_uid: Option<u64>) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = match owner_uid {
            Some(uid) => conn.execute(
                "DELETE FROM folder_history WHERE status = 'completed' AND owner_uid = ?1",
                params![uid as i64],
            )?,
            None => conn.execute("DELETE FROM folder_history WHERE status = 'completed'", [])?,
        };

        if deleted > 0 {
            info!(
                "已从历史数据库中删除 {} 个已完成的文件夹（owner_uid={:?}）",
                deleted, owner_uid
            );
        }
        Ok(deleted)
    }

    /// 清理过期的文件夹历史
    pub fn cleanup_expired_folder_history(&self, retention_days: u64) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let cutoff_timestamp = (Utc::now() - Duration::days(retention_days as i64)).timestamp();

        let deleted = conn.execute(
            "DELETE FROM folder_history WHERE completed_at IS NOT NULL AND completed_at < ?1",
            params![cutoff_timestamp],
        )?;

        if deleted > 0 {
            info!(
                "已清理 {} 条过期文件夹历史（超过 {} 天）",
                deleted, retention_days
            );
        }
        Ok(deleted)
    }

    // ========================================================================
    // 备份任务兜底同步方法
    // ========================================================================

    /// 查询已完成的备份任务（用于服务重启时的兜底同步）
    ///
    /// 返回所有 is_backup = 1 且 status = 'completed' 的任务
    /// 包含 task_id 和 file_size（用于更新 backup_file_tasks 的 transferred_bytes）
    pub fn load_completed_backup_tasks(&self) -> Result<Vec<(String, u64)>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let mut stmt = conn.prepare(
            r#"
            SELECT task_id, COALESCE(file_size, 0) as file_size
            FROM task_history
            WHERE is_backup = 1 AND status = 'completed'
            "#,
        )?;

        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u64))
        })?;

        let mut results = Vec::new();
        for row in rows {
            match row {
                Ok(r) => results.push(r),
                Err(e) => warn!("读取已完成备份任务失败: {}", e),
            }
        }

        Ok(results)
    }

    // ========================================================================
    // 辅助方法
    // ========================================================================

    /// 将数据库行转换为 TaskMetadata
    fn row_to_task_metadata(&self, row: TaskHistoryRow) -> Result<TaskMetadata> {
        let task_type = match row.task_type.as_str() {
            "download" => TaskType::Download,
            "upload" => TaskType::Upload,
            "transfer" => TaskType::Transfer,
            _ => return Err(anyhow!("未知的任务类型: {}", row.task_type)),
        };

        let status = match row.status.as_str() {
            "pending" => Some(TaskPersistenceStatus::Pending),
            "downloading" => Some(TaskPersistenceStatus::Downloading),
            "uploading" => Some(TaskPersistenceStatus::Uploading),
            "transferring" => Some(TaskPersistenceStatus::Transferring),
            "paused" => Some(TaskPersistenceStatus::Paused),
            "completed" => Some(TaskPersistenceStatus::Completed),
            "failed" => Some(TaskPersistenceStatus::Failed),
            _ => None,
        };

        let download_task_ids: Vec<String> = row
            .download_task_ids
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();

        Ok(TaskMetadata {
            task_id: row.task_id,
            task_type,
            created_at: Utc
                .timestamp_opt(row.created_at, 0)
                .single()
                .unwrap_or_else(Utc::now),
            updated_at: Utc
                .timestamp_opt(row.updated_at, 0)
                .single()
                .unwrap_or_else(Utc::now),
            fs_id: row.fs_id.map(|id| id as u64),
            transfer_task_id: row.transfer_task_id,
            remote_path: row.remote_path,
            local_path: row.local_path.map(std::path::PathBuf::from),
            file_size: row.file_size.map(|s| s as u64),
            chunk_size: row.chunk_size.map(|s| s as u64),
            total_chunks: row.total_chunks.map(|c| c as usize),
            source_path: row.source_path.map(std::path::PathBuf::from),
            target_path: row.target_path,
            upload_id: row.upload_id,
            upload_id_created_at: None,
            share_link: row.share_link,
            share_pwd: row.share_pwd,
            transfer_target_path: row.transfer_target_path,
            transfer_status: row.transfer_status,
            download_task_ids,
            share_info_json: None,
            auto_download: row.auto_download.map(|v| v != 0),
            transfer_file_name: row.transfer_file_name,
            file_list_json: row.file_list_json,
            // 分享直下字段
            is_share_direct_download: row.is_share_direct_download.map(|v| v != 0),
            temp_dir: row.temp_dir,
            cleanup_status: row
                .cleanup_status
                .and_then(|s| serde_json::from_value(serde_json::Value::String(s)).ok()),
            // SQLite 历史镜像现已持久化分享根路径，恢复时与 WAL `.meta` 等价
            share_root_path: row.share_root_path,
            group_id: row.group_id,
            group_root: row.group_root,
            relative_path: row.relative_path,
            status,
            completed_at: row
                .completed_at
                .and_then(|ts| Utc.timestamp_opt(ts, 0).single()),
            error_msg: row.error_msg,
            is_backup: row.is_backup.map(|v| v != 0).unwrap_or(false),
            backup_config_id: row.backup_config_id,
            original_remote_path: None,
            // 加密字段
            encrypt_enabled: false,
            is_encrypted: false,
            encryption_key_version: None,
            // 🔥 多账号归属：从列读出；NULL 行仍返 None、
            // 由上游恢复逻辑按迁移矩阵“分支 C”回填 active_uid。
            owner_uid: row.owner_uid.map(|u| u as u64),
            failure_reason: None,
            paused_by_user: None,
        })
    }

    /// 将数据库行转换为 FolderPersisted
    fn row_to_folder_persisted(&self, row: FolderHistoryRow) -> Result<FolderPersisted> {
        let status = match row.status.as_str() {
            "scanning" => FolderStatus::Scanning,
            "downloading" => FolderStatus::Downloading,
            "paused" => FolderStatus::Paused,
            "completed" => FolderStatus::Completed,
            "failed" => FolderStatus::Failed,
            "cancelled" => FolderStatus::Cancelled,
            _ => FolderStatus::Scanning, // 默认为 Scanning
        };

        let pending_files = row
            .pending_files_json
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();

        Ok(FolderPersisted {
            id: row.folder_id,
            name: row.name,
            remote_root: row.remote_root,
            local_root: std::path::PathBuf::from(row.local_root),
            status,
            total_files: row.total_files as u64,
            total_size: row.total_size as u64,
            created_count: row.created_count as u64,
            completed_count: row.completed_count as u64,
            downloaded_size: row.downloaded_size as u64,
            scan_completed: row.scan_completed != 0,
            scan_progress: row.scan_progress,
            pending_files,
            // 历史库存的是已归档的终态文件夹，不会再走补任务/完成计数，故不建列
            counted_fs_ids: std::collections::HashSet::new(),
            created_at: row.created_at,
            started_at: row.started_at,
            completed_at: row.completed_at,
            error: row.error,
            transfer_task_id: row.transfer_task_id,
            backup_config_id: row.backup_config_id,
            // 🔥 多账号归属：从列读出
            owner_uid: row.owner_uid.map(|u| u as u64),
            failure_reason: None,
            paused_by_user: None,
            // 历史库存的是已归档的终态文件夹，不会再走补任务，冲突策略无意义，故不建列
            conflict_strategy: None,
            skipped_count: row.skipped_count.max(0) as u64,
            skipped_size: row.skipped_size.max(0) as u64,
            skipped_entries: row
                .skipped_entries_json
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or_default(),
        })
    }
}

// ========================================================================
// 辅助结构体
// ========================================================================

/// 任务历史行
struct TaskHistoryRow {
    task_id: String,
    task_type: String,
    status: String,
    created_at: i64,
    updated_at: i64,
    completed_at: Option<i64>,
    fs_id: Option<i64>,
    remote_path: Option<String>,
    local_path: Option<String>,
    source_path: Option<String>,
    target_path: Option<String>,
    upload_id: Option<String>,
    share_link: Option<String>,
    share_pwd: Option<String>,
    transfer_target_path: Option<String>,
    transfer_status: Option<String>,
    transfer_file_name: Option<String>,
    auto_download: Option<i64>,
    file_list_json: Option<String>,
    is_share_direct_download: Option<i64>,
    file_size: Option<i64>,
    chunk_size: Option<i64>,
    total_chunks: Option<i64>,
    error_msg: Option<String>,
    group_id: Option<String>,
    group_root: Option<String>,
    relative_path: Option<String>,
    is_backup: Option<i64>,
    backup_config_id: Option<String>,
    transfer_task_id: Option<String>,
    download_task_ids: Option<String>,
    temp_dir: Option<String>,
    cleanup_status: Option<String>,
    share_root_path: Option<String>,
    /// 多账号归属 UID；NULL 行视作历史遗留
    owner_uid: Option<i64>,
}

/// 文件夹历史行
struct FolderHistoryRow {
    folder_id: String,
    name: String,
    remote_root: String,
    local_root: String,
    status: String,
    total_files: i64,
    total_size: i64,
    created_count: i64,
    completed_count: i64,
    downloaded_size: i64,
    scan_completed: i64,
    scan_progress: Option<String>,
    created_at: i64,
    started_at: Option<i64>,
    completed_at: Option<i64>,
    error: Option<String>,
    transfer_task_id: Option<String>,
    pending_files_json: Option<String>,
    /// 多账号归属 UID
    owner_uid: Option<i64>,
    /// 归属备份配置 ID（内部隐藏文件夹下载）
    backup_config_id: Option<String>,
    /// 因冲突策略跳过的文件数
    skipped_count: i64,
    /// 因冲突策略跳过的字节数
    skipped_size: i64,
    /// 跳过文件明细（JSON 数组）
    skipped_entries_json: Option<String>,
}

// ========================================================================
// 离线下载自动下载配置
// ========================================================================

/// 离线下载自动下载配置（用于持久化）
#[derive(Debug, Clone)]
pub struct CloudDlAutoDownloadConfig {
    /// 离线下载任务 ID
    pub task_id: i64,
    /// 是否启用自动下载
    pub enabled: bool,
    /// 本地下载目录
    pub local_path: Option<String>,
    /// 完成时是否每次询问下载目录
    pub ask_each_time: bool,
    /// 创建时间戳
    pub created_at: i64,
    /// 是否已触发自动下载（防止重复触发）
    pub triggered: bool,
    /// 触发时间戳（触发自动下载的时间）
    pub triggered_at: Option<i64>,
}

// ========================================================================
// cloud_dl_auto_download 操作
// ========================================================================

impl HistoryDbManager {
    /// 保存离线下载自动下载配置
    pub fn save_cloud_dl_auto_download(&self, config: &CloudDlAutoDownloadConfig) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        conn.execute(
            r#"
            INSERT OR REPLACE INTO cloud_dl_auto_download (
                task_id, enabled, local_path, ask_each_time, created_at, triggered, triggered_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            "#,
            params![
                config.task_id,
                if config.enabled { 1 } else { 0 },
                config.local_path,
                if config.ask_each_time { 1 } else { 0 },
                config.created_at,
                if config.triggered { 1 } else { 0 },
                config.triggered_at,
            ],
        )?;

        debug!("已保存离线下载自动下载配置: task_id={}", config.task_id);
        Ok(())
    }

    /// 标记自动下载已触发（防止重复触发）
    pub fn mark_cloud_dl_auto_download_triggered(&self, task_id: i64) -> Result<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let now = chrono::Utc::now().timestamp();
        let updated = conn.execute(
            "UPDATE cloud_dl_auto_download SET triggered = 1, triggered_at = ?1 WHERE task_id = ?2 AND triggered = 0",
            params![now, task_id],
        )?;

        if updated > 0 {
            info!("已标记离线下载自动下载为已触发: task_id={}", task_id);
        }
        Ok(updated > 0)
    }

    /// 删除离线下载自动下载配置
    pub fn remove_cloud_dl_auto_download(&self, task_id: i64) -> Result<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = conn.execute(
            "DELETE FROM cloud_dl_auto_download WHERE task_id = ?1",
            params![task_id],
        )?;

        if deleted > 0 {
            debug!("已删除离线下载自动下载配置: task_id={}", task_id);
        }
        Ok(deleted > 0)
    }

    /// 加载所有未触发的离线下载自动下载配置
    ///
    /// 只返回 triggered = 0 的配置，用于服务重启后恢复监听
    pub fn load_pending_cloud_dl_auto_download(&self) -> Result<Vec<CloudDlAutoDownloadConfig>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let mut stmt = conn.prepare(
            r#"
            SELECT task_id, enabled, local_path, ask_each_time, created_at, triggered, triggered_at
            FROM cloud_dl_auto_download
            WHERE triggered = 0
            "#,
        )?;

        let rows = stmt.query_map([], |row| {
            Ok(CloudDlAutoDownloadConfig {
                task_id: row.get(0)?,
                enabled: row.get::<_, i64>(1)? != 0,
                local_path: row.get(2)?,
                ask_each_time: row.get::<_, i64>(3)? != 0,
                created_at: row.get(4)?,
                triggered: row.get::<_, i64>(5)? != 0,
                triggered_at: row.get(6)?,
            })
        })?;

        let mut configs = Vec::new();
        for row in rows {
            match row {
                Ok(config) => configs.push(config),
                Err(e) => warn!("读取离线下载自动下载配置失败: {}", e),
            }
        }

        info!(
            "从数据库加载了 {} 条待触发的离线下载自动下载配置",
            configs.len()
        );
        Ok(configs)
    }

    /// 加载所有离线下载自动下载配置（包括已触发的）
    pub fn load_all_cloud_dl_auto_download(&self) -> Result<Vec<CloudDlAutoDownloadConfig>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let mut stmt = conn.prepare(
            r#"
            SELECT task_id, enabled, local_path, ask_each_time, created_at, triggered, triggered_at
            FROM cloud_dl_auto_download
            "#,
        )?;

        let rows = stmt.query_map([], |row| {
            Ok(CloudDlAutoDownloadConfig {
                task_id: row.get(0)?,
                enabled: row.get::<_, i64>(1)? != 0,
                local_path: row.get(2)?,
                ask_each_time: row.get::<_, i64>(3)? != 0,
                created_at: row.get(4)?,
                triggered: row.get::<_, i64>(5)? != 0,
                triggered_at: row.get(6)?,
            })
        })?;

        let mut configs = Vec::new();
        for row in rows {
            match row {
                Ok(config) => configs.push(config),
                Err(e) => warn!("读取离线下载自动下载配置失败: {}", e),
            }
        }

        info!("从数据库加载了 {} 条离线下载自动下载配置", configs.len());
        Ok(configs)
    }

    /// 获取单个离线下载自动下载配置
    pub fn get_cloud_dl_auto_download(
        &self,
        task_id: i64,
    ) -> Result<Option<CloudDlAutoDownloadConfig>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let config = conn
            .query_row(
                r#"
                SELECT task_id, enabled, local_path, ask_each_time, created_at, triggered, triggered_at
                FROM cloud_dl_auto_download
                WHERE task_id = ?1
                "#,
                params![task_id],
                |row| {
                    Ok(CloudDlAutoDownloadConfig {
                        task_id: row.get(0)?,
                        enabled: row.get::<_, i64>(1)? != 0,
                        local_path: row.get(2)?,
                        ask_each_time: row.get::<_, i64>(3)? != 0,
                        created_at: row.get(4)?,
                        triggered: row.get::<_, i64>(5)? != 0,
                        triggered_at: row.get(6)?,
                    })
                },
            )
            .optional()?;

        Ok(config)
    }

    /// 清理已触发的离线下载自动下载配置（可选：保留最近 N 天的记录）
    pub fn cleanup_triggered_cloud_dl_auto_download(
        &self,
        retention_days: Option<u64>,
    ) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = if let Some(days) = retention_days {
            let cutoff = (chrono::Utc::now() - chrono::Duration::days(days as i64)).timestamp();
            conn.execute(
                "DELETE FROM cloud_dl_auto_download WHERE triggered = 1 AND triggered_at < ?1",
                params![cutoff],
            )?
        } else {
            conn.execute("DELETE FROM cloud_dl_auto_download WHERE triggered = 1", [])?
        };

        if deleted > 0 {
            info!("已清理 {} 条已触发的离线下载自动下载配置", deleted);
        }
        Ok(deleted)
    }

    /// 清理所有离线下载自动下载配置
    pub fn clear_all_cloud_dl_auto_download(&self) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| anyhow!("获取数据库锁失败: {}", e))?;

        let deleted = conn.execute("DELETE FROM cloud_dl_auto_download", [])?;

        if deleted > 0 {
            info!("已清理 {} 条离线下载自动下载配置", deleted);
        }
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::downloader::folder::{FolderStatus, SkippedFile};
    use tempfile::TempDir;

    fn sample_folder() -> FolderPersisted {
        FolderPersisted {
            id: "f-1".into(),
            name: "23真题和解析".into(),
            remote_root: "/13/23真题和解析".into(),
            local_root: std::path::PathBuf::from("/local/23"),
            status: FolderStatus::Completed,
            total_files: 4,
            total_size: 3_307_595,
            created_count: 0,
            completed_count: 0,
            downloaded_size: 0,
            scan_completed: true,
            scan_progress: None,
            pending_files: Vec::new(),
            counted_fs_ids: std::collections::HashSet::new(),
            created_at: 100,
            started_at: Some(100),
            completed_at: Some(200),
            error: None,
            transfer_task_id: None,
            backup_config_id: None,
            owner_uid: Some(42),
            failure_reason: None,
            paused_by_user: None,
            conflict_strategy: None,
            skipped_count: 4,
            skipped_size: 3_307_595,
            skipped_entries: vec![
                SkippedFile {
                    relative_path: "a.pdf".into(),
                    size: 1,
                    skipped_at: 1,
                },
                SkippedFile {
                    relative_path: "子目录/b.doc".into(),
                    size: 2,
                    skipped_at: 2,
                },
            ],
        }
    }

    /// issue #141：已完成的文件夹重启后从历史库加载，跳过统计与明细必须一起还原。
    ///
    /// 丢失时的表现是「进度回到 0%、详情里的跳过行全部消失」。
    /// 本用例同时守住 INSERT 的参数个数——rusqlite 参数与占位符不匹配只在运行时报错，
    /// 编译期查不出来。
    #[test]
    fn test_folder_history_roundtrip_keeps_skipped_info() {
        let dir = TempDir::new().unwrap();
        let db = HistoryDbManager::new(&dir.path().join("h.db")).unwrap();

        db.add_folder_to_history(&sample_folder()).unwrap();

        let loaded = db.load_all_folder_history().unwrap();
        assert_eq!(loaded.len(), 1);
        let f = &loaded[0];
        assert_eq!(f.skipped_count, 4, "跳过文件数必须还原");
        assert_eq!(f.skipped_size, 3_307_595, "跳过字节数必须还原");
        assert_eq!(f.skipped_entries.len(), 2, "跳过明细必须还原");
        assert_eq!(f.skipped_entries[1].relative_path, "子目录/b.doc");
    }

    /// 文件夹对账用的已完成文件查询：按相对路径去重，只认本组、已完成的记录
    #[test]
    fn test_get_completed_files_by_group() {
        let dir = TempDir::new().unwrap();
        let db = HistoryDbManager::new(&dir.path().join("h.db")).unwrap();

        let sub = |id: &str, group: &str, fs_id: u64, rel: &str, size: u64, ok: bool| {
            let mut m = TaskMetadata::new_download(
                id.into(),
                fs_id,
                format!("/r/{}", rel),
                format!("/l/{}", rel).into(),
                size,
                size,
                1,
                None,
                None,
            );
            m.set_group_info(Some(group.into()), Some("/r".into()), Some(rel.into()));
            if ok {
                m.mark_completed();
            } else {
                m.mark_failed();
            }
            m
        };
        for m in [
            sub("t-1", "f-1", 11, "a.mp4", 100, true),
            // 同一个文件被重复建过任务：只算一条
            sub("t-2", "f-1", 11, "a.mp4", 100, true),
            sub("t-3", "f-1", 22, "子目录/b.mp4", 200, true),
            // 失败的不算
            sub("t-4", "f-1", 33, "c.mp4", 300, false),
            // 别的文件夹不算
            sub("t-5", "f-2", 44, "d.mp4", 400, true),
        ] {
            db.add_task_to_history(&m).unwrap();
        }

        let mut files = db.get_completed_files_by_group("f-1").unwrap();
        files.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
        assert_eq!(
            files,
            vec![
                CompletedGroupFile {
                    relative_path: "a.mp4".into(),
                    fs_id: Some(11),
                    file_size: 100,
                },
                CompletedGroupFile {
                    relative_path: "子目录/b.mp4".into(),
                    fs_id: Some(22),
                    file_size: 200,
                },
            ]
        );
        assert!(db.get_completed_files_by_group("none").unwrap().is_empty());
    }

    #[test]
    fn test_get_completed_local_paths_by_group() {
        let dir = TempDir::new().unwrap();
        let db = HistoryDbManager::new(&dir.path().join("h.db")).unwrap();

        let sub = |id: &str, group: &str, local: &str, ok: bool| {
            let mut m = TaskMetadata::new_download(
                id.into(),
                1,
                format!("/r/{}", id),
                local.into(),
                10,
                10,
                1,
                None,
                None,
            );
            m.set_group_info(Some(group.into()), Some("/r".into()), Some(id.into()));
            if ok {
                m.mark_completed();
            } else {
                m.mark_failed();
            }
            m
        };
        // 同 group_id 的上传任务：local_path 是用户的源文件，绝不能被当成下载产物返回
        let mut upload = TaskMetadata::new_upload(
            "u-1".into(),
            "/l/source.mp4".into(),
            "/r/source.mp4".into(),
            10,
            10,
            1,
            None,
            None,
        );
        upload.set_group_info(Some("f-1".into()), Some("/r".into()), Some("u-1".into()));
        upload.mark_completed();
        // 模拟 local_path 列也有值：要靠 task_type 过滤，而不是碰巧该列为空
        upload.local_path = Some("/l/source.mp4".into());
        for m in [
            sub("t-1", "f-1", "/l/a.mp4", true),
            sub("t-2", "f-1", "/l/a.mp4", true),
            sub("t-3", "f-1", "/l/sub/b.mp4", true),
            sub("t-4", "f-1", "/l/c.mp4", false),
            sub("t-5", "f-2", "/l/d.mp4", true),
            upload,
        ] {
            db.add_task_to_history(&m).unwrap();
        }

        let mut paths = db.get_completed_local_paths_by_group("f-1").unwrap();
        paths.sort();
        assert_eq!(
            paths,
            vec![PathBuf::from("/l/a.mp4"), PathBuf::from("/l/sub/b.mp4")]
        );
        assert!(db
            .get_completed_local_paths_by_group("none")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn clear_upload_history_preserves_backups_and_respects_owner() -> Result<()> {
        let dir = TempDir::new()?;
        let db = HistoryDbManager::new(&dir.path().join("h.db"))?;
        for (id, uid, backup) in [
            ("normal", 1, false),
            ("backup", 1, true),
            ("other", 2, false),
        ] {
            let mut task = TaskMetadata::new_upload(
                id.into(),
                "/l".into(),
                "/r".into(),
                10,
                10,
                1,
                None,
                None,
            );
            task.owner_uid = Some(uid);
            task.is_backup = backup;
            task.mark_completed();
            db.add_task_to_history(&task)?;
        }

        db.remove_tasks_by_type_status_owner("upload", "completed", Some(1))?;
        assert!(!db.task_exists_in_history("normal")?);
        assert!(db.task_exists_in_history("backup")?);
        assert!(db.task_exists_in_history("other")?);

        db.remove_tasks_by_type_and_status("upload", "completed")?;
        assert!(!db.task_exists_in_history("other")?);
        assert!(db.task_exists_in_history("backup")?);
        Ok(())
    }

    /// 菜单进度统计用的轻量查询：已完成、非备份，按类型区分，并标出是否属于文件夹
    #[test]
    fn test_list_recent_completed_task_ids() {
        let dir = TempDir::new().unwrap();
        let db = HistoryDbManager::new(&dir.path().join("h.db")).unwrap();

        let download = |id: &str| {
            let mut m = TaskMetadata::new_download(
                id.into(),
                1,
                "/r".into(),
                "/l".into(),
                10,
                10,
                1,
                None,
                None,
            );
            m.mark_completed();
            m
        };
        let mut grouped = download("d-grouped");
        grouped.group_id = Some("f-1".into());
        let mut backup = download("d-backup");
        backup.is_backup = true;
        let mut failed = download("d-failed");
        failed.mark_failed();
        let mut upload = TaskMetadata::new_upload(
            "u-1".into(),
            "/l".into(),
            "/r".into(),
            10,
            10,
            1,
            None,
            None,
        );
        upload.mark_completed();
        for m in [download("d-1"), grouped, backup, failed, upload] {
            db.add_task_to_history(&m).unwrap();
        }

        let mut ids = db.list_recent_completed_task_ids("download", 500).unwrap();
        ids.sort();
        assert_eq!(
            ids,
            vec![("d-1".to_string(), false), ("d-grouped".to_string(), true)]
        );
        assert_eq!(
            db.list_recent_completed_task_ids("upload", 500).unwrap(),
            vec![("u-1".to_string(), false)]
        );
        assert_eq!(
            db.list_recent_completed_task_ids("download", 1)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn test_list_folder_history_statuses() {
        let dir = TempDir::new().unwrap();
        let db = HistoryDbManager::new(&dir.path().join("h.db")).unwrap();
        db.add_folder_to_history(&sample_folder()).unwrap();

        assert_eq!(
            db.list_folder_history_statuses().unwrap(),
            vec![("f-1".to_string(), "completed".to_string())]
        );
    }

    /// 批量归档路径与单条走的是两段独立 SQL，参数个数同样要守住。
    #[test]
    fn test_folder_history_batch_keeps_skipped_info() {
        let dir = TempDir::new().unwrap();
        let db = HistoryDbManager::new(&dir.path().join("h.db")).unwrap();

        let mut second = sample_folder();
        second.id = "f-2".into();
        db.add_folders_to_history_batch(&[sample_folder(), second])
            .unwrap();

        let loaded = db.load_all_folder_history().unwrap();
        assert_eq!(loaded.len(), 2);
        for f in &loaded {
            assert_eq!(f.skipped_count, 4);
            assert_eq!(f.skipped_entries.len(), 2);
        }
    }
}
