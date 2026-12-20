// 认证API处理器

use crate::auth::{
    CookieLoginApiRequest, CookieLoginAuth, PublicUserInfo, QRCode, QRCodeStatus,
    QRCodeStatusResponse, Uid, UserAuth,
};
use crate::common::ProxyType;
use crate::server::{broadcast_account_list_changed, set_active_uid, AppState};
use crate::transfer::TransferManager;
use crate::uploader::UploadManager;
use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use futures::future::{BoxFuture, FutureExt, Shared};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use tracing::{error, info, warn};

/// 统一API响应格式
#[derive(Debug, Serialize)]
pub struct ApiResponse<T> {
    /// 状态码 (0: 成功, 其他: 错误码)
    pub code: i32,
    /// 消息
    pub message: String,
    /// 数据
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<T>,
}

impl<T> ApiResponse<T> {
    pub fn success(data: T) -> Self {
        Self {
            code: 0,
            message: "Success".to_string(),
            data: Some(data),
        }
    }

    pub fn success_with_message(data: T, message: impl Into<String>) -> Self {
        Self {
            code: 0,
            message: message.into(),
            data: Some(data),
        }
    }

    pub fn error(code: i32, message: String) -> Self {
        Self {
            code,
            message,
            data: None,
        }
    }
}

/// 生成登录二维码
///
/// POST /api/v1/auth/qrcode/generate
pub async fn generate_qrcode(
    State(state): State<AppState>,
) -> Result<Json<ApiResponse<QRCode>>, StatusCode> {
    info!("API: 生成登录二维码");

    match state.qrcode_auth.read().await.generate_qrcode().await {
        Ok(qrcode) => {
            info!("二维码生成成功: sign={}", qrcode.sign);
            Ok(Json(ApiResponse::success(qrcode)))
        }
        Err(e) => {
            error!("二维码生成失败: {}", e);
            Ok(Json(ApiResponse::error(
                500,
                format!("Failed to generate QR code: {}", e),
            )))
        }
    }
}

/// 查询参数：sign
#[derive(Debug, Deserialize)]
pub struct QRCodeStatusQuery {
    pub sign: String,
    /// 是否处于"添加账号"模式（多账号）。
    ///
    /// 添加账号时用户通常已经有一个活跃账号，必须跳过下面"已有活跃账号即视为
    /// 登录成功"的防呆短路，否则会在用户尚未扫码时就用旧账号返回 Success，
    /// 导致前端误报"账号添加成功"。
    #[serde(default)]
    pub add: bool,
}

/// 查询扫码状态
///
/// GET /api/v1/auth/qrcode/status?sign=xxx
pub async fn qrcode_status(
    State(state): State<AppState>,
    Query(params): Query<QRCodeStatusQuery>,
) -> Result<Json<ApiResponse<QRCodeStatusResponse>>, StatusCode> {
    info!("API: 查询扫码状态: sign={}", params.sign);

    // 防呆：检查是否已有有效的活跃账号会话
    // 从 active_uid → AccountManager 取，不再读 legacy session.json
    //
    // 注意：添加账号模式（add=true）下用户本就已有活跃账号，必须跳过此短路，
    // 否则会在尚未扫码时直接用旧账号返回 Success，误报"账号添加成功"。
    if !params.add {
        if let Some(user) = state.active_user_auth().await {
            info!("检测到已有活跃账号: UID={}, 验证 BDUSS 有效性...", user.uid);

            // 同长轮询：先克隆再发网络请求，verify_bduss 期间不持有 qrcode_auth 读锁
            let qrcode_auth = state.qrcode_auth.read().await.clone();
            match qrcode_auth.verify_bduss(&user.bduss).await {
                Ok(true) => {
                    info!("✅ BDUSS 仍然有效，直接返回登录成功状态");

                    // 确保活跃账号客户端已初始化
                    let client_initialized = state.active_client().await.is_some();
                    if !client_initialized {
                        info!("🔄 客户端未初始化，开始初始化用户资源...");
                        if let Err(e) = state.load_initial_session().await {
                            error!("❌ 初始化用户资源失败: {}", e);
                        } else {
                            info!("✅ 用户资源初始化成功");
                        }
                    }

                    // 直接返回 Success 状态（脱敏，不回传凭证）
                    return Ok(Json(ApiResponse::success(QRCodeStatusResponse::Success {
                        user: PublicUserInfo::from(&user),
                    })));
                }
                Ok(false) => {
                    warn!("⚠️ 持久化的 BDUSS 已失效，继续扫码流程");
                    // BDUSS 失效不再触发 session.json 清除：legacy session 已被
                    // accounts.json 取代，由 set_active_uid / force_delete 等专用路径
                    // 处理凭据失效。
                }
                Err(e) => {
                    warn!("⚠️ BDUSS 验证出错: {}，继续扫码流程", e);
                }
            }
        }
    }

    // 单飞：同一个 sign 同一时间只有一个后台轮询任务。
    // 轮询和登录成功后的初始化都在 tokio::spawn 里跑：前端请求超时断开时 Axum 会丢弃
    // 本 handler，但不会打断后台任务——否则百度一次性下发的 v 码被消费后，
    // 确认登录 / 预热 / 管理器初始化会停在半路，后续轮询再也拿不到登录结果。
    let poll = {
        let mut polls = lock_qrcode_polls();
        polls.retain(|_, slot| match slot {
            QrPollSlot::Done { at, .. } => at.elapsed() < QRCODE_RESULT_TTL,
            QrPollSlot::InFlight(_) => true,
        });
        match polls.get(&params.sign) {
            Some(QrPollSlot::Done { result, .. }) => {
                return Ok(Json(ApiResponse::success(result.clone())));
            }
            Some(QrPollSlot::InFlight(poll)) => poll.clone(),
            None => {
                let sign = params.sign.clone();
                let handle = tokio::spawn(poll_and_finalize(state.clone(), sign));
                let poll = async move {
                    handle
                        .await
                        .unwrap_or_else(|e| Err(format!("扫码状态轮询任务异常: {}", e)))
                }
                .boxed()
                .shared();
                polls.insert(params.sign.clone(), QrPollSlot::InFlight(poll.clone()));
                poll
            }
        }
    };

    match poll.await {
        Ok(status) => Ok(Json(ApiResponse::success(status))),
        Err(message) => Ok(Json(ApiResponse::error(500, message))),
    }
}

/// 扫码状态后台轮询的共享句柄（多个并发请求可同时等待同一个结果）
type SharedQrPoll = Shared<BoxFuture<'static, Result<QRCodeStatusResponse, String>>>;

enum QrPollSlot {
    /// 正在向百度长轮询（或正在执行登录成功后的初始化）
    InFlight(SharedQrPoll),
    /// 已到终态（成功 / 失败 / 过期）的结果，供断开后重新发起的轮询直接取回
    Done {
        result: QRCodeStatusResponse,
        at: Instant,
    },
}

/// 终态结果缓存时长（二维码本身约 2 分钟过期，留足余量）
const QRCODE_RESULT_TTL: Duration = Duration::from_secs(300);

static QRCODE_POLLS: LazyLock<std::sync::Mutex<HashMap<String, QrPollSlot>>> =
    LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

/// 取 `QRCODE_POLLS` 锁；忽略中毒（表里只有缓存数据，不存在需要保护的不变式）
fn lock_qrcode_polls() -> std::sync::MutexGuard<'static, HashMap<String, QrPollSlot>> {
    QRCODE_POLLS.lock().unwrap_or_else(|e| e.into_inner())
}

/// 后台轮询任务结束时（含 panic 展开）清理仍处于 InFlight 的槽位，
/// 否则该 sign 会永久残留，后续请求一直等待一个已经不存在的任务
struct InFlightSlotGuard(String);

impl Drop for InFlightSlotGuard {
    fn drop(&mut self) {
        let mut polls = lock_qrcode_polls();
        if matches!(polls.get(&self.0), Some(QrPollSlot::InFlight(_))) {
            polls.remove(&self.0);
        }
    }
}

/// 扫码成功但后续初始化失败：账号未激活，按失败返回，让用户重新扫码
fn login_init_failed(step: &str, err: impl std::fmt::Display) -> QRCodeStatusResponse {
    QRCodeStatusResponse::Failed {
        reason: format!("扫码成功，但{}，请重新扫码: {}", step, err),
    }
}

/// 后台执行一次扫码状态轮询；登录成功时同时完成会话保存和用户资源初始化。
///
/// 结束时更新 `QRCODE_POLLS`：终态结果缓存起来；非终态（以及出错 / panic）由守卫移除槽位，
/// 让下一次请求重新轮询。
async fn poll_and_finalize(state: AppState, sign: String) -> Result<QRCodeStatusResponse, String> {
    let _slot_guard = InFlightSlotGuard(sign.clone());
    let result = poll_and_handle_success(&state, &sign).await;

    if let Ok(status) = &result {
        if status.is_terminal() {
            lock_qrcode_polls().insert(
                sign,
                QrPollSlot::Done {
                    result: status.clone(),
                    at: Instant::now(),
                },
            );
        }
    }
    result
}

async fn poll_and_handle_success(
    state: &AppState,
    sign: &str,
) -> Result<QRCodeStatusResponse, String> {
    // 克隆一份客户端再轮询（内部是 Arc，共享 cookie 与连接池）：长轮询要挂起 30~40 秒，
    // 期间不能持有 qrcode_auth 读锁，否则代理热更新的写锁会被阻塞，
    // 写优先的 RwLock 还会顺带堵住期间新的生成二维码等请求
    let qrcode_auth = state.qrcode_auth.read().await.clone();
    let polled = qrcode_auth.poll_status(sign).await;
    match polled {
        Ok(status) => {
            // 如果登录成功，保存会话并初始化用户资源
            if let QRCodeStatus::Success { ref user, .. } = status {
                info!(
                    "检测到登录成功，准备保存会话: UID={}, 用户名={}",
                    user.uid, user.username
                );
                // 先保存基本会话信息（短持锁，避免在后续网络预热与管理器初始化期间长期占用 session_manager）
                // 以下初始化任一步失败都返回 Failed 而不是 Success：账号尚未激活，
                // 返回 Success 会让前端跳转到文件页但实际未登录（且终态结果会被缓存）
                {
                    let mut session = state.session_manager.lock().await;
                    if let Err(e) = session.save_session(user).await {
                        error!("❌ 保存会话失败: {}", e);
                        return Ok(login_init_failed("保存会话失败", e));
                    }
                }

                info!(
                    "✅ 会话保存成功: UID={}, BDUSS长度={}",
                    user.uid,
                    user.bduss.len()
                );

                // 初始化用户资源（网盘客户端和下载管理器）
                *state.current_user.write().await = Some(user.clone());

                // 初始化网盘客户端
                let config_guard = state.config.read().await;
                let proxy_config = if config_guard.network.proxy.proxy_type != ProxyType::None {
                    Some(config_guard.network.proxy.clone())
                } else {
                    None
                };
                drop(config_guard);

                // 设置代理回退管理器的用户代理配置
                state
                    .fallback_mgr
                    .set_user_proxy_config(proxy_config.clone())
                    .await;

                let fallback_for_client = if proxy_config.is_some() {
                    Some(Arc::clone(&state.fallback_mgr))
                } else {
                    None
                };
                let client = match crate::netdisk::NetdiskClient::new_with_proxy(
                    user.clone(),
                    proxy_config.as_ref(),
                    fallback_for_client.clone(),
                ) {
                    Ok(c) => c,
                    Err(e) => {
                        error!("初始化网盘客户端失败: {}", e);
                        return Ok(login_init_failed("初始化网盘客户端失败", e));
                    }
                };

                // 执行预热并保存预热 Cookie
                info!("登录成功,开始预热会话...");
                let mut updated_user = user.clone();
                match client.warmup_and_get_cookies().await {
                    Ok((panpsc, csrf_token, bdstoken, stoken)) => {
                        info!("预热成功,保存预热 Cookie 到 session.json");
                        if panpsc.is_some() {
                            updated_user.panpsc = panpsc;
                        }
                        if csrf_token.is_some() {
                            updated_user.csrf_token = csrf_token;
                        }
                        updated_user.bdstoken = bdstoken;
                        // 预热时下发的 STOKEN 优先于登录时获取的
                        if stoken.is_some() {
                            updated_user.stoken = stoken;
                        }

                        // 更新内存和持久化
                        *state.current_user.write().await = Some(updated_user.clone());
                        {
                            let mut session = state.session_manager.lock().await;
                            if let Err(e) = session.save_session(&updated_user).await {
                                error!("保存预热 Cookie 失败: {}", e);
                            }
                        }
                    }
                    Err(e) => {
                        warn!("预热失败(继续使用未预热的客户端): {}", e);
                    }
                }

                let client_arc = Arc::new(client.clone());
                *state.netdisk_client.write().await = Some(client.clone());

                // 初始化下载管理器
                //
                // 用账号 `custom_config` 推算 effective 配置覆盖全局值。
                let config = state.config.read().await;
                let download_dir = config.download.download_dir.clone();
                let cc = &updated_user.custom_config;
                let vip =
                    crate::downloader::budget_scheduler::VipType::from_raw(updated_user.vip_type);
                let recommended_threads = match vip {
                    crate::downloader::budget_scheduler::VipType::Normal => {
                        config.multi_account_vip_recommended.normal.threads
                    }
                    crate::downloader::budget_scheduler::VipType::Vip => {
                        config.multi_account_vip_recommended.vip.threads
                    }
                    crate::downloader::budget_scheduler::VipType::Svip => {
                        config.multi_account_vip_recommended.svip.threads
                    }
                };
                let max_global_threads = if cc.auto_apply_recommended {
                    recommended_threads
                } else {
                    cc.download.max_global_threads
                };
                let max_concurrent_tasks = cc.download.max_concurrent_tasks;
                let max_retries = cc.download.max_retries;
                let up_threads = if cc.auto_apply_recommended {
                    recommended_threads
                } else {
                    cc.upload.max_global_threads
                };
                let mut upload_config = config.upload.clone();
                upload_config.max_global_threads = up_threads;
                upload_config.max_concurrent_tasks = cc.upload.max_concurrent_tasks;
                upload_config.max_retries = cc.upload.max_retries;
                let transfer_config = config.transfer.clone();
                drop(config);

                // 获取持久化管理器引用
                let pm_arc = Arc::clone(&state.persistence_manager);

                // 🔥 BudgetScheduler + decrypt_semaphore 由 `new_for_account` 构造时直接注入。
                match crate::downloader::DownloadManager::new_for_account(
                    updated_user.clone(),
                    download_dir,
                    max_global_threads,
                    max_concurrent_tasks,
                    max_retries,
                    proxy_config.as_ref(),
                    fallback_for_client,
                    Arc::clone(&state.budget_scheduler),
                    Arc::clone(&state.decrypt_semaphore),
                ) {
                    Ok(mut manager) => {
                        // 设置持久化管理器
                        manager.set_persistence_manager(Arc::clone(&pm_arc));

                        // owner_uid 已在 `new_for_account` 构造时由 `updated_user.uid` 直接注入

                        // 🔥 多账号：将活跃账号 UID 写入持久化管理器，
                        // 使后续所有 register_* 写入的元数据自动带上 owner_uid。
                        pm_arc.lock().await.set_owner_uid(updated_user.uid);
                        info!("PersistenceManager owner_uid 已设置: {}", updated_user.uid);

                        // 设置 WebSocket 管理器
                        manager.set_ws_manager(Arc::clone(&state.ws_manager)).await;

                        // 🔥 SAFETY 断言（chunk-level）+ budget acquire 在 spawn_chunk_download 默认启用。

                        let manager_arc = Arc::new(manager);

                        // 🔥 启动 auto_requeue 消费循环
                        // （否则 scheduler 失败/抢占/重排时 requeue_rx 无人消费，任务卡住）
                        Arc::clone(&manager_arc).start_auto_requeue_consumer().await;

                        // 设置文件夹下载管理器的依赖
                        state
                            .folder_download_manager
                            .set_download_manager(Arc::clone(&manager_arc))
                            .await;
                        state
                            .folder_download_manager
                            .set_netdisk_client(client_arc)
                            .await;

                        // 设置文件夹下载管理器的 WAL 目录
                        let wal_dir = pm_arc.lock().await.wal_dir().clone();
                        state.folder_download_manager.set_wal_dir(wal_dir).await;

                        // 设置文件夹下载管理器的持久化管理器（用于加载历史文件夹）
                        state
                            .folder_download_manager
                            .set_persistence_manager(Arc::clone(&pm_arc))
                            .await;

                        // 设置文件夹下载管理器的 WebSocket 管理器
                        state
                            .folder_download_manager
                            .set_ws_manager(Arc::clone(&state.ws_manager))
                            .await;

                        // 设置下载管理器对文件夹管理器的引用（用于回收借调槽位）
                        manager_arc
                            .set_folder_manager(Arc::clone(&state.folder_download_manager))
                            .await;

                        info!("✅ 下载管理器初始化成功");

                        // 初始化上传管理器（使用配置参数）
                        // 🔥 BudgetScheduler 由 `new_for_account` 构造时直接注入。
                        let config_dir = std::path::Path::new("config");
                        let upload_manager = UploadManager::new_for_account(
                            client.clone(),
                            &updated_user,
                            &upload_config,
                            Arc::clone(&state.budget_scheduler),
                            config_dir,
                        );
                        let upload_manager_arc = Arc::new(upload_manager);

                        // 设置上传管理器的持久化管理器
                        upload_manager_arc
                            .set_persistence_manager(Arc::clone(&pm_arc))
                            .await;

                        // 设置上传管理器的 WebSocket 管理器
                        upload_manager_arc
                            .set_ws_manager(Arc::clone(&state.ws_manager))
                            .await;

                        // 🔥 SAFETY 断言 + budget acquire 在 spawn_chunk_upload 默认启用。

                        // 🔥 设置备份记录管理器（用于文件夹名加密映射）
                        upload_manager_arc
                            .set_backup_record_manager(Arc::clone(&state.backup_record_manager))
                            .await;

                        info!("✅ 上传管理器初始化成功");

                        // 初始化转存管理器
                        let mut transfer_manager = TransferManager::new(
                            Arc::new(std::sync::RwLock::new(client)),
                            transfer_config,
                            Arc::clone(&state.config),
                        );
                        // 🔥 多账号：注入 owner_uid，使后续所有 TransferTask::new(...)
                        // 链调 .with_owner_uid(self.owner_uid) 能写入正确归属（之前默认 0）
                        transfer_manager.set_owner_uid(crate::auth::Uid::new(updated_user.uid));
                        let transfer_manager_arc = Arc::new(transfer_manager);

                        // 设置下载管理器（用于自动下载功能）
                        transfer_manager_arc
                            .set_download_manager(Arc::clone(&manager_arc))
                            .await;

                        // 设置文件夹下载管理器（用于自动下载文件夹）
                        transfer_manager_arc
                            .set_folder_download_manager(Arc::clone(&state.folder_download_manager))
                            .await;

                        // 设置转存管理器的持久化管理器
                        transfer_manager_arc
                            .set_persistence_manager(Arc::clone(&pm_arc))
                            .await;

                        // 设置转存管理器的 WebSocket 管理器
                        transfer_manager_arc
                            .set_ws_manager(Arc::clone(&state.ws_manager))
                            .await;

                        info!("✅ 转存管理器初始化成功");

                        // 🔥 多账号 per-uid Manager 池注入
                        // 登录后活跃账号的 3 个 Manager 同步插入 DashMap 池。
                        state.register_account_managers(
                            crate::auth::Uid::new(updated_user.uid),
                            Arc::clone(&manager_arc),
                            Arc::clone(&upload_manager_arc),
                            Arc::clone(&transfer_manager_arc),
                        );

                        // 🔥 把 per-uid manager 池注入到 FolderDownloadManager
                        // （否则 fresh login / 新账号场景 pool miss → fallback 到单例错误归并）。
                        // 同时初始化 ScanManager 并注入 upload manager 池
                        // （否则 fresh login 后 /uploads/folder 报"扫描管理器未初始化"）。
                        state
                            .folder_download_manager
                            .set_download_manager_pool(Arc::clone(&state.download_managers))
                            .await;
                        info!("✅ FolderDownloadManager per-uid 下载池已注入");

                        // 初始化扫描管理器（如尚未存在）+ 注入 upload manager 池
                        {
                            let scan_already_set = state.scan_manager.read().await.is_some();
                            if !scan_already_set {
                                let max_pending = state.config.read().await.scan.max_pending_tasks;
                                let wal_dir = pm_arc.lock().await.wal_dir().clone();
                                let scan_mgr = crate::uploader::ScanManager::new_with_owner(
                                    Arc::clone(&upload_manager_arc),
                                    Arc::clone(&state.ws_manager),
                                    Arc::clone(&state.memory_monitor),
                                    wal_dir,
                                    max_pending,
                                    Some(crate::auth::Uid::new(updated_user.uid)),
                                );
                                scan_mgr
                                    .set_upload_manager_pool(Arc::clone(&state.upload_managers))
                                    .await;
                                *state.scan_manager.write().await = Some(Arc::new(scan_mgr));
                                info!("✅ 扫描管理器已初始化（含 per-uid upload 池）");
                            } else if let Some(scan_mgr) =
                                state.scan_manager.read().await.as_ref().cloned()
                            {
                                // 已存在 → 重新注入最新池（幂等）
                                scan_mgr
                                    .set_upload_manager_pool(Arc::clone(&state.upload_managers))
                                    .await;
                                info!("✅ ScanManager per-uid upload 池已刷新");
                            }
                        }

                        // 启动 WebSocket 批量发送器
                        Arc::clone(&state.ws_manager).start_batch_sender();
                        info!("✅ WebSocket 批量发送器已启动");

                        // 🔥 启动内存监控器
                        Arc::clone(&state.memory_monitor).start();
                        info!("✅ 内存监控器已启动");

                        // 🔥 初始化自动备份管理器
                        state.init_autobackup_manager().await;
                        info!("✅ 自动备份管理器初始化完成");

                        // 🔥 autobackup 提供 encryption_config_store 后，
                        // 统一为所有 per-uid manager 注入运行时依赖
                        // （folder_manager / snapshot / encryption_config_store / sender 共享）
                        let registered_uids: Vec<crate::auth::Uid> =
                            state.download_managers.iter().map(|e| *e.key()).collect();
                        for uid in registered_uids {
                            if let Err(e) = state.wire_manager_runtime_deps_for_uid(uid).await {
                                warn!(
                                    "登录后 uid={} wire_manager_runtime_deps 失败（继续）: {}",
                                    uid.raw(),
                                    e
                                );
                            }
                        }

                        // 🔥 初始化分享同步管理器
                        state.init_share_sync_manager().await;
                        info!("✅ 分享同步管理器初始化完成");

                        // 🔥 初始化离线下载监听服务
                        state.init_cloud_dl_monitor().await;
                        info!("✅ 离线下载监听服务初始化完成");

                        // 🔥 登录成功后激活账号 + 广播事件
                        if let Err(e) = add_account_and_activate(&state, updated_user.clone()).await
                        {
                            error!("qrcode_status add_account_and_activate 失败: {}", e);
                            return Ok(login_init_failed("激活账号失败", e));
                        }
                    }
                    Err(e) => {
                        error!("❌ 初始化下载管理器失败: {}", e);
                        return Ok(login_init_failed("初始化下载管理器失败", e));
                    }
                }
            }

            Ok((&status).into())
        }
        Err(e) => {
            error!("查询扫码状态失败: {}", e);
            Err(format!("Failed to poll status: {}", e))
        }
    }
}

/// 获取当前用户信息
///
/// GET /api/v1/auth/user
///
/// 从 `active_uid → AccountManager.get_user` 取，符合运行时真源原则。
/// 多账号场景下返回的就是当前 active_uid 对应的账号。
/// 只返回脱敏信息（`PublicUserInfo`），凭证不出后端。
pub async fn get_current_user(
    State(state): State<AppState>,
) -> Result<impl IntoResponse, StatusCode> {
    info!("🔍 API: 获取当前用户信息");

    // 从 active_uid → AccountManager 取活跃账号
    let user = match state.active_user_auth().await {
        Some(u) => u,
        None => {
            warn!("❌ 未找到活跃账号，用户未登录");
            return Ok(Json(ApiResponse::error(401, "Not logged in".to_string())));
        }
    };

    info!(
        "✅ 找到活跃账号: UID={}, 用户名={}",
        user.uid, user.username
    );

    // 验证 BDUSS 是否仍然有效
    match state
        .qrcode_auth
        .read()
        .await
        .verify_bduss(&user.bduss)
        .await
    {
        Ok(true) => {
            // BDUSS 有效，检查活跃账号客户端是否已初始化
            info!("BDUSS 验证通过");

            let client_initialized = state.active_client().await.is_some();
            if !client_initialized {
                info!("🔄 检测到客户端未初始化，开始初始化用户资源...");
                if let Err(e) = state.load_initial_session().await {
                    error!("❌ 初始化用户资源失败: {}", e);
                    // 初始化失败不影响返回用户信息
                } else {
                    info!("✅ 用户资源初始化成功");
                }
            }

            Ok(Json(ApiResponse::success(PublicUserInfo::from(&user))))
        }
        Ok(false) => {
            // BDUSS 已失效。这里只标记 401，账号删除/切换由调用方按需触发。
            warn!("BDUSS 已失效 uid={}", user.uid);
            Ok(Json(ApiResponse::error(
                401,
                "Session expired, please login again".to_string(),
            )))
        }
        Err(e) => {
            // 验证失败（可能是网络问题），暂时允许通过
            warn!("BDUSS 验证失败: {}，暂时允许通过", e);
            Ok(Json(ApiResponse::success(PublicUserInfo::from(&user))))
        }
    }
}

/// 登出
///
/// POST /api/v1/auth/logout
///
/// 通过 `delete_account_helper(force = true)` 编排关闭活跃账号的所有
/// per-uid Manager + 移除 client_pool + 删除 AccountManager 条目 + 广播事件。
pub async fn logout(State(state): State<AppState>) -> Result<impl IntoResponse, StatusCode> {
    info!("API: 用户登出");

    // 1. 清除持久化 session（文件 + 内存缓存）— legacy 字段保留
    let clear_result = {
        let mut session = state.session_manager.lock().await;
        session.clear_session().await
    };

    // 2. 清除内存中的当前用户，确保下次登录时不携带旧状态
    *state.current_user.write().await = None;

    // 3. 清除网盘客户端（含旧 Cookie Jar），下次登录时重新创建
    *state.netdisk_client.write().await = None;

    // 🔥 多账号删除编排（force 契约）
    // - active_uid = Some(uid)：删除该 uid + force shutdown 所有 per-uid Manager
    // - active_uid = None：跳过（已无活跃账号）
    //
    // 注意：必须先读出 Option<Uid> 并释放 active_uid 读锁，不能写成
    // `if let Some(active) = *state.active_uid.read().await { ... }`：
    // Rust 2021 中 if let 条件里的临时 RwLockReadGuard 会延续到整个块结束，
    // 导致 delete_account_helper -> set_active_uid 尝试获取 active_uid 写锁时自死锁。
    let active = *state.active_uid.read().await;
    if let Some(active) = active {
        if let Err(e) = delete_account_helper(&state, Some(active), true).await {
            error!("delete_account_helper(active) 失败: {}", e);
        }
    } else {
        info!("登出：当前无活跃账号，跳过 force-delete 编排");
    }

    info!("已清除 current_user / netdisk_client / per-uid Managers");

    match clear_result {
        Ok(_) => {
            info!("登出成功");
            Ok(Json(ApiResponse::<()>::success(())))
        }
        Err(e) => {
            error!("登出失败: {}", e);
            Ok(Json(ApiResponse::<()>::error(
                500,
                format!("Failed to logout: {}", e),
            )))
        }
    }
}

/// Cookie 登录
///
/// POST /api/v1/auth/cookie/login
///
/// 接受从浏览器 DevTools 复制的完整 Cookie 字符串，解析出 BDUSS / PTOKEN / STOKEN
/// 等字段后验证有效性并初始化所有管理器（与二维码登录后流程完全一致）。
pub async fn cookie_login(
    State(state): State<AppState>,
    Json(req): Json<CookieLoginApiRequest>,
) -> Result<impl IntoResponse, StatusCode> {
    info!("API: Cookie 登录");

    if req.cookies.trim().is_empty() {
        return Ok(Json(ApiResponse::<PublicUserInfo>::error(
            400,
            "cookies 字段不能为空".to_string(),
        )));
    }

    // 读取当前代理配置
    let proxy_config = {
        let config_guard = state.config.read().await;
        if config_guard.network.proxy.proxy_type != ProxyType::None {
            Some(config_guard.network.proxy.clone())
        } else {
            None
        }
    };

    // 创建 Cookie 登录客户端（复用代理配置）
    let cookie_auth = match CookieLoginAuth::new_with_proxy(proxy_config.as_ref()) {
        Ok(a) => a,
        Err(e) => {
            error!("创建 Cookie 登录客户端失败: {}", e);
            return Ok(Json(ApiResponse::<PublicUserInfo>::error(
                500,
                format!("创建客户端失败: {}", e),
            )));
        }
    };

    // 解析 Cookie 并验证 BDUSS
    let user = match cookie_auth.login_with_cookies(&req.cookies).await {
        Ok(u) => u,
        Err(e) => {
            error!("Cookie 登录失败: {}", e);
            return Ok(Json(ApiResponse::<PublicUserInfo>::error(
                400,
                format!("{}", e),
            )));
        }
    };

    info!(
        "Cookie 验证成功: UID={}, 用户名={}，开始初始化会话...",
        user.uid, user.username
    );

    // 保存会话（先释放锁再调用 load_initial_session，避免死锁）
    {
        let mut session = state.session_manager.lock().await;
        if let Err(e) = session.save_session(&user).await {
            error!("保存会话失败: {}", e);
            return Ok(Json(ApiResponse::<PublicUserInfo>::error(
                500,
                format!("保存会话失败: {}", e),
            )));
        }
        *state.current_user.write().await = Some(user.clone());
        info!("✅ 会话保存成功");
    } // session 锁在此释放

    // 记录 PTOKEN 是否存在（用于后续判断预热是否可能成功）
    let has_ptoken = user.ptoken.is_some();

    if !has_ptoken {
        warn!("Cookie 中缺少 PTOKEN，无法走完整预热，只能尝试用现有 Cookie 直接获取 bdstoken");
    }

    // 🔥 登录成功后注册到 AccountManager + 切换活跃账号 + 广播事件
    if let Err(e) = add_account_and_activate(&state, user.clone()).await {
        error!("add_account_and_activate 失败: {}", e);
    }

    // 复用 load_initial_session 完成完整初始化：
    //   - 创建 NetdiskClient（含代理）
    //   - 执行预热（获取 PANPSC / csrfToken / bdstoken）
    //   - 初始化下载/上传/转存管理器
    //   - 恢复持久化任务
    //   - 启动 WebSocket / 内存监控 / 自动备份 / 离线下载监听
    if let Err(e) = state.load_initial_session().await {
        error!("初始化用户资源失败: {}", e);
        // 不阻断登录——会话已保存，用户可重试或刷新页面
    } else {
        info!("✅ Cookie 登录后初始化完成");
    }

    // 返回最新内存中的用户信息（包含预热后更新的字段）
    let final_user = state.current_user.read().await.clone().unwrap_or(user);

    // 根据预热结果决定响应 message
    // 创建文件夹 / 上传 / 转存真正依赖的是 bdstoken；csrfToken 只是随 Cookie 下发，
    // 无 PTOKEN 时的快捷路径也拿不到它，不能作为预热成功的判断依据。
    let warmup_ok = final_user.bdstoken.is_some();
    let message = if warmup_ok {
        "登录成功，预热完成".to_string()
    } else if !has_ptoken {
        "登录成功（未预热）。文件浏览和下载可正常使用；创建文件夹、上传、转存到新目录等操作需要预热（bdstoken），可能失败。建议按页面说明从 passport.baidu.com 复制包含 PTOKEN 的 Cookie 以获得完整功能".to_string()
    } else {
        "登录成功（预热失败，可能为网络问题）。文件浏览和下载正常；创建文件夹、上传等操作可能受影响，可尝试重新登录".to_string()
    };

    if warmup_ok {
        info!("✅ Cookie 登录完成，预热成功: UID={}", final_user.uid);
    } else {
        warn!(
            "⚠️ Cookie 登录完成，但预热未成功（无 bdstoken）: ptoken={}, panpsc={}",
            has_ptoken,
            final_user.panpsc.is_some()
        );
    }

    Ok(Json(ApiResponse::success_with_message(
        PublicUserInfo::from(&final_user),
        message,
    )))
}

// ============================================================================
// 多账号登录 / 登出 helpers
// ============================================================================

/// 登录成功后注册账号并激活。
///
/// 调用顺序：
///   1. `account_manager.add_user(user)` — 持久化到 `accounts.json`
///   2. `budget_scheduler.add_account(uid, vip, dl_req, up_req)` — 注册到全局预算调度器
///      （未注册时分片调度会走 `acquire_chunk_permit → None`
///      回滚 + return，导致下载/上传整个停摆。这里必须按 `seed_budget_scheduler` 同款逻辑
///      把账号加入 `BudgetScheduler` 双轨；先于 `set_active_uid` 调用，确保切到 active
///      之后第一笔分片就能 acquire 到 permit。）
///   3. `set_active_uid(Some(uid))` — 写运行时真源 + 持久化镜像 + 发 `Switched`
///   4. `broadcast_account_list_changed` — 发 `ListChanged`
///   5. `broadcast_budget_recomputed` — 推 `BudgetEvent::BudgetRecomputed`
///      （`add_account` 内部已 `recompute_budget`，这里只补 WS 推送）
///
/// **幂等性**：`add_user` + `BudgetScheduler::add_account`（内部 `upsert_account`）
/// 都支持「更新已有账号」；多次调用同一 UID 安全。
///
/// 注：本 helper **不**重复执行客户端构造 / per-uid Manager 注入；这些步骤由
/// `state.load_initial_session()` 在主登录流程中按需触发。
pub async fn add_account_and_activate(state: &AppState, user: UserAuth) -> anyhow::Result<()> {
    let uid = Uid::new(user.uid);

    // 提前提取 budget 注册参数（与 `state.rs::seed_budget_scheduler` 同款逻辑）
    let vip = crate::downloader::budget_scheduler::VipType::from_raw(user.vip_type);
    let auto = user.custom_config.auto_apply_recommended;
    let dl_threads = user.custom_config.download.max_global_threads;
    let up_threads = user.custom_config.upload.max_global_threads;
    let dl_req = if auto {
        crate::downloader::budget_scheduler::RequestedSource::Auto
    } else {
        crate::downloader::budget_scheduler::RequestedSource::User(dl_threads)
    };
    let up_req = if auto {
        crate::downloader::budget_scheduler::RequestedSource::Auto
    } else {
        crate::downloader::budget_scheduler::RequestedSource::User(up_threads)
    };

    // Step 1: 写入 AccountManager（持久化到 accounts.json）
    {
        let mut mgr = state.account_manager.lock().await;
        mgr.add_user(user).await?;
    }

    // Step 2: 注册到 BudgetScheduler
    state
        .budget_scheduler
        .add_account(uid, vip, dl_req, up_req)
        .await;
    info!(
        "add_account_and_activate: uid={} 已注册到 BudgetScheduler (vip={:?}, auto={}, dl_req={:?}, up_req={:?})",
        uid.raw(), vip, auto, dl_req, up_req
    );

    // Step 3: 切换活跃账号（唯一入口 → 持久化镜像 + 广播 Switched）
    set_active_uid(state, Some(uid)).await?;

    // Step 4: 广播账号列表变更
    broadcast_account_list_changed(state).await;

    // Step 5: 推送 BudgetRecomputed（让前端 BudgetPanel 立即看到新账号配额）
    state.broadcast_budget_recomputed().await;

    // Step 6: 后台补齐会员成长等级（登录接口不返回）
    {
        let state = state.clone();
        tokio::spawn(async move { state.refresh_vip_levels().await });
    }

    info!("add_account_and_activate: uid={} 已激活", uid.raw());
    Ok(())
}

/// 登出 / 删除账号（force 契约）。
///
/// `force = true`：调用 `force_delete_account` 编排，关闭所有 per-uid Manager。
/// `force = false`：当前实现也走 force 路径（保留兼容旧版二态语义）。
///
/// **NOTE**：当 `uid_to_delete = None` 表示「使用当前 active_uid」；
/// 若同时 `active_uid = None`，返回错误（无账号可删）。
pub async fn delete_account_helper(
    state: &AppState,
    uid_to_delete: Option<Uid>,
    _force: bool,
) -> anyhow::Result<Option<Uid>> {
    let target = match uid_to_delete {
        Some(uid) => uid,
        None => state
            .active_uid
            .read()
            .await
            .ok_or_else(|| anyhow::anyhow!("无活跃账号，无法登出"))?,
    };

    // 调用 AppState 编排
    state.force_delete_account(target).await?;

    // 读取新 active_uid（force_delete_account 内部已通过 set_active_uid 写入并广播 Switched）
    let new_active = state.account_manager.lock().await.active_uid();

    // 🔥 `force_delete_account` 已通过唯一入口 `set_active_uid`
    // 广播 `Switched` + 重绑 CloudDl WS 订阅；这里只补 `ListChanged`，避免重复广播 `Switched`。
    broadcast_account_list_changed(state).await;

    Ok(new_active)
}
