// 二维码登录功能实现

use crate::auth::constants::*;
use crate::auth::{QRCode, QRCodeStatus, UserAuth};
use crate::common::ProxyConfig;
use anyhow::{Context, Result};
use reqwest::Client;
use serde_json::Value;
use std::time::Duration;
use tracing::{debug, info, warn};

/// 二维码登录客户端
///
/// `Clone` 很廉价（内部都是 Arc），且克隆体共享 cookie 与连接池
#[derive(Clone)]
pub struct QRCodeAuth {
    client: Client,
    baiduid: std::sync::Arc<std::sync::Mutex<Option<String>>>, // 存储从 fetch_qrcode_sign 获取的 BAIDUID
}

impl QRCodeAuth {
    /// 创建新的二维码登录客户端
    pub fn new() -> Result<Self> {
        Self::new_with_proxy(None)
    }

    /// 创建新的二维码登录客户端（支持代理配置）
    pub fn new_with_proxy(proxy_config: Option<&ProxyConfig>) -> Result<Self> {
        // 扫码状态长轮询在 poll_status 中单独用更长的请求级超时覆盖
        let mut builder = Client::builder()
            .cookie_store(true)
            .user_agent(USER_AGENT)
            .connect_timeout(Duration::from_secs(CONNECT_TIMEOUT_SEC))
            .timeout(Duration::from_secs(REQUEST_TIMEOUT_SEC));

        if let Some(proxy) = proxy_config {
            builder = proxy.apply_to_builder(builder)?;
        }

        let client = builder.build().context("Failed to create HTTP client")?;

        Ok(Self {
            client,
            baiduid: std::sync::Arc::new(std::sync::Mutex::new(None)),
        })
    }

    /// 生成登录二维码
    ///
    /// 调用百度API获取二维码sign，并下载百度生成的二维码图片
    pub async fn generate_qrcode(&self) -> Result<QRCode> {
        info!("开始生成登录二维码");

        // 步骤1: 获取二维码sign
        let (sign, _api_url) = self.fetch_qrcode_sign().await?;
        debug!("获取到二维码 sign: {}", sign);

        // 步骤2: 构建百度二维码图片API的URL
        // 参数与获取 sign 时保持一致（即百度 getqrcode 返回的 imgurl 所用参数）
        let qrcode_image_url = format!(
            "{}?sign={}&lp={}&qrloginfrom={}&tpl={}",
            API_QRCODE_IMAGE, sign, QR_LOGIN_PLATFORM, QR_LOGIN_FROM, APP_TEMPLATE
        );
        debug!("二维码图片URL: {}", qrcode_image_url);

        // 步骤3: 下载百度生成的二维码图片并转为base64
        // 百度返回的PNG图片中已经包含了正确的登录确认页面URL
        let image_base64 = self.download_qrcode_image(&qrcode_image_url).await?;

        info!("二维码下载成功");

        Ok(QRCode {
            sign,
            image_base64,
            qrcode_url: qrcode_image_url,
            created_at: chrono::Utc::now().timestamp(),
        })
    }

    /// 确认二维码登录，获取真正的BDUSS和用户信息
    ///
    /// 参数:
    /// - v_code: 轮询返回的 v 字段
    /// - _sign: 二维码的 sign（暂未使用，保留以备将来使用）
    ///
    /// 返回: UserAuth (包含完整的用户信息)
    async fn confirm_qrcode_login(&self, v_code: &str, _sign: &str) -> Result<UserAuth> {
        info!("调用确认登录接口，v = {}", v_code);

        // 构建确认登录接口URL
        let timestamp = chrono::Utc::now().timestamp_millis();
        let redirect_url = "https://pan.baidu.com/disk/main";

        let url = format!(
            "{}?v={}&bduss={}&u={}&tpl={}&qrcode=1&apiver={}&tt={}",
            API_QRCODE_LOGIN,
            timestamp,
            v_code,
            urlencoding::encode(redirect_url),
            APP_TEMPLATE,
            API_VERSION,
            timestamp
        );

        debug!("确认登录URL: {}", url);

        // 调用接口
        let resp = self
            .client
            .get(&url)
            .header("User-Agent", USER_AGENT)
            .send()
            .await
            .context("Failed to confirm qrcode login")?;

        // 提取 Set-Cookie 中的所有重要 Cookie
        let mut bduss = String::new();
        let mut stoken = String::new();
        let mut ptoken = String::new();
        let mut baiduid = String::new();
        let mut sboxtkn = String::new();
        let mut cookie_pairs = Vec::new(); // 存储 name=value 对

        // 辅助函数: 提取 Cookie 值
        let extract_cookie_value = |cookie_str: &str, name: &str| -> String {
            if let Some(start) = cookie_str.find(&format!("{}=", name)) {
                let value_part = &cookie_str[start + name.len() + 1..];
                if let Some(end) = value_part.find(';') {
                    value_part[..end].to_string()
                } else {
                    value_part.to_string()
                }
            } else {
                String::new()
            }
        };

        // 遍历所有的 Set-Cookie 响应头
        for cookie_header in resp.headers().get_all("set-cookie") {
            let cookie_str = cookie_header.to_str().unwrap_or("");
            info!("  Set-Cookie: {}", cookie_str);

            // 提取 Cookie 的 name=value 部分 (第一个分号之前)
            if let Some(semicolon_pos) = cookie_str.find(';') {
                let name_value = &cookie_str[..semicolon_pos];
                if !name_value.is_empty() {
                    cookie_pairs.push(name_value.to_string());
                }
            } else {
                cookie_pairs.push(cookie_str.to_string());
            }

            // 提取 BDUSS
            if cookie_str.contains("BDUSS=") && bduss.is_empty() {
                bduss = extract_cookie_value(cookie_str, "BDUSS");
                if !bduss.is_empty() {
                    info!("找到 BDUSS Cookie");
                }
            }

            // 提取 STOKEN
            if cookie_str.contains("STOKEN=") && stoken.is_empty() {
                stoken = extract_cookie_value(cookie_str, "STOKEN");
                if !stoken.is_empty() {
                    info!("找到 STOKEN Cookie");
                }
            }

            // 提取 PTOKEN
            if cookie_str.contains("PTOKEN=") && ptoken.is_empty() {
                ptoken = extract_cookie_value(cookie_str, "PTOKEN");
                if !ptoken.is_empty() {
                    info!("找到 PTOKEN Cookie");
                }
            }

            // 提取 BAIDUID
            if cookie_str.contains("BAIDUID=") && baiduid.is_empty() {
                baiduid = extract_cookie_value(cookie_str, "BAIDUID");
                if !baiduid.is_empty() {
                    info!("找到 BAIDUID Cookie");
                }
            }

            // 提取 SBOXTKN
            if cookie_str.contains("SBOXTKN=") && sboxtkn.is_empty() {
                sboxtkn = extract_cookie_value(cookie_str, "SBOXTKN");
                if !sboxtkn.is_empty() {
                    info!("找到 SBOXTKN Cookie");
                }
            }
        }

        if bduss.is_empty() {
            return Err(anyhow::anyhow!("未能从响应中提取BDUSS"));
        }

        // 从 fetch_qrcode_sign 中提取的 BAIDUID
        if baiduid.is_empty() {
            if let Some(ref saved_baiduid) = *self.baiduid.lock().unwrap() {
                baiduid = saved_baiduid.clone();
                info!("使用 fetch_qrcode_sign 中保存的 BAIDUID");
            }
        }

        info!("Cookie 提取结果:");
        info!("  BDUSS: {}...", &bduss[..20.min(bduss.len())]);
        info!(
            "  STOKEN: {}",
            if !stoken.is_empty() {
                "已获取"
            } else {
                "未获取"
            }
        );
        info!(
            "  PTOKEN: {}",
            if !ptoken.is_empty() {
                "已获取"
            } else {
                "未获取"
            }
        );
        info!(
            "  BAIDUID: {}",
            if !baiduid.is_empty() {
                "已获取"
            } else {
                "未获取"
            }
        );
        info!(
            "  SBOXTKN: {}",
            if !sboxtkn.is_empty() {
                "已获取"
            } else {
                "未获取"
            }
        );

        // 获取完整的用户信息
        match self.get_user_info(&bduss).await {
            Ok(mut user) => {
                info!("登录成功！用户: {}, UID: {}", user.username, user.uid);
                // 设置所有提取到的 Cookie
                user.stoken = if !stoken.is_empty() {
                    Some(stoken)
                } else {
                    None
                };
                user.ptoken = if !ptoken.is_empty() {
                    Some(ptoken)
                } else {
                    None
                };
                user.baiduid = if !baiduid.is_empty() {
                    Some(baiduid)
                } else {
                    None
                };
                user.passid =
                    cookie_pairs
                        .iter()
                        .find(|c| c.starts_with("PASSID="))
                        .map(|passid_cookie| {
                            passid_cookie
                                .strip_prefix("PASSID=")
                                .unwrap_or("")
                                .to_string()
                        });
                user.cookies = if !cookie_pairs.is_empty() {
                    Some(cookie_pairs.join("; ")) // 用 "; " 连接 name=value 对
                } else {
                    None
                };
                Ok(user)
            }
            Err(e) => {
                warn!("获取用户信息失败: {}，使用基本信息", e);
                // 如果获取用户信息失败，返回基本的UserAuth
                let mut user = UserAuth::new(0, "未知用户".to_string(), bduss);
                user.stoken = if !stoken.is_empty() {
                    Some(stoken)
                } else {
                    None
                };
                user.ptoken = if !ptoken.is_empty() {
                    Some(ptoken)
                } else {
                    None
                };
                user.baiduid = if !baiduid.is_empty() {
                    Some(baiduid)
                } else {
                    None
                };
                user.passid =
                    cookie_pairs
                        .iter()
                        .find(|c| c.starts_with("PASSID="))
                        .map(|passid_cookie| {
                            passid_cookie
                                .strip_prefix("PASSID=")
                                .unwrap_or("")
                                .to_string()
                        });
                user.cookies = if !cookie_pairs.is_empty() {
                    Some(cookie_pairs.join("; "))
                } else {
                    None
                };
                Ok(user)
            }
        }
    }

    /// 从百度API获取二维码sign和imgurl
    ///
    /// 返回: (sign, imgurl)
    async fn fetch_qrcode_sign(&self) -> Result<(String, String)> {
        // gid / tt / _ 按百度网页端格式填真实值（gid 为大写 UUID，tt/_ 为毫秒时间戳）
        let gid = uuid::Uuid::new_v4().to_string().to_uppercase();
        let timestamp = chrono::Utc::now().timestamp_millis();
        let url = format!(
            "{}?lp={}&qrloginfrom={}&gid={}&callback=tangram_guid_{}&apiver={}&tt={}&tpl={}&_={}",
            API_GET_QRCODE,
            QR_LOGIN_PLATFORM,
            QR_LOGIN_FROM,
            gid,
            timestamp,
            API_VERSION,
            timestamp,
            APP_TEMPLATE,
            timestamp
        );

        let resp = self
            .client
            .get(url)
            .header("User-Agent", USER_AGENT)
            .send()
            .await
            .context("Failed to fetch qrcode sign")?;

        // 打印响应头,查看是否有 BAIDUID
        info!("获取二维码 sign 的响应头:");
        for cookie_header in resp.headers().get_all("set-cookie") {
            if let Ok(cookie_str) = cookie_header.to_str() {
                info!("  Set-Cookie: {}", cookie_str);

                // 提取 BAIDUID
                if cookie_str.contains("BAIDUID=") {
                    if let Some(start) = cookie_str.find("BAIDUID=") {
                        let value_part = &cookie_str[start + 8..]; // "BAIDUID=" 长度为 8
                        if let Some(end) = value_part.find(';') {
                            let baiduid_value = value_part[..end].to_string();
                            info!(
                                "提取到 BAIDUID: {}...",
                                &baiduid_value[..20.min(baiduid_value.len())]
                            );
                            *self.baiduid.lock().unwrap() = Some(baiduid_value);
                        }
                    }
                }
            }
        }

        let text = resp.text().await?;

        // 响应格式: tangram_guid_xxx({...})
        // 提取JSON部分
        let json_start = text.find('(').context("Invalid response format")?;
        let json_end = text.rfind(')').context("Invalid response format")?;
        let json_str = &text[json_start + 1..json_end];

        let json: Value =
            serde_json::from_str(json_str).context("Failed to parse qrcode response")?;

        // 提取完整的imgurl
        let imgurl = json["imgurl"]
            .as_str()
            .context("Failed to extract imgurl from response")?
            .to_string();

        // 从imgurl中提取sign
        let sign = imgurl
            .split("sign=")
            .nth(1)
            .and_then(|s| s.split('&').next())
            .context("Failed to extract sign from imgurl")?
            .to_string();

        Ok((sign, imgurl))
    }

    /// 下载百度生成的二维码图片并转为Base64编码
    async fn download_qrcode_image(&self, url: &str) -> Result<String> {
        debug!("下载二维码图片: {}", url);

        // 下载二维码图片
        let resp = self
            .client
            .get(url)
            .header("User-Agent", USER_AGENT)
            .send()
            .await
            .context("Failed to download QR code image")?;

        // 获取图片数据
        let image_bytes = resp
            .bytes()
            .await
            .context("Failed to read QR code image bytes")?;

        // 转换为Base64
        let base64_image =
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &image_bytes);

        debug!("二维码图片下载完成，大小: {} bytes", image_bytes.len());

        Ok(format!("data:image/png;base64,{}", base64_image))
    }

    /// 生成二维码图片Base64编码（备用方法，不再使用）
    #[allow(dead_code)]
    fn generate_qrcode_image(&self, url: &str) -> Result<String> {
        use image::Luma;
        use qrcode::QrCode;

        // 生成二维码
        let code = QrCode::new(url.as_bytes()).context("Failed to generate QR code")?;

        // 渲染为图片
        let image = code.render::<Luma<u8>>().min_dimensions(200, 200).build();

        // 转换为PNG并编码为Base64
        let mut png_data = Vec::new();
        image
            .write_to(
                &mut std::io::Cursor::new(&mut png_data),
                image::ImageFormat::Png,
            )
            .context("Failed to encode QR code image")?;

        let base64_image =
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &png_data);

        Ok(format!("data:image/png;base64,{}", base64_image))
    }

    /// 轮询扫码状态
    ///
    /// 查询用户是否扫码及登录状态
    pub async fn poll_status(&self, sign: &str) -> Result<QRCodeStatus> {
        debug!("轮询二维码状态: {}", sign);

        let url = format!(
            "{}?channel_id={}&tpl={}&apiver={}&tt={}",
            API_QRCODE_POLL,
            sign,
            APP_TEMPLATE,
            API_VERSION,
            chrono::Utc::now().timestamp_millis()
        );

        let resp = match self
            .client
            .get(&url)
            .timeout(Duration::from_secs(QRCODE_POLL_TIMEOUT_SEC))
            .send()
            .await
        {
            Ok(resp) => resp,
            // 长轮询超时只说明这段时间没有事件，按"等待扫码"处理，由前端发起下一轮
            Err(e) if e.is_timeout() => {
                debug!("扫码状态长轮询超时，视为等待中: {}", e);
                return Ok(QRCodeStatus::Waiting);
            }
            Err(e) => return Err(e).context("Failed to poll qrcode status"),
        };

        // 打印响应头，查看是否有 Set-Cookie
        if let Some(cookies) = resp.headers().get("set-cookie") {
            info!("响应中的 Set-Cookie: {:?}", cookies);
        }

        let json: Value = match resp.json().await {
            Ok(json) => json,
            // 请求级超时同样覆盖读取响应体：响应头到了但响应体挂到超时，同样按"等待中"处理
            Err(e) if e.is_timeout() => {
                debug!("扫码状态长轮询读取响应超时，视为等待中: {}", e);
                return Ok(QRCodeStatus::Waiting);
            }
            Err(e) => return Err(e).context("Failed to parse status response"),
        };

        // 打印完整的响应内容，用于调试
        info!(
            "轮询接口返回: {}",
            serde_json::to_string_pretty(&json).unwrap_or_default()
        );

        // 解析 channel_v 中的状态
        // channel_v 是一个 JSON 字符串，需要再次解析
        let channel_v_str = json["channel_v"].as_str().unwrap_or("{}");

        info!("channel_v 原始字符串: {}", channel_v_str);

        let channel_v: Value =
            serde_json::from_str(channel_v_str).unwrap_or_else(|_| serde_json::json!({}));

        let status = channel_v["status"].as_i64().unwrap_or(0);
        let v_code = channel_v["v"].as_str().unwrap_or("");
        info!(
            "扫码状态: status = {}, v = {}, 完整 channel_v: {}",
            status,
            v_code,
            serde_json::to_string_pretty(&channel_v).unwrap_or_default()
        );

        // 判断登录状态的正确逻辑：
        // 1. status = 0 且没有 v 字段 → 等待扫码
        // 2. status = 1 → 已扫码，等待确认
        // 3. status = 0 且有 v 字段 → 登录成功（需要用 v 去获取 BDUSS）

        if !v_code.is_empty() {
            // 有 v 字段，说明用户已确认登录
            info!("用户确认登录成功，v = {}", v_code);

            // 调用确认登录接口，获取真正的 BDUSS 和用户信息
            match self.confirm_qrcode_login(v_code, sign).await {
                Ok(user) if user.uid != 0 => {
                    info!("登录成功！用户: {}, UID: {}", user.username, user.uid);
                    Ok(QRCodeStatus::Success {
                        token: user.bduss.clone(),
                        user,
                    })
                }
                Ok(user) => {
                    // uid=0 说明没换到真实账号信息，不能算登录成功
                    warn!("确认登录返回 uid=0，视为登录失败: 用户名={}", user.username);
                    Ok(QRCodeStatus::Failed {
                        reason: "登录确认未获取到有效账号，请重新扫码".to_string(),
                    })
                }
                Err(e) => {
                    warn!("确认登录失败: {}", e);
                    Ok(QRCodeStatus::Failed {
                        reason: format!("登录确认失败，请重新扫码: {}", e),
                    })
                }
            }
        } else {
            // 没有 v 字段，根据 status 判断状态
            match status {
                0 => {
                    // 等待扫码
                    debug!("等待用户扫码");
                    Ok(QRCodeStatus::Waiting)
                }
                1 => {
                    // 已扫码，待确认
                    info!("用户已扫码，等待确认");
                    Ok(QRCodeStatus::Scanned)
                }
                2 => {
                    // 没有 v 字段就拿不到 BDUSS，无法构成真正登录，不要伪造临时用户
                    warn!("收到 status=2 但无 v 字段，无法换取 BDUSS");
                    Ok(QRCodeStatus::Failed {
                        reason: "登录状态异常(status=2)，请重新扫码".to_string(),
                    })
                }
                -1 | -2 => {
                    // 二维码过期
                    warn!("二维码已过期");
                    Ok(QRCodeStatus::Expired)
                }
                _ => {
                    // 其他状态或错误
                    warn!("未知的扫码状态: status = {}", status);
                    // 检查是否有错误信息
                    if json["errno"].as_i64().unwrap_or(0) != 0 {
                        let msg = json["msg"].as_str().unwrap_or("未知错误").to_string();
                        warn!("登录失败: {}", msg);
                        Ok(QRCodeStatus::Failed { reason: msg })
                    } else {
                        // 继续等待
                        Ok(QRCodeStatus::Waiting)
                    }
                }
            }
        }
    }

    /// 验证BDUSS是否有效
    ///
    /// 通过调用网盘用户信息接口来验证BDUSS
    /// 如果返回成功，说明BDUSS有效
    /// 如果返回错误，说明BDUSS已失效
    pub async fn verify_bduss(&self, bduss: &str) -> Result<bool> {
        info!("验证BDUSS是否有效");

        // 尝试获取用户信息
        match self.get_user_info(bduss).await {
            Ok(user) => {
                info!("BDUSS有效，用户: {}, UID: {}", user.username, user.uid);
                Ok(true)
            }
            Err(e) => {
                // 区分网络/代理错误与真正的 BDUSS 失效
                // 网络错误应传播为 Err，避免调用方误删 session
                if Self::is_network_error(&e) {
                    warn!("BDUSS验证遇到网络错误（可能是代理故障）: {}", e);
                    Err(e)
                } else {
                    warn!("BDUSS已失效: {}", e);
                    Ok(false)
                }
            }
        }
    }

    /// 判断 anyhow 错误链中是否包含网络/连接层错误
    fn is_network_error(err: &anyhow::Error) -> bool {
        for cause in err.chain() {
            if let Some(re) = cause.downcast_ref::<reqwest::Error>() {
                if re.is_connect() || re.is_timeout() || re.is_request() {
                    return true;
                }
            }
        }
        false
    }

    /// 通过百度网盘API获取用户信息
    ///
    /// 返回: UserAuth (包含完整的用户信息)
    async fn get_user_info(&self, bduss: &str) -> Result<UserAuth> {
        info!("获取用户信息");

        // 使用百度网盘的用户信息接口
        let url = format!(
            "{}?method=query&clienttype={}&app_id={}&web=1",
            API_USER_INFO, CLIENT_TYPE, BAIDU_APP_ID
        );

        let resp = self
            .client
            .get(&url)
            .header("Cookie", format!("{}={}", COOKIE_BDUSS, bduss))
            .header("User-Agent", USER_AGENT)
            .send()
            .await
            .context("Failed to fetch user info")?;

        let json: Value = resp.json().await.context("Failed to parse user info")?;

        // 打印返回的JSON，用于调试
        info!(
            "网盘API返回: {}",
            serde_json::to_string_pretty(&json).unwrap_or_default()
        );

        // 用户信息在 user_info 字段下
        let user_info = &json["user_info"];

        // 从返回的JSON中提取用户信息
        let username = user_info["username"]
            .as_str()
            .or_else(|| user_info["baidu_name"].as_str())
            .or_else(|| user_info["netdisk_name"].as_str())
            .unwrap_or("未知用户")
            .to_string();

        let nickname = user_info["username"].as_str().map(|s| s.to_string());

        let uid = user_info["uk"]
            .as_u64()
            .or_else(|| user_info["user_id"].as_u64())
            .unwrap_or(0);

        // 提取头像URL
        let avatar_url = user_info["photo"]
            .as_str()
            .or_else(|| user_info["avatar_url"].as_str())
            .map(|s| s.to_string());

        // 提取VIP类型（0=普通，1=会员，2=超级会员）
        let vip_type = if user_info["is_svip"].as_i64().unwrap_or(0) == 1 {
            Some(2)
        } else if user_info["is_vip"].as_i64().unwrap_or(0) == 1 {
            Some(1)
        } else {
            Some(0)
        };

        // 提取空间信息（优先从当前API获取）
        // 注意：/api/quota 需要 PANPSC 等预热后的 Cookie，登录时无法获取
        // 空间信息会在预热后由 NetDiskClient 获取
        let total_space = json["total"].as_u64();
        let used_space = json["used"].as_u64();

        info!(
            "获取到用户信息 - 用户名: {}, 昵称: {:?}, UID: {}, VIP: {:?}",
            username, nickname, uid, vip_type
        );

        Ok(UserAuth::new_with_details(
            uid,
            username,
            bduss.to_string(),
            nickname,
            avatar_url,
            vip_type,
            total_space,
            used_space,
        ))
    }

    /// 获取用户UID
    pub async fn get_uid(&self, bduss: &str) -> Result<u64> {
        let user = self.get_user_info(bduss).await?;
        Ok(user.uid)
    }

    /// 获取用户名
    pub async fn get_username(&self, bduss: &str) -> Result<String> {
        let user = self.get_user_info(bduss).await?;
        Ok(user.username)
    }
}

impl Default for QRCodeAuth {
    fn default() -> Self {
        Self::new().expect("Failed to create QRCodeAuth")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_generate_qrcode() {
        let auth = QRCodeAuth::new().unwrap();
        let result = auth.generate_qrcode().await;

        // 注意：此测试需要网络连接
        if let Ok(qrcode) = result {
            assert!(!qrcode.sign.is_empty());
        }
    }
}
