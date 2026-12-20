// 认证API封装

import axios from 'axios'
import { addWebAuthInterceptor } from './client'

const apiClient = axios.create({
  baseURL: '/api/v1',
  timeout: 10000,
  headers: {
    'Content-Type': 'application/json'
  }
})

// 添加 Web 认证拦截器（附带令牌；419 时先刷新令牌再重试，刷新失败才跳 Web 登录页）
// 必须在下面的响应拦截器之前注册
addWebAuthInterceptor(apiClient)

// 响应拦截器
apiClient.interceptors.response.use(
    response => response.data,
    error => {
      console.error('API Error:', error)
      return Promise.reject(error)
    }
)

export interface ApiResponse<T> {
  code: number
  message: string
  data?: T
}

export interface QRCode {
  sign: string
  image_base64: string
  qrcode_url: string
  created_at: number
}

/** 当前用户信息（后端 `PublicUserInfo`，已脱敏，不含任何凭证） */
export interface UserAuth {
  uid: number
  username: string
  nickname?: string
  avatar_url?: string
  vip_type?: number
  vip_level?: number
  total_space?: number
  used_space?: number
  login_time: number
}

export interface QRCodeStatus {
  status: 'waiting' | 'scanned' | 'success' | 'expired' | 'failed'
  user?: UserAuth
  reason?: string
}

/**
 * 生成登录二维码
 */
export async function generateQRCode(): Promise<QRCode> {
  const response = (await apiClient.post('/auth/qrcode/generate')) as ApiResponse<QRCode>
  if (response.code !== 0 || !response.data) {
    throw new Error(response.message || '生成二维码失败')
  }
  return response.data
}

/**
 * 扫码状态查询超时：需大于后端单次请求的最长耗时——
 * 非添加模式下先校验已有账号 BDUSS（≤30 秒），再做 unicast 长轮询（≤40 秒）
 */
const QRCODE_STATUS_TIMEOUT_MS = 90000

/**
 * 查询扫码状态
 *
 * @param sign 二维码 sign
 * @param addMode 是否处于"添加账号"模式。为 true 时附带 `add=true`，
 *   后端会跳过"已有活跃账号即视为登录成功"的短路，避免尚未扫码就误报成功。
 * @param signal 用于停止轮询时中止在途的长轮询请求（后端的轮询任务不受影响，结果会被缓存）
 */
export async function getQRCodeStatus(
  sign: string,
  addMode = false,
  signal?: AbortSignal
): Promise<QRCodeStatus> {
  const params = new URLSearchParams({ sign })
  if (addMode) params.set('add', 'true')
  // 后端在百度 unicast 长轮询上挂起约 30 秒才返回，不能用默认 10 秒超时
  const response = (await apiClient.get(`/auth/qrcode/status?${params.toString()}`, {
    timeout: QRCODE_STATUS_TIMEOUT_MS,
    signal
  })) as ApiResponse<QRCodeStatus>
  if (response.code !== 0 || !response.data) {
    throw new Error(response.message || '查询状态失败')
  }
  return response.data
}

/**
 * 获取当前用户信息
 */
export async function getCurrentUser(): Promise<UserAuth> {
  const response = (await apiClient.get('/auth/user')) as ApiResponse<UserAuth>
  if (response.code === 0 && response.data) {
    return response.data
  }
  // 如果没有数据或者返回错误码，抛出异常
  throw new Error(response.message || '获取用户信息失败')
}

export interface CookieLoginResult {
  user: UserAuth
  message: string
}

/** Cookie 登录超时：后端会依次执行 BDUSS 校验、Web 预热（含重试）及管理器初始化 */
const COOKIE_LOGIN_TIMEOUT_MS = 60000

/** 登出超时：可能涉及清理活跃任务与历史记录 */
const LOGOUT_TIMEOUT_MS = 30000

/**
 * Cookie 登录
 */
export async function cookieLogin(cookies: string): Promise<CookieLoginResult> {
  const response = (await apiClient.post(
    '/auth/cookie/login',
    { cookies },
    { timeout: COOKIE_LOGIN_TIMEOUT_MS }
  )) as ApiResponse<UserAuth>
  if (response.code !== 0 || !response.data) {
    throw new Error(response.message || 'Cookie 登录失败')
  }
  return { user: response.data, message: response.message }
}

/**
 * 登出
 */
export async function logout(): Promise<void> {
  await apiClient.post('/auth/logout', undefined, { timeout: LOGOUT_TIMEOUT_MS })
}
