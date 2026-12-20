/**
 * 在线播放 / 预览 API
 *
 * 对应后端 `backend/src/stream/handlers.rs`：
 *   - POST /api/v1/stream/ticket                 → 用 Bearer 换取网盘文件的播放票据
 *   - POST /api/v1/stream/local-ticket           → 用 Bearer 换取下载目录内本地文件的播放票据
 *   - GET  /api/v1/stream/play/:ticket/:filename → 票据自鉴权的媒体 URL（支持 Range）
 *
 * `<video src>` / 外部播放器无法携带 Authorization 头，所以先换票据，再把返回的 url 当媒体地址。
 */

import { apiClient } from './client'

/** 票据用途：浏览器内 30 分钟、外部播放器 6 小时（均为滑动续期） */
export type TicketPurpose = 'in_browser' | 'external_player'

export interface StreamTicket {
  ticket: string
  /** 相对路径媒体 URL，可直接用作 `<video src>` */
  url: string
  expires_in_secs: number
  /** 对外提供的大小：加密文件为明文大小 */
  size: number
  mime: string
  /** 显示名：加密文件为原始文件名；没有加密映射时是按内容识别后补上扩展名的加密文件名 */
  display_name: string
  encrypted: boolean
  /** 签发时是否允许边下边解（加密音视频且开启了 stream.progressive_decrypt）；旧后端不返回 */
  progressive?: boolean
}

export interface CreateStreamTicketParams {
  /** 文件所属账号：后端严格按它取客户端，不回退到当前账号 */
  uid: number
  fs_id: number
  path: string
  purpose?: TicketPurpose
}

export async function createStreamTicket(
  params: CreateStreamTicketParams,
  options: { timeout?: number } = {},
): Promise<StreamTicket> {
  return apiClient.post('/stream/ticket', params, options) as unknown as Promise<StreamTicket>
}

/**
 * 没有加密映射的加密文件：后端要下载并解密首块（最大 16MB）才能确认密钥、识别类型，
 * 普通账号限速下可能要几十秒，单独放宽超时
 */
export const IDENTIFY_TICKET_TIMEOUT_MS = 120_000

export interface CreateLocalStreamTicketParams {
  /** 下载目录内的文件路径（本地文件列表返回的 path） */
  path: string
  purpose?: TicketPurpose
}

export async function createLocalStreamTicket(params: CreateLocalStreamTicketParams): Promise<StreamTicket> {
  return apiClient.post('/stream/local-ticket', params) as unknown as Promise<StreamTicket>
}

/** 预览对象：网盘文件按所属账号签发票据，本地文件按下载目录内的路径签发 */
export type PreviewTarget =
  | {
      source: 'remote'
      /** 文件所属账号（打开预览时的快照） */
      uid: number | null
      fs_id: number
      path: string
      /** 显示名，也用于判断预览类型 */
      name: string
      /** 加密文件为明文大小（有加密映射时），否则为网盘上的大小 */
      size: number
      /** 加密文件：服务端解密后输出 */
      encrypted?: boolean
      /** 加密且没有加密映射：拿不到原始文件名，类型要等签发票据时由服务端识别 */
      typeUnknown?: boolean
    }
  | { source: 'local'; path: string; name: string; size: number }

/** 按预览对象的来源签发票据 */
export function createPreviewTicket(target: PreviewTarget, purpose: TicketPurpose): Promise<StreamTicket> {
  if (target.source === 'local') return createLocalStreamTicket({ path: target.path, purpose })
  if (target.uid == null) return Promise.reject(new Error('当前没有登录的账号'))
  return createStreamTicket(
    { uid: target.uid, fs_id: target.fs_id, path: target.path, purpose },
    target.typeUnknown ? { timeout: IDENTIFY_TICKET_TIMEOUT_MS } : {},
  )
}

/** 外部播放器需要完整地址；反向代理部署时 origin 应为外部可访问的地址 */
export function toAbsoluteStreamUrl(url: string): string {
  return new URL(url, window.location.origin).toString()
}
