/**
 * 在线播放 / 预览 API
 *
 * 对应后端 `backend/src/stream/handlers.rs`：
 *   - POST /api/v1/stream/ticket                 → 用 Bearer 换取播放票据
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
  size: number
  mime: string
}

export interface CreateStreamTicketParams {
  /** 文件所属账号：后端严格按它取客户端，不回退到当前账号 */
  uid: number
  fs_id: number
  path: string
  purpose?: TicketPurpose
}

export async function createStreamTicket(params: CreateStreamTicketParams): Promise<StreamTicket> {
  return apiClient.post('/stream/ticket', params) as unknown as Promise<StreamTicket>
}

/** 外部播放器需要完整地址；反向代理部署时 origin 应为外部可访问的地址 */
export function toAbsoluteStreamUrl(url: string): string {
  return new URL(url, window.location.origin).toString()
}
