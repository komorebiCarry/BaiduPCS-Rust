/**
 * 外部播放器唤起：按平台列出可用的协议链接
 *
 * 协议唤起失败时浏览器不会回调，所以界面上始终保留「复制流地址」并提示手动粘贴。
 */

export type MediaKind = 'video' | 'audio'

export interface ExternalPlayer {
  key: string
  label: string
  /** 根据完整流地址生成唤起链接 */
  build: (absUrl: string, kind: MediaKind) => string
}

const POTPLAYER: ExternalPlayer = {
  key: 'potplayer',
  label: 'PotPlayer',
  build: (url) => `potplayer://${url}`,
}

const IINA: ExternalPlayer = {
  key: 'iina',
  label: 'IINA',
  build: (url) => `iina://weblink?url=${encodeURIComponent(url)}`,
}

const VLC: ExternalPlayer = {
  key: 'vlc',
  label: 'VLC',
  build: (url) => `vlc://${url}`,
}

const ANDROID_SYSTEM: ExternalPlayer = {
  key: 'android',
  label: '系统播放器',
  // Chrome 文档规定的格式：去掉协议头放进 intent://，协议写进 scheme=；
  // 部分 Android Chrome 不认 `intent:http://…` 这种写法
  build: (url, kind) => {
    const parsed = new URL(url)
    const scheme = parsed.protocol.replace(/:$/, '')
    return `intent://${parsed.host}${parsed.pathname}${parsed.search}#Intent;scheme=${scheme};type=${kind}/*;end`
  },
}

/**
 * 当前平台上默认注册了协议的播放器。桌面版 VLC 不注册 vlc://，
 * 走「复制流地址 → 打开网络串流」即可，不单独列按钮。
 */
export function externalPlayersFor(userAgent: string): ExternalPlayer[] {
  if (/Android/i.test(userAgent)) return [ANDROID_SYSTEM, VLC]
  if (/iPhone|iPad|iPod/i.test(userAgent)) return [VLC]
  if (/Macintosh|Mac OS X/i.test(userAgent)) return [IINA]
  if (/Windows/i.test(userAgent)) return [POTPLAYER]
  return []
}
