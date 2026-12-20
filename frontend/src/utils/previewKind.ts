/**
 * 在线预览类型判断与文本解码
 */

export type PreviewKind = 'video' | 'audio' | 'image' | 'pdf' | 'text' | 'unsupported'

export interface PreviewInfo {
  kind: PreviewKind
  /**
   * 浏览器大概率能直接播放 / 显示。为 false 的音视频（AVI、RMVB、WMA 等）只提供外部播放器；
   * 为 true 也可能因编码不支持而失败（如 HEVC 的 MKV），播放器 error 时再引导外部播放器
   */
  browserPlayable: boolean
}

const BROWSER_VIDEO = /\.(mp4|m4v|webm|mov|mkv|ogv)$/i
const OTHER_VIDEO = /\.(avi|ts|m2ts|mts|flv|f4v|wmv|asf|rm|rmvb|mpg|mpeg|vob|3gp)$/i
const BROWSER_AUDIO = /\.(mp3|m4a|aac|flac|wav|ogg|oga|opus)$/i
const OTHER_AUDIO = /\.(ape|wma|alac|aiff?|dts|ac3|amr|mka)$/i
const BROWSER_IMAGE = /\.(jpe?g|png|gif|webp|bmp|svg|avif|ico)$/i
const PDF = /\.pdf$/i
const TEXT =
  /\.(txt|md|markdown|log|nfo|csv|tsv|srt|ass|ssa|vtt|lrc|json|toml|ya?ml|xml|ini|conf|cfg|env|properties|js|mjs|cjs|ts|tsx|jsx|vue|py|rs|go|java|kt|c|cc|cpp|h|hpp|cs|php|rb|sh|bash|zsh|bat|cmd|ps1|sql|html?|css|scss|less|gradle)$/i

export function getPreviewInfo(filename: string): PreviewInfo {
  const name = filename || ''
  if (BROWSER_VIDEO.test(name)) return { kind: 'video', browserPlayable: true }
  if (OTHER_VIDEO.test(name)) return { kind: 'video', browserPlayable: false }
  if (BROWSER_AUDIO.test(name)) return { kind: 'audio', browserPlayable: true }
  if (OTHER_AUDIO.test(name)) return { kind: 'audio', browserPlayable: false }
  if (BROWSER_IMAGE.test(name)) return { kind: 'image', browserPlayable: true }
  if (PDF.test(name)) return { kind: 'pdf', browserPlayable: true }
  if (TEXT.test(name)) return { kind: 'text', browserPlayable: true }
  return { kind: 'unsupported', browserPlayable: false }
}

/** 音视频：可交给外部播放器 */
export function isMediaKind(kind: PreviewKind): boolean {
  return kind === 'video' || kind === 'audio'
}

/** 文本预览只取前 256KB */
export const TEXT_PREVIEW_BYTES = 256 * 1024

/**
 * 解码文本预览：先按 UTF-8 严格解码，失败再按 GBK（国内常见的 txt / srt 编码）。
 * `truncated` 为 true 时末尾可能截断在多字节字符中间，用流式解码丢弃不完整的尾巴，
 * 避免 UTF-8 严格解码因此误判失败。
 */
export function decodeTextPreview(bytes: Uint8Array, truncated: boolean): string {
  for (const encoding of ['utf-8', 'gbk']) {
    try {
      return new TextDecoder(encoding, { fatal: true }).decode(bytes, { stream: truncated })
    } catch {
      // 换下一种编码
    }
  }
  return new TextDecoder('utf-8').decode(bytes, { stream: truncated })
}
