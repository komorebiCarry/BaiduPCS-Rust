import { describe, expect, it } from 'vitest'
import { decodeTextPreview, getPreviewInfo, isMediaKind } from '../previewKind'

describe('getPreviewInfo', () => {
  it.each([
    ['电影.MP4', 'video', true],
    ['a.mkv', 'video', true],
    ['a.rmvb', 'video', false],
    ['a.avi', 'video', false],
    ['歌.flac', 'audio', true],
    ['歌.ape', 'audio', false],
    ['图.JPG', 'image', true],
    ['图.svg', 'image', true],
    ['图.heic', 'unsupported', false],
    ['手册.pdf', 'pdf', true],
    ['readme.md', 'text', true],
    ['字幕.srt', 'text', true],
    ['config.yaml', 'text', true],
    ['setup.exe', 'unsupported', false],
    ['无扩展名', 'unsupported', false],
  ])('%s → %s', (name, kind, playable) => {
    expect(getPreviewInfo(name)).toEqual({ kind, browserPlayable: playable })
  })

  it('isMediaKind', () => {
    expect(isMediaKind('video')).toBe(true)
    expect(isMediaKind('audio')).toBe(true)
    expect(isMediaKind('text')).toBe(false)
  })
})

describe('decodeTextPreview', () => {
  const utf8 = new TextEncoder().encode('中文 abc')

  it('完整 UTF-8', () => {
    expect(decodeTextPreview(utf8, false)).toBe('中文 abc')
  })

  it('截断在多字节字符中间时丢弃不完整的尾巴，不误判为 GBK', () => {
    // “中文”各 3 字节，截掉最后 1 字节落在“文”中间
    const cut = new TextEncoder().encode('中文').slice(0, 5)
    expect(decodeTextPreview(cut, true)).toBe('中')
  })

  it('非 UTF-8 时按 GBK 解码', () => {
    // “中文”的 GBK 编码
    const gbk = new Uint8Array([0xd6, 0xd0, 0xce, 0xc4])
    expect(decodeTextPreview(gbk, false)).toBe('中文')
  })
})
