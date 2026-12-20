import { describe, expect, it } from 'vitest'
import { externalPlayersFor } from '../externalPlayers'

const URL_ = 'http://127.0.0.1:18888/api/v1/stream/play/abc/%E7%94%B5%E5%BD%B1.mkv'

function keys(ua: string) {
  return externalPlayersFor(ua).map((p) => p.key)
}

describe('externalPlayersFor', () => {
  it('按平台列出播放器', () => {
    expect(keys('Mozilla/5.0 (Windows NT 10.0; Win64; x64)')).toEqual(['potplayer'])
    expect(keys('Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0)')).toEqual(['iina'])
    expect(keys('Mozilla/5.0 (Linux; Android 14; Pixel 8)')).toEqual(['android', 'vlc'])
    expect(keys('Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X)')).toEqual(['vlc'])
    expect(keys('Mozilla/5.0 (X11; Linux x86_64)')).toEqual([])
  })

  it('生成唤起链接', () => {
    const [potplayer] = externalPlayersFor('Windows')
    expect(potplayer.build(URL_, 'video')).toBe(`potplayer://${URL_}`)
    const [iina] = externalPlayersFor('Macintosh')
    expect(iina.build(URL_, 'video')).toBe(`iina://weblink?url=${encodeURIComponent(URL_)}`)
    const [android] = externalPlayersFor('Android')
    expect(android.build(URL_, 'video')).toBe(
      'intent://127.0.0.1:18888/api/v1/stream/play/abc/%E7%94%B5%E5%BD%B1.mkv#Intent;scheme=http;type=video/*;end',
    )
    expect(android.build('https://nas.example.com/p/t/a.flac', 'audio')).toBe(
      'intent://nas.example.com/p/t/a.flac#Intent;scheme=https;type=audio/*;end',
    )
  })
})
