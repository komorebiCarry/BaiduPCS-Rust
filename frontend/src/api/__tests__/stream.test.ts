import { afterEach, describe, expect, it, vi } from 'vitest'

const post = vi.hoisted(() => vi.fn())
vi.mock('../client', () => ({ apiClient: { post, get: vi.fn() } }))

import { createPreviewTicket } from '../stream'

describe('createPreviewTicket', () => {
  afterEach(() => vi.clearAllMocks())

  it('网盘文件按 uid + fs_id + path 签发', async () => {
    post.mockResolvedValue({ url: '/u' })
    await createPreviewTicket(
      { source: 'remote', uid: 3, fs_id: 9, path: '/a.mp4', name: 'a.mp4', size: 1 },
      'external_player',
    )
    expect(post).toHaveBeenCalledWith('/stream/ticket', {
      uid: 3, fs_id: 9, path: '/a.mp4', purpose: 'external_player',
    })
  })

  it('本地文件按路径签发', async () => {
    post.mockResolvedValue({ url: '/u' })
    await createPreviewTicket({ source: 'local', path: '/dl/a.mp4', name: 'a.mp4', size: 1 }, 'in_browser')
    expect(post).toHaveBeenCalledWith('/stream/local-ticket', { path: '/dl/a.mp4', purpose: 'in_browser' })
  })

  it('没有登录账号时不发请求', async () => {
    await expect(
      createPreviewTicket({ source: 'remote', uid: null, fs_id: 9, path: '/a', name: 'a', size: 1 }, 'in_browser'),
    ).rejects.toThrow('当前没有登录的账号')
    expect(post).not.toHaveBeenCalled()
  })
})
