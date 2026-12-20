import { flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { afterEach, describe, expect, it, vi } from 'vitest'
import FilePreviewDialog from '../FilePreviewDialog.vue'

vi.mock('@/utils/responsive', async () => {
  const { ref } = await import('vue')
  return { useIsMobile: () => ref(false) }
})

vi.mock('@/api/stream', () => ({
  createStreamTicket: vi.fn(),
  toAbsoluteStreamUrl: (url: string) => `http://host${url}`,
}))

import { createStreamTicket } from '@/api/stream'

function makeFile(overrides: Record<string, unknown> = {}) {
  return {
    fs_id: 9,
    path: '/v/a.mp4',
    server_filename: 'a.mp4',
    size: 100,
    isdir: 0,
    category: 1,
    server_ctime: 0,
    server_mtime: 0,
    local_ctime: 0,
    local_mtime: 0,
    is_encrypted: false,
    is_encrypted_folder: false,
    ...overrides,
  }
}

function mountDialog(file: ReturnType<typeof makeFile>, uid: number | null = 7) {
  return mount(FilePreviewDialog, {
    attachTo: document.body,
    props: { modelValue: true, file, uid },
    global: {
      plugins: [ElementPlus],
      stubs: { TextPreview: true, ExternalPlayerMenu: true },
    },
  })
}

describe('FilePreviewDialog', () => {
  afterEach(() => {
    vi.mocked(createStreamTicket).mockReset()
    document.body.innerHTML = ''
  })

  it('按 uid 签发浏览器票据，视频用 <video> 播放并提供外部播放器', async () => {
    vi.mocked(createStreamTicket).mockResolvedValue({
      ticket: 't', url: '/api/v1/stream/play/t/a.mp4', expires_in_secs: 1800, size: 100, mime: 'video/mp4',
    })
    const wrapper = mountDialog(makeFile())
    await flushPromises()

    expect(createStreamTicket).toHaveBeenCalledWith({
      uid: 7, fs_id: 9, path: '/v/a.mp4', purpose: 'in_browser',
    })
    const video = document.body.querySelector('video')
    expect(video?.getAttribute('src')).toBe('/api/v1/stream/play/t/a.mp4')
    expect(document.body.querySelector('external-player-menu-stub')).toBeTruthy()

    wrapper.unmount()
  })

  it('点关闭立刻停止播放并断开流，不等关闭动画结束', async () => {
    vi.mocked(createStreamTicket).mockResolvedValue({
      ticket: 't', url: '/api/v1/stream/play/t/a.mp4', expires_in_secs: 1800, size: 100, mime: 'video/mp4',
    })
    const wrapper = mountDialog(makeFile())
    await flushPromises()

    const video = document.body.querySelector('video')!
    const pause = vi.spyOn(video, 'pause')
    await wrapper.setProps({ modelValue: false })

    expect(pause).toHaveBeenCalled()
    expect(video.hasAttribute('src')).toBe(false)

    wrapper.unmount()
  })

  it('空文件不请求票据，直接显示空文件', async () => {
    const wrapper = mountDialog(makeFile({ size: 0, path: '/a.txt', server_filename: 'a.txt' }))
    await flushPromises()

    expect(createStreamTicket).not.toHaveBeenCalled()
    expect(document.body.textContent).toContain('空文件')

    wrapper.unmount()
  })

  it('浏览器播不了的格式不签发浏览器票据，只给外部播放器', async () => {
    const wrapper = mountDialog(makeFile({ path: '/v/a.rmvb', server_filename: 'a.rmvb' }))
    await flushPromises()

    expect(createStreamTicket).not.toHaveBeenCalled()
    expect(document.body.textContent).toContain('请使用下方的外部播放器')
    expect(document.body.querySelector('external-player-menu-stub')).toBeTruthy()

    wrapper.unmount()
  })

  it('票据签发失败时显示错误', async () => {
    vi.mocked(createStreamTicket).mockRejectedValue(new Error('文件不存在或与 fs_id 不符'))
    const wrapper = mountDialog(makeFile({ path: '/a.png', server_filename: 'a.png' }))
    await flushPromises()

    expect(document.body.textContent).toContain('文件不存在或与 fs_id 不符')
    expect(document.body.querySelector('img')).toBeNull()

    wrapper.unmount()
  })
})
