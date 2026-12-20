import { flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { afterEach, describe, expect, it, vi } from 'vitest'
import FilePreviewDialog from '../FilePreviewDialog.vue'

vi.mock('@/utils/responsive', async () => {
  const { ref } = await import('vue')
  return { useIsMobile: () => ref(false) }
})

vi.mock('@/api/stream', () => ({
  createPreviewTicket: vi.fn(),
  toAbsoluteStreamUrl: (url: string) => `http://host${url}`,
}))

import { createPreviewTicket, type PreviewTarget } from '@/api/stream'

function makeFile(overrides: Partial<PreviewTarget> = {}): PreviewTarget {
  return {
    source: 'remote',
    uid: 7,
    fs_id: 9,
    path: '/v/a.mp4',
    name: 'a.mp4',
    size: 100,
    ...overrides,
  } as PreviewTarget
}

function mountDialog(target: PreviewTarget) {
  return mount(FilePreviewDialog, {
    attachTo: document.body,
    props: { modelValue: true, target },
    global: {
      plugins: [ElementPlus],
      stubs: { TextPreview: true, ExternalPlayerMenu: true },
    },
  })
}

describe('FilePreviewDialog', () => {
  afterEach(() => {
    vi.mocked(createPreviewTicket).mockReset()
    document.body.innerHTML = ''
  })

  it('按 uid 签发浏览器票据，视频用 <video> 播放并提供外部播放器', async () => {
    vi.mocked(createPreviewTicket).mockResolvedValue({
      ticket: 't', url: '/api/v1/stream/play/t/a.mp4', expires_in_secs: 1800, size: 100, mime: 'video/mp4',
    })
    const wrapper = mountDialog(makeFile())
    await flushPromises()

    expect(createPreviewTicket).toHaveBeenCalledWith(makeFile(), 'in_browser')
    const video = document.body.querySelector('video')
    expect(video?.getAttribute('src')).toBe('/api/v1/stream/play/t/a.mp4')
    expect(document.body.querySelector('external-player-menu-stub')).toBeTruthy()

    wrapper.unmount()
  })

  it('点关闭立刻停止播放并断开流，不等关闭动画结束', async () => {
    vi.mocked(createPreviewTicket).mockResolvedValue({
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
    const wrapper = mountDialog(makeFile({ size: 0, path: '/a.txt', name: 'a.txt' }))
    await flushPromises()

    expect(createPreviewTicket).not.toHaveBeenCalled()
    expect(document.body.textContent).toContain('空文件')

    wrapper.unmount()
  })

  it('浏览器播不了的格式不签发浏览器票据，只给外部播放器', async () => {
    const wrapper = mountDialog(makeFile({ path: '/v/a.rmvb', name: 'a.rmvb' }))
    await flushPromises()

    expect(createPreviewTicket).not.toHaveBeenCalled()
    expect(document.body.textContent).toContain('请使用下方的外部播放器')
    expect(document.body.querySelector('external-player-menu-stub')).toBeTruthy()

    wrapper.unmount()
  })

  it('票据签发失败时显示错误', async () => {
    vi.mocked(createPreviewTicket).mockRejectedValue(new Error('文件不存在或与 fs_id 不符'))
    const wrapper = mountDialog(makeFile({ path: '/a.png', name: 'a.png' }))
    await flushPromises()

    expect(document.body.textContent).toContain('文件不存在或与 fs_id 不符')
    expect(document.body.querySelector('img')).toBeNull()

    wrapper.unmount()
  })

  it('本地文件按路径签发票据，图片用 <img> 显示', async () => {
    vi.mocked(createPreviewTicket).mockResolvedValue({
      ticket: 't', url: '/api/v1/stream/play/t/b.png', expires_in_secs: 1800, size: 5, mime: 'image/png',
    })
    const target: PreviewTarget = { source: 'local', path: 'D:\\dl\\b.png', name: 'b.png', size: 5 }
    const wrapper = mountDialog(target)
    await flushPromises()

    expect(createPreviewTicket).toHaveBeenCalledWith(target, 'in_browser')
    expect(document.body.querySelector('img')?.getAttribute('src')).toBe('/api/v1/stream/play/t/b.png')

    wrapper.unmount()
  })
})
