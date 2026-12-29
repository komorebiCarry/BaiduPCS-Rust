import { flushPromises, mount } from '@vue/test-utils'
import { defineComponent, h, ref } from 'vue'
import ElementPlus, { ElMessage } from 'element-plus'
import { createMemoryHistory, createRouter, RouterView, type Router } from 'vue-router'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import FilesView from '../FilesView.vue'
import LocalFilesView from '../LocalFilesView.vue'

// 用真实 vue-router 验证「目录 ↔ 地址栏」同步：直达、前进 / 后退、回退与竞态

vi.mock('@/utils/responsive', () => ({ useIsMobile: () => ref(false) }))

const auth = vi.hoisted(() => ({ hasMultipleAccounts: false, activeUid: 1, accounts: [] }))
vi.mock('@/stores/auth', () => ({ useAuthStore: () => auth }))

const memory = vi.hoisted(() => new Map<number, string>())
vi.mock('@/stores/uiPrefs', () => ({
  useUiPrefsStore: () => ({
    rememberNetdiskPath: true,
    getLastNetdiskDir: (uid: number) => memory.get(uid) ?? null,
    setLastNetdiskDir: (uid: number, dir: string) => memory.set(uid, dir),
  }),
}))

const api = vi.hoisted(() => ({ getFileList: vi.fn(), searchFiles: vi.fn(), listLocalFiles: vi.fn() }))
vi.mock('@/api/file', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/file')>()),
  getFileList: api.getFileList,
  searchFiles: api.searchFiles,
}))
vi.mock('@/api/localFiles', () => ({
  listLocalFiles: api.listLocalFiles,
  deleteLocalFiles: vi.fn(),
  isLocalDirNotFoundError: (e: unknown) => (e as Error).message === '404',
}))
vi.mock('@/api/config', () => ({
  getConfig: vi.fn().mockResolvedValue({ download: {}, upload: {}, conflict_strategy: {} }),
  updateRecentDirDebounced: vi.fn(),
  setDefaultDownloadDir: vi.fn(),
}))
vi.mock('@/api/autobackup', () => ({ getEncryptionStatus: vi.fn().mockResolvedValue({ has_key: false }) }))

let router: Router
let wrapper: ReturnType<typeof mount>

async function open(url: string) {
  router = createRouter({
    history: createMemoryHistory(),
    routes: [
      { path: '/files', component: FilesView },
      { path: '/local', component: LocalFilesView },
      { path: '/other', component: defineComponent({ render: () => h('div') }) },
    ],
  })
  await router.push(url)
  wrapper = mount(RouterView, {
    global: {
      plugins: [ElementPlus, router],
      stubs: {
        'el-table': true,
        'el-table-column': true,
        FilePickerModal: true,
        TransferDialog: true,
        ShareDialog: true,
        ShareDirectDownloadDialog: true,
        NetdiskFolderPickerModal: true,
        CrossAccountTransferDialog: true,
        FilePreviewDialog: true,
      },
    },
  })
  await flushPromises()
}

const view = () => wrapper.findComponent(router.currentRoute.value.path === '/local' ? LocalFilesView : FilesView)
  .vm as any
const urlDir = () => router.currentRoute.value.query.path
async function enter(dir: string) {
  view().navigateToDir(dir)
  await flushPromises()
}
async function go(delta: number) {
  router.go(delta)
  await flushPromises()
}
function deferred<T>() {
  let resolve!: (v: T) => void
  const promise = new Promise<T>((r) => (resolve = r))
  return { promise, resolve }
}

beforeEach(() => {
  memory.clear()
  auth.activeUid = 1
  vi.spyOn(ElMessage, 'info')
  vi.spyOn(console, 'error').mockImplementation(() => {})
})
afterEach(() => {
  wrapper.unmount()
  vi.restoreAllMocks()
})

describe('网盘管理：目录与地址栏同步', () => {
  let missing: Set<string>
  const page = (dir: string) => ({ list: [{ fs_id: 1, path: `${dir}/f`, server_filename: 'f', size: 5, isdir: 0 }], has_more: false, page: 1, dir, total: 1 })
  const requested = () => api.getFileList.mock.calls.map((c) => c[0])

  beforeEach(() => {
    missing = new Set()
    api.getFileList.mockReset().mockImplementation(async (dir: string) => {
      if (missing.has(dir)) throw new Error('API error -9: ')
      return page(dir)
    })
    api.searchFiles.mockReset().mockResolvedValue({ list: [], has_more: false })
  })

  it('进入目录写入地址栏，前进 / 后退切换目录且不重复请求', async () => {
    await open('/files')
    await enter('/a')
    await enter('/a/b & c#1')
    expect(urlDir()).toBe('/a/b & c#1')
    expect(requested()).toEqual(['/', '/a', '/a/b & c#1'])

    await go(-1)
    expect(view().currentDir).toBe('/a')
    await go(-1)
    expect(view().currentDir).toBe('/')
    expect(urlDir()).toBeUndefined()
    await go(2)
    expect(view().currentDir).toBe('/a/b & c#1')
    expect(requested()).toHaveLength(6)
  })

  it('链接直达优先于目录记忆，非规范路径被替换；无 path 时用记忆并写回地址栏', async () => {
    memory.set(1, '/remembered')
    await open('/files?path=a/b/')
    expect(requested()).toEqual(['/a/b'])
    expect(urlDir()).toBe('/a/b')
    wrapper.unmount()

    memory.set(1, '/remembered')
    await open('/files')
    expect(view().currentDir).toBe('/remembered')
    expect(urlDir()).toBe('/remembered')
  })

  it('链接目录不存在时回退到最近的上级目录并替换地址栏', async () => {
    missing = new Set(['/a/x/y', '/a/x'])
    await open('/files?path=/a/x/y')
    expect(view().currentDir).toBe('/a')
    expect(urlDir()).toBe('/a')
    expect(ElMessage.info).toHaveBeenCalledWith(expect.stringContaining('链接指向的目录「/a/x/y」已不存在'))
  })

  it('进入目录失败时地址栏与列表保持不变', async () => {
    await open('/files?path=/a')
    missing.add('/a/gone')
    await enter('/a/gone')
    expect(view().currentDir).toBe('/a')
    expect(urlDir()).toBe('/a')
    // 失败不影响「共 / 已加载」判断
    expect(wrapper.find('.file-status-bar').text()).toBe('共 1 项：文件夹 0 个，文件 1 个，共 5.00 B')
  })

  it('后退加载中又前进：以最终地址为准，旧响应被丢弃', async () => {
    await open('/files?path=/a')
    await enter('/b')
    const slow = deferred<ReturnType<typeof page>>()
    api.getFileList.mockImplementationOnce(() => slow.promise)
    await go(-1)
    await go(1)
    slow.resolve(page('/a'))
    await flushPromises()
    expect(view().currentDir).toBe('/b')
    expect(urlDir()).toBe('/b')
  })

  it('离开页面后在途请求返回，不改动新页面的地址', async () => {
    await open('/files?path=/a')
    const slow = deferred<ReturnType<typeof page>>()
    api.getFileList.mockImplementationOnce(() => slow.promise)
    view().navigateToDir('/b')
    await router.push('/other')
    slow.resolve(page('/b'))
    await flushPromises()
    expect(router.currentRoute.value.fullPath).toBe('/other')
  })

  it('切换账号：打开新账号记忆的目录并替换地址栏', async () => {
    await open('/files?path=/old')
    memory.set(2, '/new')
    auth.activeUid = 2
    window.dispatchEvent(new CustomEvent('multi-account:active-changed'))
    await flushPromises()
    expect(view().currentDir).toBe('/new')
    expect(urlDir()).toBe('/new')
  })

  it('定位跳转保留 path、去掉 highlight，已在同一目录时也会高亮', async () => {
    await open('/files?path=/up')
    await router.push({ path: '/files', query: { path: '/up', highlight: '/up/f' } })
    await flushPromises()
    expect(view().locatedPath).toBe('/up/f')
    expect(router.currentRoute.value.query).toEqual({ path: '/up' })
  })

  it('多页目录中进入子目录失败：原目录仍可继续翻页，底部不误报「没有更多了」', async () => {
    api.getFileList.mockImplementation(async (dir: string, p: number) => {
      if (missing.has(dir)) throw new Error('API error -9: ')
      return { ...page(dir), page: p, has_more: p < 3 }
    })
    await open('/files?path=/a')
    await view().loadNextPage()
    missing.add('/a/gone')
    await enter('/a/gone')
    expect(wrapper.find('.no-more').exists()).toBe(false)
    expect(wrapper.find('.file-status-bar').text()).toMatch(/^已加载 2 项/)

    await view().loadNextPage()
    expect(api.getFileList.mock.lastCall?.slice(0, 2)).toEqual(['/a', 3])
    expect(wrapper.find('.no-more').exists()).toBe(true)
    expect(wrapper.find('.file-status-bar').text()).toMatch(/^共 3 项/)
  })

  it('翻页失败：停止重试，但不显示「没有更多了」', async () => {
    api.getFileList.mockImplementation(async (dir: string, p: number) => {
      if (p > 1) throw new Error('网络错误')
      return { ...page(dir), has_more: true }
    })
    await open('/files')
    await view().loadNextPage()
    await view().loadNextPage()
    expect(requested()).toHaveLength(2)
    expect(wrapper.find('.no-more').exists()).toBe(false)
  })

  it('搜索态下地址变为同一目录的其他写法：退出搜索并规范地址', async () => {
    await open('/files?path=/a')
    view().searchKeyword = 'x'
    await view().handleSearch()
    await router.push('/files?path=/a/')
    await flushPromises()
    expect(view().isSearchMode).toBe(false)
    expect(view().fileList).toHaveLength(1)
    expect(urlDir()).toBe('/a')
  })

  it('空的或重复的 path 参数会被清理', async () => {
    await open('/files?path=')
    expect(router.currentRoute.value.fullPath).toBe('/files')
    await router.push('/files?path=/a&path=/b')
    await flushPromises()
    expect(router.currentRoute.value.fullPath).toBe('/files')
  })

  it('搜索失败：退回目录态，状态栏不把目录内容当成搜索结果', async () => {
    await open('/files?path=/a')
    api.searchFiles.mockRejectedValueOnce(new Error('搜索失败'))
    view().searchKeyword = 'x'
    await view().handleSearch()
    await flushPromises()
    expect(view().isSearchMode).toBe(false)
    expect(wrapper.find('.file-status-bar').text()).toMatch(/^共 1 项/)
  })

  it('目录翻页途中搜索不残留加载状态；换关键词搜索失败后不再接着旧结果翻页', async () => {
    api.getFileList.mockImplementation(async (dir: string) => ({ ...page(dir), has_more: true }))
    await open('/files?path=/a')
    api.getFileList.mockImplementationOnce(() => new Promise(() => {}))
    void view().loadNextPage()
    api.searchFiles.mockResolvedValueOnce({ list: page('/s').list, has_more: true })
    view().searchKeyword = 'x'
    await view().handleSearch()
    expect(view().loadingMore).toBe(false)

    api.searchFiles.mockRejectedValueOnce(new Error('搜索失败'))
    view().searchKeyword = 'y'
    await view().handleSearch()
    await view().loadMoreSearchResults()
    expect(api.searchFiles).toHaveBeenCalledTimes(2)
    expect(view().isSearchMode).toBe(true)
  })

  it('搜索在途时进入目录：过期搜索返回不影响新目录的加载状态', async () => {
    await open('/files?path=/a')
    const search = deferred<unknown>()
    const load = deferred<ReturnType<typeof page>>()
    api.searchFiles.mockImplementationOnce(() => search.promise)
    api.getFileList.mockImplementationOnce(() => load.promise)
    view().searchKeyword = 'x'
    void view().handleSearch()
    view().navigateToDir('/b')
    search.resolve({ list: [], has_more: false })
    await flushPromises()
    expect(view().loading).toBe(true)
    expect(view().searchLoading).toBe(false)
    load.resolve(page('/b'))
    await flushPromises()
    expect(view().loading).toBe(false)
    expect(view().currentDir).toBe('/b')
  })

  it('从搜索结果进入目录失败：不把目录分页拼到搜索结果后面', async () => {
    api.getFileList.mockImplementation(async (dir: string) => {
      if (missing.has(dir)) throw new Error('API error -9: ')
      return { ...page(dir), has_more: true }
    })
    await open('/files?path=/a')
    view().searchKeyword = 'x'
    await view().handleSearch()
    missing.add('/gone')
    await enter('/gone')
    const calls = requested().length
    await view().loadNextPage()
    expect(requested()).toHaveLength(calls)
    expect(wrapper.find('.file-status-bar').text()).toBe('共 0 条结果')
  })

  it('搜索态下后退会退出搜索并打开对应目录', async () => {
    await open('/files?path=/a')
    await enter('/b')
    view().searchKeyword = 'x'
    await view().handleSearch()
    await flushPromises()
    expect(wrapper.find('.file-status-bar').text()).toBe('共 0 条结果')
    await go(-1)
    expect(view().isSearchMode).toBe(false)
    expect(view().currentDir).toBe('/a')
  })
})

describe('本地文件：目录与地址栏同步', () => {
  const ROOT = 'D:\\dl'
  let missing: Set<string>
  // 模拟后端：相对路径（/ 分隔）与绝对路径都接受，返回 Windows 绝对路径
  const respond = (path: string, pageNo = 0) => {
    const rel = path.replace(ROOT, '').replace(/\\/g, '/').replace(/^\/+/, '')
    if (missing.has(rel)) throw new Error('404')
    return {
      entries: [{ id: `${rel}${pageNo}`, name: 'f', entryType: 'file', size: 1, path: `${ROOT}\\f`, createdAt: '', updatedAt: '' }],
      currentPath: rel ? `${ROOT}\\${rel.replace(/\//g, '\\')}` : ROOT,
      rootPath: ROOT, parentPath: null, permissionInfo: null,
      total: 250, folderCount: 50, fileCount: 200, totalSize: 2048,
      page: pageNo, pageSize: 100, hasMore: pageNo < 2,
    }
  }

  beforeEach(() => {
    missing = new Set()
    api.listLocalFiles.mockReset().mockImplementation(async (path: string, p: number) => respond(path, p))
  })

  it('直达子目录：面包屑仍以下载目录为根，地址栏只含相对路径', async () => {
    await open('/local?path=剧集/第一季')
    expect(view().pathParts).toEqual(['剧集', '第一季'])
    expect(view().getPathUpTo(0)).toBe('D:\\dl\\剧集')
    await enter('D:\\dl\\剧集')
    expect(urlDir()).toBe('剧集')
    await go(-1)
    expect(view().pathParts).toEqual(['剧集', '第一季'])
    await enter('')
    expect(router.currentRoute.value.fullPath).toBe('/local')
  })

  it('目录不可用时逐级回退；状态栏显示整个目录的统计', async () => {
    missing = new Set(['a/b/c', 'a/b'])
    await open('/local?path=a/b/c')
    expect(view().currentDir).toBe('a')
    expect(urlDir()).toBe('a')
    expect(ElMessage.info).toHaveBeenCalledTimes(1)
    expect(wrapper.find('.file-status-bar').text()).toBe('共 250 项：文件夹 50 个，文件 200 个，共 2.00 KB')
  })

  it('Windows 反斜杠、连续斜杠的链接按层级回退，不跳级也不重复请求', async () => {
    missing = new Set(['剧集/第一季/gone', 'a/nope'])
    await open('/local?path=' + encodeURIComponent('剧集\\第一季\\gone'))
    expect(api.listLocalFiles).toHaveBeenCalledTimes(2)
    expect(view().currentDir).toBe('剧集/第一季')
    expect(urlDir()).toBe('剧集/第一季')

    api.listLocalFiles.mockClear()
    await router.push('/local?path=a///nope')
    await flushPromises()
    expect(api.listLocalFiles.mock.calls.map((c) => c[0])).toEqual(['a/nope', 'a'])

    // 已打开目录的反斜杠写法：只规范地址，不重复加载
    await enter('D:\\dl\\a\\b')
    api.listLocalFiles.mockClear()
    await router.push({ path: '/local', query: { path: 'a\\b' } })
    await flushPromises()
    expect(urlDir()).toBe('a/b')
    expect(api.listLocalFiles).not.toHaveBeenCalled()
  })

  it('快速切换目录：先发后到的响应不覆盖新目录', async () => {
    await open('/local')
    const slow = deferred<ReturnType<typeof respond>>()
    api.listLocalFiles.mockImplementationOnce(() => slow.promise)
    view().navigateToDir('D:\\dl\\slow')
    await enter('D:\\dl\\fast')
    slow.resolve(respond('slow'))
    await flushPromises()
    expect(view().currentDir).toBe('fast')
    expect(urlDir()).toBe('fast')
  })

  it('进入目录失败后仍可从原页码继续翻页', async () => {
    await open('/local')
    missing.add('gone')
    vi.spyOn(ElMessage, 'error')
    await enter('D:\\dl\\gone')
    await view().loadNextPage()
    expect(api.listLocalFiles.mock.lastCall?.slice(0, 2)).toEqual([ROOT, 1])
    expect(view().fileList).toHaveLength(2)
  })
})
