import { mount } from '@vue/test-utils'
import { ref } from 'vue'
import { beforeEach, expect, it, vi } from 'vitest'
import { useBackupUploads } from '../useBackupUploads'

const { confirm, cancelBackupTask, listActiveBackupTasks } = vi.hoisted(() => ({
  confirm: vi.fn(), cancelBackupTask: vi.fn(), listActiveBackupTasks: vi.fn(),
}))

vi.mock('element-plus', () => ({ ElMessageBox: { confirm }, ElMessage: { success: vi.fn() } }))
vi.mock('@/api/autobackup', () => ({
  listBackupConfigs: async () => [
    { id: 'cfg', name: '照片', direction: 'upload', owner_uid: 7 },
    { id: 'down', name: '下载', direction: 'download' },
  ],
  listActiveBackupTasks, cancelBackupTask, pauseBackupTask: vi.fn(), resumeBackupTask: vi.fn(),
}))

beforeEach(() => vi.clearAllMocks())

it('拒绝取消不发请求，确认后仅取消同配置中选中的较早任务', async () => {
  const a = { id: 'a', config_id: 'cfg', status: 'paused', created_at: '2026-01-01' }
  const b = { ...a, id: 'b', created_at: '2026-01-02' }
  listActiveBackupTasks.mockResolvedValueOnce([a, b]).mockResolvedValueOnce([b])
  confirm.mockRejectedValueOnce('cancel').mockResolvedValueOnce('confirm')
  let uploads!: ReturnType<typeof useBackupUploads>
  const wrapper = mount({
    setup() {
      uploads = useBackupUploads(ref(null), ref(true))
      return () => null
    },
  })
  try {
    await uploads.refresh()
    const selected = uploads.visible.value[1]
    expect(selected.id).toBe('a')
    await uploads.act(selected, 'cancel')
    expect(cancelBackupTask).not.toHaveBeenCalled()
    expect(uploads.visible.value.map(t => t.id)).toEqual(['b', 'a'])

    await uploads.act(selected, 'cancel')
    expect(cancelBackupTask).toHaveBeenCalledExactlyOnceWith('a')
    expect(uploads.visible.value.map(t => t.id)).toEqual(['b'])
  } finally {
    wrapper.unmount()
  }
})

it('一次请求取回未结束的任务，只展示上传配置的备份', async () => {
  const task = { status: 'transferring', created_at: '2026-01-01' }
  listActiveBackupTasks.mockResolvedValueOnce([
    { ...task, id: 'up', config_id: 'cfg' },
    { ...task, id: 'down', config_id: 'down' },
    { ...task, id: 'orphan', config_id: 'deleted' },
  ])
  let uploads!: ReturnType<typeof useBackupUploads>
  const wrapper = mount({
    setup() {
      uploads = useBackupUploads(ref(null), ref(true))
      return () => null
    },
  })
  try {
    await uploads.refresh()
    expect(listActiveBackupTasks).toHaveBeenCalledOnce()
    expect(uploads.visible.value).toMatchObject([{ id: 'up', configName: '照片', owner_uid: 7 }])
  } finally {
    wrapper.unmount()
  }
})

it('加载失败后切换账号，立即清除失败状态', async () => {
  listActiveBackupTasks.mockRejectedValueOnce(new Error('boom')).mockResolvedValueOnce([])
  let uploads!: ReturnType<typeof useBackupUploads>
  const wrapper = mount({
    setup() {
      uploads = useBackupUploads(ref(null), ref(true))
      return () => null
    },
  })
  try {
    await uploads.refresh()
    expect(uploads.failed.value).toBe(true)
    uploads.reset()
    expect(uploads.failed.value).toBe(false)
    expect(uploads.loading.value).toBe(true)
  } finally {
    wrapper.unmount()
  }
})
