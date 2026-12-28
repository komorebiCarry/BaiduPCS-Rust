import { flushPromises, mount } from '@vue/test-utils'
import { ref } from 'vue'
import ElementPlus, { ElMessage, ElMessageBox } from 'element-plus'
import { afterEach, expect, it, vi } from 'vitest'
import AutoBackupView from '../AutoBackupView.vue'

const api = vi.hoisted(() => ({
  listBackupConfigs: vi.fn(), getEncryptionStatus: vi.fn(), getManagerStatus: vi.fn(),
  listBackupTasks: vi.fn(), listFileTasks: vi.fn(), cancelBackupTask: vi.fn(),
}))

vi.mock('@/api/autobackup', async (importOriginal) => ({
  ...await importOriginal<typeof import('@/api/autobackup')>(),
  ...api,
}))
vi.mock('@/stores/auth', () => ({
  useAuthStore: () => ({ hasMultipleAccounts: false, accounts: [], activeUid: 1 }),
}))
vi.mock('@/utils/responsive', () => ({ useIsMobile: () => ref(false) }))
vi.mock('@/utils/websocket', () => ({
  connectWebSocket: vi.fn(),
  getWebSocketClient: () => ({
    subscribe: vi.fn(),
    unsubscribe: vi.fn(),
    onBackupEvent: () => () => {},
    onConnectionStateChange: (callback: (state: string) => void) => {
      callback('connected')
      return () => {}
    },
  }),
}))

afterEach(() => vi.restoreAllMocks())

it('主卡片取消备份：先确认，确认期间防重复点击，成功后提示', async () => {
  const task = {
    id: 't1', config_id: 'cfg', status: 'paused', trigger_type: 'manual', created_at: '2026-01-01',
    completed_count: 0, failed_count: 0, skipped_count: 0, total_count: 1, transferred_bytes: 0, total_bytes: 1,
  }
  api.listBackupConfigs.mockResolvedValue([
    { id: 'cfg', name: '照片', direction: 'upload', local_path: '/l', remote_path: '/r', enabled: true },
  ])
  api.getEncryptionStatus.mockResolvedValue({})
  api.getManagerStatus.mockResolvedValue({})
  api.listBackupTasks.mockResolvedValue({ tasks: [task] })
  api.listFileTasks.mockResolvedValue({ file_tasks: [], total: 0 })
  const success = vi.spyOn(ElMessage, 'success').mockReturnValue({ close: () => {} })
  let answer!: (confirmed: boolean) => void
  const confirm = vi.spyOn(ElMessageBox, 'confirm').mockImplementation(() =>
    new Promise((resolve, reject) => {
      answer = ok => ok ? resolve('confirm' as never) : reject('cancel')
    }))

  const wrapper = mount(AutoBackupView, {
    global: {
      plugins: [ElementPlus],
      stubs: {
        FilePickerModal: true, NetdiskPathSelector: true, BackupTaskDetail: true,
        AccountFilter: true, AccountBadge: true, AccountSelect: true, ElDialog: true,
      },
    },
  })
  try {
    await flushPromises()
    const button = () => wrapper.get('.task-actions .el-button--danger')

    await button().trigger('click')
    expect(button().attributes('disabled')).toBeDefined()
    await button().trigger('click')
    expect(confirm).toHaveBeenCalledOnce()
    answer(false)
    await flushPromises()
    expect(api.cancelBackupTask).not.toHaveBeenCalled()

    await button().trigger('click')
    answer(true)
    await flushPromises()
    expect(api.cancelBackupTask).toHaveBeenCalledExactlyOnceWith('t1')
    expect(success).toHaveBeenCalledOnce()
  } finally {
    wrapper.unmount()
  }
})
