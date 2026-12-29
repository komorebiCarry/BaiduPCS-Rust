import { flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { expect, it, vi } from 'vitest'
import type { BackupTask } from '@/api/autobackup'
import BackupTaskDetail from '../BackupTaskDetail.vue'

const listFileTasks = vi.hoisted(() => vi.fn())
vi.mock('@/api/autobackup', async (importOriginal) => ({
  ...await importOriginal<typeof import('@/api/autobackup')>(),
  listFileTasks,
}))
vi.mock('@/stores/auth', () => ({ useAuthStore: () => ({ hasMultipleAccounts: false }) }))
vi.mock('@/utils/websocket', () => ({
  getWebSocketClient: () => ({ subscribe: vi.fn(), onBackupEvent: () => () => {} }),
}))

it.each([
  ['cancelled', ['已取消', '已取消', '已完成', '失败']],
  ['transferring', ['传输中', '已取消', '已完成', '失败']],
])('备份任务为 %s 时的文件状态', async (status, expected) => {
  const files = ['transferring', 'cancelled', 'completed', 'failed']
  listFileTasks.mockResolvedValue({
    total: files.length,
    file_tasks: files.map(s => ({
      id: s, status: s, local_path: `/l/${s}`, file_size: 1, transferred_bytes: 0, retry_count: 0,
    })),
  })
  const task = {
    id: 't1', status, created_at: '2026-01-01',
    completed_count: 0, failed_count: 0, total_count: 4, transferred_bytes: 0, total_bytes: 4,
  } as BackupTask
  const wrapper = mount(BackupTaskDetail, {
    props: { modelValue: false, tasks: [task] },
    global: {
      plugins: [ElementPlus],
      stubs: { AccountBadge: true, ElDialog: { template: '<div><slot /></div>' } },
    },
  })
  try {
    await wrapper.setProps({ modelValue: true })
    await flushPromises()
    const texts = wrapper.findAll('.file-status-actions .el-tag').map(e => e.text())
    expect(texts).toEqual(expected)
  } finally {
    wrapper.unmount()
  }
})
