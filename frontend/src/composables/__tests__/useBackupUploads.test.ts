import { mount } from '@vue/test-utils'
import { ref } from 'vue'
import { expect, it, vi } from 'vitest'
import { useBackupUploads } from '../useBackupUploads'

const { confirm, cancelBackupTask, listBackupTasks } = vi.hoisted(() => ({
  confirm: vi.fn(), cancelBackupTask: vi.fn(), listBackupTasks: vi.fn(),
}))

vi.mock('element-plus', () => ({ ElMessageBox: { confirm }, ElMessage: { success: vi.fn() } }))
vi.mock('@/api/autobackup', () => ({
  listBackupConfigs: async () => [{ id: 'cfg', name: '照片', direction: 'upload' }],
  listBackupTasks, cancelBackupTask, pauseBackupTask: vi.fn(), resumeBackupTask: vi.fn(),
}))

it('拒绝取消不发请求，确认后仅取消同配置中选中的较早任务', async () => {
  const a = { id: 'a', config_id: 'cfg', status: 'paused', created_at: '2026-01-01' }
  const b = { ...a, id: 'b', created_at: '2026-01-02' }
  listBackupTasks.mockResolvedValueOnce({ tasks: [a, b] }).mockResolvedValueOnce({ tasks: [b] })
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
