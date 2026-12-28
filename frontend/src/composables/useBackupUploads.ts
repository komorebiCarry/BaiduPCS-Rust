import { computed, onUnmounted, ref, watch, type Ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import {
  cancelBackupTask, listActiveBackupTasks, listBackupConfigs, pauseBackupTask, resumeBackupTask,
  type BackupTask,
} from '@/api/autobackup'
import type { BackupEvent, BackupEventProgress } from '@/types/events'
import { createAdaptivePoller } from '@/utils/backendHealth'

export interface BackupUpload extends BackupTask {
  configName: string
}

export function isUnfinished(task: BackupTask) {
  return ['queued', 'preparing', 'transferring', 'paused'].includes(task.status)
}

export async function confirmBackupCancel(task: BackupTask, name: string) {
  const time = new Date(task.created_at).toLocaleString('zh-CN')
  try {
    await ElMessageBox.confirm(
      `确定取消「${name}」于 ${time} 创建的本次备份吗？不会影响其他任务或后续自动备份。`,
      '取消备份任务',
      { type: 'warning', confirmButtonText: '确认取消', cancelButtonText: '保留任务' },
    )
    return true
  } catch {
    return false
  }
}

export function useBackupUploads(ownerFilter: Ref<number | null>, connected: Ref<boolean>) {
  const rows = ref<BackupUpload[]>([])
  const visible = computed(() => rows.value.filter(t => ownerFilter.value === null || t.owner_uid === ownerFilter.value))
  const pending = ref(new Set<string>())
  const loading = ref(true)
  const failed = ref(false)
  const progress = new Map<string, BackupEventProgress>()
  const finished = new Set<string>()
  let refreshQueued = false
  let revision = 0
  let refreshing = false
  let disposed = false
  let timer: ReturnType<typeof setTimeout> | undefined

  async function loadRows(): Promise<BackupUpload[]> {
    const [configs, tasks] = await Promise.all([listBackupConfigs(), listActiveBackupTasks()])
    const uploadConfigs = new Map(configs.filter(c => c.direction === 'upload').map(c => [c.id, c]))
    return tasks.flatMap(task => {
      const config = uploadConfigs.get(task.config_id)
      return config && isUnfinished(task)
        ? [{ ...task, configName: config.name, owner_uid: task.owner_uid ?? config.owner_uid }]
        : []
    })
  }

  /** immediate=false 用于事件和轮询：已有刷新在进行时排队，不打断它 */
  async function refresh(immediate = true) {
    if (disposed) return
    if (refreshing && !immediate) {
      refreshQueued = true
      return
    }
    refreshQueued = false
    finished.clear()
    clearTimeout(timer)
    timer = undefined
    const request = ++revision
    refreshing = true
    progress.clear()
    try {
      const loaded = await loadRows()
      if (request !== revision) return
      const next = loaded.filter(row => !finished.has(row.id))
      for (const row of next) {
        const event = progress.get(row.id)
        if (event) applyProgress(row, event)
      }
      rows.value = next.sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at))
      failed.value = false
    } catch {
      if (request === revision) failed.value = true
    } finally {
      if (request === revision) {
        refreshing = false
        loading.value = false
        progress.clear()
        if (refreshQueued) refresh(false)
      }
    }
  }

  function applyProgress(row: BackupUpload, event: BackupEventProgress) {
    row.transferred_bytes = event.transferred_bytes
    row.total_bytes = event.total_bytes
    row.completed_count = event.completed_count
    row.skipped_count = event.skipped_count
    row.failed_count = event.failed_count
    row.total_count = event.total_count
  }

  function handleEvent(event: BackupEvent) {
    if (event.event_type === 'progress') {
      if (refreshing) progress.set(event.task_id, event)
      const row = rows.value.find(t => t.id === event.task_id)
      if (row) applyProgress(row, event)
      return
    }
    if (!['created', 'status_changed', 'completed', 'failed', 'paused', 'resumed', 'cancelled', 'scan_completed'].includes(event.event_type)) return
    if (event.event_type === 'created' && event.direction !== 'upload') return
    if (event.event_type === 'cancelled' || event.event_type === 'completed' || event.event_type === 'failed') {
      if (refreshing) finished.add(event.task_id)
      rows.value = rows.value.filter(t => t.id !== event.task_id)
    }
    if (timer !== undefined) return
    timer = setTimeout(() => {
      timer = undefined
      if (!disposed) refresh(false)
    }, 350)
  }

  async function act(row: BackupUpload, action: 'cancel' | 'pause' | 'resume') {
    const id = row.id
    if (pending.value.has(id)) return
    pending.value.add(id)
    try {
      if (action === 'cancel' && !await confirmBackupCancel(row, row.configName)) return
      if (disposed || !visible.value.some(t => t.id === id)) return
      const operation = { cancel: cancelBackupTask, pause: pauseBackupTask, resume: resumeBackupTask }
      await operation[action](id)
      if (disposed) return
      if (action === 'cancel') {
        rows.value = rows.value.filter(t => t.id !== id)
        ElMessage.success('已取消本次备份')
      }
      await refresh()
    } catch (error) {
      ElMessage.error(error instanceof Error ? error.message : '备份操作失败，请重试')
    } finally {
      pending.value.delete(id)
    }
  }

  const poller = createAdaptivePoller(() => refresh(false), { baseDelayMs: 5000, maxDelayMs: 30000 })
  watch([connected, failed, loading], () => {
    if (loading.value || (connected.value && !failed.value)) poller.stop()
    else if (!poller.isRunning()) poller.start()
  })

  function reset() {
    rows.value = []
    failed.value = false
    loading.value = true
    refresh()
  }

  onUnmounted(() => {
    disposed = true
    revision++
    poller.stop()
    clearTimeout(timer)
  })

  return { rows, visible, loading, failed, pending, refresh, reset, handleEvent, act }
}
