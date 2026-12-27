<script setup lang="ts">
import type { BackupUpload } from '@/composables/useBackupUploads'
import { formatFileSize } from '@/api/upload'
import AccountBadge from '@/components/AccountBadge.vue'

defineProps<{ tasks: BackupUpload[], pending: Set<string> }>()
const emit = defineEmits<{
  action: [task: BackupUpload, action: 'cancel' | 'pause' | 'resume']
}>()

const labels: Record<string, string> = {
  queued: '排队中', preparing: '准备中', transferring: '上传中', paused: '已暂停',
}

function percent(task: BackupUpload) {
  return task.total_bytes > 0 ? Math.min(100, Math.round(100 * task.transferred_bytes / task.total_bytes)) : 0
}
</script>

<template>
  <el-card v-for="task in tasks" :key="task.id" shadow="hover" class="backup-upload">
    <div class="backup-header">
      <el-tag>自动备份</el-tag>
      <strong>{{ task.configName }}</strong>
      <AccountBadge :owner-uid="task.owner_uid" size="small" />
      <span>{{ new Date(task.created_at).toLocaleString('zh-CN') }}</span>
      <el-tag :type="task.status === 'paused' ? 'warning' : 'success'">{{ labels[task.status] }}</el-tag>
    </div>
    <el-progress :percentage="percent(task)" :status="task.status === 'paused' ? 'warning' : undefined" />
    <div class="backup-footer">
      <span>{{ formatFileSize(task.transferred_bytes) }} / {{ formatFileSize(task.total_bytes) }}</span>
      <span>已完成文件 {{ task.completed_count }} / {{ task.total_count }}</span>
      <span v-if="task.skipped_count">跳过 {{ task.skipped_count }}</span>
      <span v-if="task.failed_count">失败 {{ task.failed_count }}</span>
      <div class="actions">
        <el-button size="small" :disabled="pending.has(task.id)"
                   @click="emit('action', task, task.status === 'paused' ? 'resume' : 'pause')">
          {{ task.status === 'paused' ? '恢复' : '暂停' }}
        </el-button>
        <el-button size="small" type="danger" plain :disabled="pending.has(task.id)"
                   @click="emit('action', task, 'cancel')">取消任务</el-button>
      </div>
    </div>
  </el-card>
</template>

<style scoped>
.backup-upload {
  flex-shrink: 0;
  font-size: 13px;
  color: var(--el-text-color-regular);
}
.backup-header, .backup-footer {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px 12px;
}
strong {
  font-size: 15px;
  color: var(--el-text-color-primary);
  overflow-wrap: anywhere;
}
.el-progress {
  margin: 14px 0;
}
.actions {
  margin-left: auto;
}
</style>
