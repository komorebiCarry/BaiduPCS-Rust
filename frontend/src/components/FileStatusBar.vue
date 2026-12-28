<template>
  <div class="file-status-bar" :class="{ 'is-compact': compact }">
    <span class="file-status-bar__summary">{{ summaryText }}</span>
    <span v-if="selectedText" class="file-status-bar__selected">{{ selectedText }}</span>
  </div>
</template>

<script setup lang="ts">
import { computed } from 'vue'
import { formatFileSize } from '@/api/utils'
import type { FileStats } from '@/utils/fileStats'

const props = defineProps<{
  stats: FileStats
  /** 列表是否已全部加载；否则数字只代表已加载部分 */
  complete: boolean
  selected?: FileStats
  searchMode?: boolean
  /** 移动端精简文案 */
  compact?: boolean
}>()

const summaryText = computed(() => {
  const { total, folders, files, size } = props.stats
  const prefix = props.complete ? '共' : '已加载'
  if (props.searchMode) return `${prefix} ${total} 条结果`
  if (props.compact) return `${prefix} ${total} 项 · ${formatFileSize(size)}`
  return `${prefix} ${total} 项：文件夹 ${folders} 个，文件 ${files} 个，共 ${formatFileSize(size)}`
})

const selectedText = computed(() => {
  const s = props.selected
  if (!s || s.total === 0) return ''
  if (s.files === 0) return `已选 ${s.folders} 个文件夹`
  if (s.folders === 0) return `已选 ${s.files} 个文件，共 ${formatFileSize(s.size)}`
  return `已选 ${s.total} 项：文件夹 ${s.folders} 个，文件 ${s.files} 个，共 ${formatFileSize(s.size)}（不含文件夹大小）`
})
</script>

<style scoped lang="scss">
.file-status-bar {
  flex-shrink: 0;
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  gap: 2px 16px;
  padding: 8px 20px;
  border-top: 1px solid var(--el-border-color-lighter);
  background: var(--el-bg-color);
  color: var(--el-text-color-secondary);
  font-size: 13px;
  line-height: 18px;

  &__selected {
    color: var(--el-color-primary);
  }

  &.is-compact {
    padding: 5px 16px;
    font-size: 12px;
  }
}
</style>
