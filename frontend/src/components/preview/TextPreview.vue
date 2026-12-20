<template>
  <div class="text-preview">
    <div v-if="loading" v-loading="true" class="text-preview__loading" />
    <el-alert v-else-if="error" type="error" :title="error" :closable="false" show-icon />
    <template v-else>
      <el-alert
          v-if="truncated"
          type="info"
          :title="`文件较大，仅显示前 ${TEXT_PREVIEW_BYTES / 1024}KB`"
          :closable="false"
          class="text-preview__notice"
      />
      <pre class="text-preview__content">{{ content }}</pre>
    </template>
  </div>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { decodeTextPreview, TEXT_PREVIEW_BYTES } from '@/utils/previewKind'

const props = defineProps<{
  src: string
  /** 文件大小；为 0 时父组件不渲染本组件（0 字节资源带 Range 会返回 416） */
  size: number
}>()

const loading = ref(true)
const error = ref('')
const content = ref('')
const truncated = computed(() => props.size > TEXT_PREVIEW_BYTES)
const controller = new AbortController()

onMounted(async () => {
  try {
    const resp = await fetch(props.src, {
      headers: { Range: `bytes=0-${TEXT_PREVIEW_BYTES - 1}` },
      signal: controller.signal,
    })
    if (resp.status !== 200 && resp.status !== 206) {
      throw new Error(`加载失败 (${resp.status})`)
    }
    // 服务端忽略 Range 返回 200 时也只取前 256KB
    const bytes = new Uint8Array(await resp.arrayBuffer()).slice(0, TEXT_PREVIEW_BYTES)
    content.value = decodeTextPreview(bytes, truncated.value)
  } catch (e) {
    if (controller.signal.aborted) return
    error.value = e instanceof Error ? e.message : '加载失败'
  } finally {
    loading.value = false
  }
})

onBeforeUnmount(() => controller.abort())
</script>

<style scoped lang="scss">
.text-preview__loading {
  height: 200px;
}

.text-preview__notice {
  margin-bottom: 8px;
}

.text-preview__content {
  margin: 0;
  max-height: 65vh;
  max-height: 65dvh;
  overflow: auto;
  padding: 12px;
  font-family: ui-monospace, SFMono-Regular, Consolas, 'Liberation Mono', monospace;
  font-size: 13px;
  line-height: 1.6;
  white-space: pre-wrap;
  word-break: break-all;
  text-align: left;
  background: var(--el-fill-color-lighter);
  border-radius: 4px;
}
</style>
