<template>
  <el-dialog
      :model-value="modelValue"
      :title="displayName"
      :width="isMobile ? '100%' : '880px'"
      :fullscreen="isMobile"
      destroy-on-close
      append-to-body
      class="file-preview-dialog"
      @update:model-value="emit('update:modelValue', $event)"
      @closed="reset"
  >
    <div class="preview-body">
      <div v-if="loading" v-loading="true" class="preview-placeholder" />
      <el-result v-else-if="error" icon="error" :title="error" />
      <div v-else-if="file && file.size === 0" class="preview-placeholder">空文件</div>
      <template v-else-if="src">
        <div v-if="mediaError" class="preview-placeholder">
          {{ isMedia ? '浏览器无法播放此文件（编码可能不受支持），请使用下方的外部播放器' : '浏览器无法显示此文件' }}
        </div>
        <video
            v-else-if="info.kind === 'video'"
            ref="videoRef"
            :src="src"
            controls
            autoplay
            playsinline
            preload="metadata"
            class="preview-media"
            @error="mediaError = true"
        />
        <audio
            v-else-if="info.kind === 'audio'"
            ref="audioRef"
            :src="src"
            controls
            autoplay
            preload="metadata"
            class="preview-audio"
            @error="mediaError = true"
        />
        <img
            v-else-if="info.kind === 'image'"
            :src="src"
            :alt="displayName"
            class="preview-media"
            @error="mediaError = true"
        />
        <iframe v-else-if="info.kind === 'pdf'" :src="src" :title="displayName" class="preview-pdf" />
        <TextPreview v-else-if="info.kind === 'text'" :src="src" :size="file?.size ?? 0" />
      </template>
      <div v-else-if="isMedia" class="preview-placeholder">
        浏览器无法直接播放此格式，请使用下方的外部播放器
      </div>
      <div v-else class="preview-placeholder">暂不支持预览此类型的文件</div>
    </div>

    <template v-if="showExternal" #footer>
      <ExternalPlayerMenu :get-url="getExternalUrl" :media-kind="info.kind === 'audio' ? 'audio' : 'video'" />
    </template>
  </el-dialog>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import type { FileItem } from '@/api/file'
import { createStreamTicket, toAbsoluteStreamUrl } from '@/api/stream'
import { getPreviewInfo, isMediaKind } from '@/utils/previewKind'
import { useIsMobile } from '@/utils/responsive'
import TextPreview from './preview/TextPreview.vue'
import ExternalPlayerMenu from './preview/ExternalPlayerMenu.vue'

const props = defineProps<{
  modelValue: boolean
  file: FileItem | null
  /** 文件所属账号 */
  uid: number | null
}>()

const emit = defineEmits<{
  'update:modelValue': [value: boolean]
}>()

const isMobile = useIsMobile()

const loading = ref(false)
const error = ref('')
const src = ref('')
const mediaError = ref(false)
const videoRef = ref<HTMLMediaElement | null>(null)
const audioRef = ref<HTMLMediaElement | null>(null)
/** 外部播放器票据：同一次预览只签发一次 */
let externalUrl: Promise<string> | null = null
/** 每次打开 / 关闭递增，丢弃过期的票据请求结果 */
let version = 0

const displayName = computed(() => props.file?.original_name || props.file?.server_filename || '')
const info = computed(() => getPreviewInfo(displayName.value))
const isMedia = computed(() => isMediaKind(info.value.kind))
const showExternal = computed(() => !!props.file && props.file.size > 0 && isMedia.value)

function reset() {
  version++
  loading.value = false
  error.value = ''
  src.value = ''
  mediaError.value = false
  externalUrl = null
}

/**
 * 点关闭后立刻停止播放并断开流：弹窗内容要等关闭动画结束（@closed）才销毁，
 * 不处理的话声音会多响一下、连接也多挂一会儿。同时作废在途的票据请求
 */
function stopMedia() {
  version++
  for (const el of [videoRef.value, audioRef.value]) {
    if (!el) continue
    el.pause()
    el.removeAttribute('src')
    // 去掉 src 后 load() 才会中止进行中的媒体请求
    el.load()
  }
}

async function open() {
  reset()
  const file = props.file
  if (!props.modelValue || !file) return
  // 空文件不请求（0 字节资源带 Range 会 416）；浏览器播不了的格式只给外部播放器
  if (file.size === 0 || !info.value.browserPlayable) return
  if (props.uid == null) {
    error.value = '当前没有登录的账号'
    return
  }

  const current = version
  loading.value = true
  try {
    const ticket = await createStreamTicket({
      uid: props.uid,
      fs_id: file.fs_id,
      path: file.path,
      purpose: 'in_browser',
    })
    if (current === version) src.value = ticket.url
  } catch (e) {
    if (current === version) error.value = e instanceof Error ? e.message : '加载失败'
  } finally {
    if (current === version) loading.value = false
  }
}

function getExternalUrl(): Promise<string> {
  const file = props.file
  if (!file || props.uid == null) return Promise.reject(new Error('没有可播放的文件'))
  if (!externalUrl) {
    const request = createStreamTicket({
      uid: props.uid,
      fs_id: file.fs_id,
      path: file.path,
      purpose: 'external_player',
    }).then((ticket) => toAbsoluteStreamUrl(ticket.url))
    // 失败后允许重试
    request.catch(() => {
      if (externalUrl === request) externalUrl = null
    })
    externalUrl = request
  }
  return externalUrl
}

watch(
    () => [props.modelValue, props.file?.fs_id, props.uid] as const,
    ([visible]) => {
      if (visible) {
        void open()
      } else {
        stopMedia()
      }
    },
    { immediate: true }
)
</script>

<style scoped lang="scss">
.preview-body {
  display: flex;
  flex-direction: column;
  align-items: stretch;
  justify-content: center;
  min-height: 200px;
}

.preview-placeholder {
  display: flex;
  align-items: center;
  justify-content: center;
  min-height: 200px;
  padding: 0 16px;
  color: var(--el-text-color-secondary);
  text-align: center;
}

.preview-media {
  display: block;
  max-width: 100%;
  max-height: 70vh;
  margin: 0 auto;
  background: #000;
  object-fit: contain;
}

img.preview-media {
  background: transparent;
}

.preview-audio {
  width: 100%;
}

.preview-pdf {
  width: 100%;
  height: 75vh;
  border: 0;
}
</style>
