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
    <template #header>
      <span class="preview-title" :title="displayName">{{ displayName }}</span>
    </template>
    <div class="preview-body">
      <div
          v-if="loading"
          v-loading="true"
          :element-loading-text="identifying ? '正在识别文件类型…' : ''"
          class="preview-placeholder"
      />
      <el-result v-else-if="error" icon="error" :title="error" />
      <div v-else-if="target && size === 0" class="preview-placeholder">空文件</div>
      <template v-else-if="src">
        <el-alert
            v-if="encrypted && isMedia"
            class="preview-hint"
            type="info"
            :closable="false"
            show-icon
            :title="progressive
                ? '加密文件边下边解播放，拖动到还没加载的位置时可能要稍等片刻'
                : '加密文件需要整块下载并解密，首次加载和拖动进度会慢一些（每次约 16MB）；可在「设置 → 加密」开启边下边解加速起播'"
        />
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
        <template v-else-if="info.kind === 'image'">
          <img
              :src="src"
              :alt="displayName"
              class="preview-media preview-image"
              @click="imageViewerVisible = true"
              @error="mediaError = true"
          />
          <p class="preview-caption">点击图片可缩放、旋转{{ isMobile ? '；双指缩放请在新窗口打开' : '' }}</p>
          <el-image-viewer
              v-if="imageViewerVisible"
              :url-list="[src]"
              teleported
              hide-on-click-modal
              @close="imageViewerVisible = false"
          />
        </template>
        <!-- 手机浏览器大多没有内嵌 PDF 阅读器（白屏 / 直接下载 / 只显示第一页），交给系统查看器 -->
        <div v-else-if="info.kind === 'pdf' && isMobile" class="preview-placeholder">
          手机浏览器无法在页面内显示 PDF，请在新窗口中打开
        </div>
        <iframe v-else-if="info.kind === 'pdf'" :src="src" :title="displayName" class="preview-pdf" />
        <TextPreview v-else-if="info.kind === 'text'" :src="src" :size="size" />
      </template>
      <div v-else-if="isMedia" class="preview-placeholder">
        浏览器无法直接播放此格式，请使用下方的外部播放器
      </div>
      <div v-else class="preview-placeholder">暂不支持预览此类型的文件</div>
    </div>

    <template v-if="showExternal || showOpenInNewWindow" #footer>
      <ExternalPlayerMenu
          v-if="showExternal"
          :get-url="getExternalUrl"
          :media-kind="info.kind === 'audio' ? 'audio' : 'video'"
      />
      <!-- 新窗口里是独立的图片 / PDF 文档，不受本页禁止缩放的 viewport 限制，可以双指缩放 -->
      <el-button
          v-else
          tag="a"
          :href="src"
          target="_blank"
          rel="noopener noreferrer"
          type="primary"
          plain
      >
        在新窗口打开
      </el-button>
    </template>
  </el-dialog>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { createPreviewTicket, toAbsoluteStreamUrl, type PreviewTarget } from '@/api/stream'
import { getPreviewInfo, isMediaKind } from '@/utils/previewKind'
import { useIsMobile } from '@/utils/responsive'
import TextPreview from './preview/TextPreview.vue'
import ExternalPlayerMenu from './preview/ExternalPlayerMenu.vue'

const props = defineProps<{
  modelValue: boolean
  /** 网盘文件或下载目录内的本地文件；每次打开传入新对象 */
  target: PreviewTarget | null
}>()

const emit = defineEmits<{
  'update:modelValue': [value: boolean]
}>()

const isMobile = useIsMobile()

const loading = ref(false)
/** 类型未知的加密文件：服务端正在下载并解密首块 */
const identifying = ref(false)
const error = ref('')
/** 票据返回的显示名与明文大小（加密文件可能与列表里的不同），以及服务端是否允许边下边解 */
const resolved = ref<{ name: string; size: number; progressive: boolean } | null>(null)
const src = ref('')
const mediaError = ref(false)
const imageViewerVisible = ref(false)
const videoRef = ref<HTMLMediaElement | null>(null)
const audioRef = ref<HTMLMediaElement | null>(null)
/** 外部播放器票据：同一次预览只签发一次 */
let externalUrl: Promise<string> | null = null
/** 每次打开 / 关闭递增，丢弃过期的票据请求结果 */
let version = 0

const displayName = computed(() => resolved.value?.name ?? props.target?.name ?? '')
const size = computed(() => resolved.value?.size ?? props.target?.size ?? 0)
const encrypted = computed(() => props.target?.source === 'remote' && !!props.target.encrypted)
const progressive = computed(() => !!resolved.value?.progressive)
const info = computed(() => getPreviewInfo(displayName.value))
const isMedia = computed(() => isMediaKind(info.value.kind))
const showExternal = computed(() => !!props.target && size.value > 0 && isMedia.value && !identifying.value)
const showOpenInNewWindow = computed(
  () => !!src.value && !mediaError.value && (info.value.kind === 'image' || info.value.kind === 'pdf'),
)

function reset() {
  version++
  loading.value = false
  identifying.value = false
  imageViewerVisible.value = false
  resolved.value = null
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
  imageViewerVisible.value = false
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
  const target = props.target
  if (!props.modelValue || !target) return
  const typeUnknown = target.source === 'remote' && !!target.typeUnknown
  // 空文件不请求（0 字节资源带 Range 会 416）；浏览器播不了的格式只给外部播放器。
  // 类型未知的加密文件要先签发票据，由服务端识别出类型后再决定
  if (target.size === 0 || (!typeUnknown && !info.value.browserPlayable)) return

  const current = version
  loading.value = true
  identifying.value = typeUnknown
  try {
    const ticket = await createPreviewTicket(target, 'in_browser')
    if (current !== version) return
    resolved.value = { name: ticket.display_name, size: ticket.size, progressive: !!ticket.progressive }
    if (ticket.size > 0 && getPreviewInfo(ticket.display_name).browserPlayable) src.value = ticket.url
  } catch (e) {
    if (current === version) error.value = e instanceof Error ? e.message : '加载失败'
  } finally {
    if (current === version) {
      loading.value = false
      identifying.value = false
    }
  }
}

function getExternalUrl(): Promise<string> {
  const target = props.target
  if (!target) return Promise.reject(new Error('没有可播放的文件'))
  if (!externalUrl) {
    const request = createPreviewTicket(target, 'external_player')
        .then((ticket) => toAbsoluteStreamUrl(ticket.url))
    // 失败后允许重试
    request.catch(() => {
      if (externalUrl === request) externalUrl = null
    })
    externalUrl = request
  }
  return externalUrl
}

watch(
    () => [props.modelValue, props.target] as const,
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

.preview-hint {
  margin-bottom: 12px;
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

.preview-title {
  display: block;
  overflow: hidden;
  font-size: var(--el-dialog-title-font-size, 18px);
  line-height: var(--el-dialog-font-line-height, 24px);
  color: var(--el-text-color-primary);
  white-space: nowrap;
  text-overflow: ellipsis;
}

.preview-media {
  display: block;
  max-width: 100%;
  // 手机上 vh 按地址栏收起时的高度算，地址栏展开时会把底部按钮挤出屏幕；dvh 跟随实际可视高度
  max-height: 70vh;
  max-height: 70dvh;
  margin: 0 auto;
  background: #000;
  object-fit: contain;
}

img.preview-media {
  background: transparent;
  cursor: zoom-in;
}

.preview-caption {
  margin: 8px 0 0;
  font-size: 12px;
  color: var(--el-text-color-secondary);
  text-align: center;
}

.preview-audio {
  width: 100%;
}

.preview-pdf {
  width: 100%;
  height: 75vh;
  height: 75dvh;
  border: 0;
}
</style>

<style lang="scss">
// 弹窗 teleport 到 body，scoped 样式够不到 el-dialog 自身的结构
.file-preview-dialog.is-fullscreen {
  display: flex;
  flex-direction: column;

  .el-dialog__body {
    flex: 1;
    min-height: 0;
    overflow: auto;
  }

  // 全面屏底部小黑条（需 viewport-fit=cover 时才有非 0 值）
  .el-dialog__footer {
    padding-bottom: calc(var(--el-dialog-padding-primary, 16px) + env(safe-area-inset-bottom, 0px));
  }
}
</style>
