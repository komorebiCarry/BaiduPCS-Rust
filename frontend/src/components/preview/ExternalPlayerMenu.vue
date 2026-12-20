<template>
  <div class="external-player">
    <div class="external-player__buttons">
      <span class="external-player__label">外部播放器：</span>
      <el-button size="small" :loading="loading" @click="copyUrl">复制流地址</el-button>
      <el-button
          v-for="player in players"
          :key="player.key"
          size="small"
          :loading="loading"
          @click="launch(player)"
      >
        {{ player.label }}
      </el-button>
    </div>
    <el-input
        v-if="absUrl"
        :model-value="absUrl"
        readonly
        size="small"
        class="external-player__url"
        @focus="($event.target as HTMLInputElement).select()"
    />
    <p class="external-player__hint">
      链接 6 小时内有效，拿到链接的人都能访问该文件，请勿分享。播放器没有反应时，复制地址后在播放器的「打开网络串流 / URL」中粘贴。
    </p>
  </div>
</template>

<script setup lang="ts">
import { ref } from 'vue'
import { ElMessage } from 'element-plus'
import { externalPlayersFor, type ExternalPlayer, type MediaKind } from '@/utils/externalPlayers'

const props = defineProps<{
  /** 签发外部播放器票据并返回完整流地址（由父组件缓存，同一次预览只签发一次） */
  getUrl: () => Promise<string>
  /** 决定 Android intent 的 MIME 类型（video/* 或 audio/*） */
  mediaKind: MediaKind
}>()

const players = externalPlayersFor(typeof navigator === 'undefined' ? '' : navigator.userAgent)
const loading = ref(false)
const absUrl = ref('')

async function resolveUrl(): Promise<string | null> {
  loading.value = true
  try {
    absUrl.value = await props.getUrl()
    return absUrl.value
  } catch {
    // 错误提示已由 API 客户端统一弹出
    return null
  } finally {
    loading.value = false
  }
}

async function copyUrl() {
  const url = await resolveUrl()
  if (!url) return
  try {
    // 非 https 的局域网地址下 clipboard 不可用，退回到下方输入框手动复制
    await navigator.clipboard.writeText(url)
    ElMessage.success('流地址已复制')
  } catch {
    ElMessage.warning('无法写入剪贴板，请在下方输入框中手动复制')
  }
}

async function launch(player: ExternalPlayer) {
  const url = await resolveUrl()
  if (url) window.location.href = player.build(url, props.mediaKind)
}
</script>

<style scoped lang="scss">
.external-player {
  text-align: left;
}

.external-player__buttons {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;

  .el-button + .el-button {
    margin-left: 0;
  }
}

.external-player__label {
  font-size: 13px;
  color: var(--el-text-color-regular);
}

.external-player__url {
  margin-top: 8px;
}

.external-player__hint {
  margin: 8px 0 0;
  font-size: 12px;
  line-height: 1.5;
  color: var(--el-text-color-secondary);
}
</style>
