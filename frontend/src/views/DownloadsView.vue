<template>
  <div class="downloads-container" :class="{ 'is-mobile': isMobile }">
    <!-- 顶部工具栏 -->
    <div class="toolbar">
      <!-- 手机端：账号筛选独占一行 -->
      <div v-if="isMobile && authStore.hasMultipleAccounts" class="toolbar-account-row">
        <AccountFilter
            v-model="ownerFilter"
            :counts="ownerFilterCounts"
            block
            class="account-filter-slot"
        />
      </div>
      <div class="header-left">
        <h2 v-if="!isMobile">下载管理</h2>
        <el-tag :type="activeCountType" size="large">
          {{ activeCount }} 个任务进行中
        </el-tag>
        <!-- 多账号过滤器 -->
        <AccountFilter
            v-if="authStore.hasMultipleAccounts && !isMobile"
            v-model="ownerFilter"
            :counts="ownerFilterCounts"
            size="large"
            class="account-filter-slot"
        />
      </div>
      <div class="header-right">
        <!-- 手机端：排序收进一个下拉（字段 + 升降序），避免挤出屏幕 -->
        <el-dropdown v-if="isMobile" trigger="click" @command="handleSortCommand">
          <el-button circle :aria-label="sortAriaLabel" :title="sortAriaLabel">
            <el-icon><SortUp v-if="sortOrder === 'asc'"/><SortDown v-else/></el-icon>
          </el-button>
          <template #dropdown>
            <el-dropdown-menu>
              <el-dropdown-item
                  v-for="opt in sortOptions"
                  :key="opt.value"
                  :command="`field:${opt.value}`"
                  :class="{ 'is-active': sortField === opt.value }"
              >
                <el-icon><Check v-if="sortField === opt.value"/></el-icon>
                {{ opt.label }}
              </el-dropdown-item>
              <el-dropdown-item command="order:asc" divided :class="{ 'is-active': sortOrder === 'asc' }">
                <el-icon><SortUp/></el-icon>
                升序
              </el-dropdown-item>
              <el-dropdown-item command="order:desc" :class="{ 'is-active': sortOrder === 'desc' }">
                <el-icon><SortDown/></el-icon>
                降序
              </el-dropdown-item>
            </el-dropdown-menu>
          </template>
        </el-dropdown>
        <!-- 排序控件 -->
        <div v-else class="sort-control">
          <el-select
              v-model="sortField"
              size="default"
              class="sort-select"
              :teleported="false"
          >
            <el-option
                v-for="opt in sortOptions"
                :key="opt.value"
                :label="opt.label"
                :value="opt.value"
            />
          </el-select>
          <el-button
              :title="sortOrder === 'asc' ? '升序' : '降序'"
              @click="toggleSortOrder"
          >
            <el-icon><SortUp v-if="sortOrder === 'asc'"/><SortDown v-else/></el-icon>
            <span v-if="!isMobile">{{ sortOrder === 'asc' ? '升序' : '降序' }}</span>
          </el-button>
        </div>
        <el-button @click="refreshTasks" :circle="isMobile" aria-label="刷新" :title="isMobile ? '刷新' : undefined">
          <el-icon><Refresh/></el-icon>
          <span v-if="!isMobile">刷新</span>
        </el-button>
        <el-dropdown @command="handleBatchCommand" trigger="click">
          <el-button v-if="isMobile" circle aria-label="批量操作" title="批量操作">
            <el-icon><MoreFilled/></el-icon>
          </el-button>
          <el-button v-else>
            批量操作
            <el-icon class="el-icon--right"><ArrowDown/></el-icon>
          </el-button>
          <template #dropdown>
            <el-dropdown-menu>
              <el-dropdown-item command="pause" :disabled="activeCount === 0">
                <el-icon><VideoPause/></el-icon>
                全部暂停 ({{ activeCount }})
              </el-dropdown-item>
              <el-dropdown-item command="resume" :disabled="pausedCount === 0">
                <el-icon><VideoPlay/></el-icon>
                全部继续 ({{ pausedCount }})
              </el-dropdown-item>
              <el-dropdown-item command="clearCompleted" :disabled="completedCount === 0" divided>
                <el-icon><Delete/></el-icon>
                清除已完成 ({{ completedCount }})
              </el-dropdown-item>
              <el-dropdown-item command="clearFailed" :disabled="failedCount === 0">
                <el-icon><Delete/></el-icon>
                清除失败 ({{ failedCount }})
              </el-dropdown-item>
            </el-dropdown-menu>
          </template>
        </el-dropdown>
      </div>
    </div>

    <!-- 状态筛选栏 -->
    <div class="status-filter-bar">
      <div class="status-filter-scroll">
        <el-radio-group v-model="statusFilter" size="default">
          <el-radio-button
              v-for="opt in statusFilterOptions"
              :key="opt.value"
              :value="opt.value"
          >
            {{ opt.label }}
            <span class="status-count">{{ statusFilterCounts[opt.value] }}</span>
          </el-radio-button>
        </el-radio-group>
      </div>
    </div>

    <!-- 下载任务列表 -->
    <div class="task-container">
      <el-empty
          v-if="!loading && displayedItems.length === 0"
          :description="(ownerFilter === null && statusFilter === 'all') ? '暂无下载任务' : '当前过滤条件下暂无下载任务'"
      />

      <div v-else class="task-list">
        <el-card
            v-for="item in displayedItems"
            :key="item.id"
            :data-task-id="item.id"
            class="task-card"
            :class="{
              'task-active': item.status === 'downloading' || item.status === 'scanning' || item.status === 'decrypting',
              'is-folder': item.type === 'folder',
              'task-highlighted': highlightIds.has(item.id ?? '')
            }"
            shadow="hover"
        >
          <!-- 任务信息 -->
          <div class="task-header">
            <div class="task-info">
              <div class="task-title">
                <el-icon :size="20" class="file-icon">
                  <Folder v-if="item.type === 'folder'"/>
                  <Document v-else/>
                </el-icon>
                <span class="filename">
                    {{ item.type === 'folder' ? item.name : getDisplayFilename(item) }}
                  </span>
                <el-tag
                    :type="item.type === 'folder' ? getFolderStatusType(item.status as FolderStatus) : getStatusType(item.status as TaskStatus)"
                    size="small"
                >
                  {{
                    item.type === 'folder' ? getFolderStatusText(item.status as FolderStatus) : getStatusText(item.status as TaskStatus)
                  }}
                </el-tag>
                <!-- 多账号 chip：只在多账号或非活跃任务上显示 -->
                <AccountBadge :owner-uid="item.owner_uid" size="small" class="task-account-badge" />
                <span v-if="item.type === 'folder' && item.status === 'scanning'" class="scanning-hint">
                    (已发现 {{ item.total_files }} 个文件)
                  </span>
                <!-- 加密文件标识 -->
                <el-tag v-if="item.is_encrypted" type="info" size="small">
                  <el-icon><Lock /></el-icon>
                  加密文件
                </el-tag>
              </div>
              <div class="task-path">
                {{ item.type === 'folder' ? item.remote_root : item.remote_path }}
              </div>
            </div>

            <!-- 操作按钮 -->
            <div class="task-actions">
              <!-- 🔥 新增：跳转到关联的转存任务 -->
              <el-button
                  v-if="item.transfer_task_id"
                  size="small"
                  type="info"
                  plain
                  @click="goToTransferTask(item.transfer_task_id)"
              >
                <el-icon>
                  <Share/>
                </el-icon>
                查看转存
              </el-button>
              <el-button
                  v-if="item.type === 'folder'"
                  size="small"
                  @click="showFolderDetail(item)"
              >
                <el-icon>
                  <List/>
                </el-icon>
                详情
              </el-button>
              <el-button
                  v-if="item.status === 'downloading' || item.status === 'scanning'"
                  size="small"
                  @click="handlePause(item)"
              >
                <el-icon>
                  <VideoPause/>
                </el-icon>
                暂停
              </el-button>
              <el-button
                  v-if="item.status === 'paused' || item.status === 'failed'"
                  size="small"
                  type="primary"
                  @click="handleResume(item)"
              >
                <el-icon>
                  <VideoPlay/>
                </el-icon>
                {{ item.status === 'failed' ? '重试' : '继续' }}
              </el-button>
              <el-button
                  v-if="item.status === 'completed'"
                  size="small"
                  type="success"
                  @click="openLocalFile(item.type === 'folder' ? (item.local_root || '') : (item.local_path || ''))"
              >
                <el-icon>
                  <FolderOpened/>
                </el-icon>
                打开文件夹
              </el-button>
              <el-button
                  size="small"
                  type="danger"
                  :disabled="deletingIds.has(item.id!)"
                  :loading="deletingIds.has(item.id!)"
                  @click="handleDelete(item)"
              >
                <el-icon>
                  <Delete/>
                </el-icon>
                {{ deletingIds.has(item.id!) ? '删除中...' : '删除' }}
              </el-button>
            </div>
          </div>

          <!-- 解密进度显示 -->
          <div v-if="item.status === 'decrypting'" class="decrypt-progress">
            <div class="decrypt-header">
              <el-icon class="decrypt-icon"><Unlock /></el-icon>
              <span>正在解密文件...</span>
            </div>
            <el-progress
                :percentage="item.decrypt_progress || 0"
                :stroke-width="6"
                status="warning"
            >
              <template #default="{ percentage }">
                <span class="progress-text">{{ percentage.toFixed(1) }}%</span>
              </template>
            </el-progress>
          </div>

          <!-- 进度条 -->
          <div class="task-progress" v-if="item.status !== 'decrypting'">
            <el-progress
                :percentage="Math.min(100, Math.max(0, ((item.downloaded_size || 0) + (item.skipped_size || 0)) / (item.total_size || 1) * 100))"
                :status="getProgressStatus(item.status!)"
                :stroke-width="8"
            >
              <template #default="{ percentage }">
                <span class="progress-text">{{ percentage.toFixed(1) }}%</span>
              </template>
            </el-progress>
          </div>

          <!-- 下载统计 -->
          <div class="task-stats">
            <!-- 文件夹特有统计 -->
            <div v-if="item.type === 'folder'" class="stat-item">
              <span class="stat-label">进度:</span>
              <span class="stat-value">
                {{ item.completed_files }}/{{ item.total_files }} 个文件
                <span v-if="(item.skipped_count ?? 0) > 0" class="skipped-hint">
                  (已跳过 {{ item.skipped_count }})
                </span>
              </span>
            </div>
            <div class="stat-item">
              <span class="stat-label">已下载:</span>
              <span class="stat-value">{{ formatFileSize(item.downloaded_size || 0) }}</span>
            </div>
            <!-- 跳过的文件不产生下载字节，只显示「已下载 0 B」会和 100% 的进度条自相矛盾 -->
            <div class="stat-item" v-if="(item.skipped_size ?? 0) > 0">
              <span class="stat-label">已跳过:</span>
              <span class="stat-value">{{ formatFileSize(item.skipped_size || 0) }}</span>
            </div>
            <div class="stat-item">
              <span class="stat-label">总大小:</span>
              <span class="stat-value">{{ formatFileSize(item.total_size || 0) }}</span>
            </div>
            <div class="stat-item" v-if="item.status === 'downloading' || item.status === 'scanning'">
              <span class="stat-label">速度:</span>
              <span class="stat-value speed">{{ formatSpeed(item.speed || 0) }}</span>
            </div>
            <div class="stat-item" v-if="item.status === 'downloading'">
              <span class="stat-label">剩余时间:</span>
              <span class="stat-value">{{ formatETA(itemETA(item)) }}</span>
            </div>
            <div class="stat-item" v-if="item.status === 'completed' && item.completed_at">
              <span class="stat-label">完成时间:</span>
              <span class="stat-value">{{ formatTimestamp(item.completed_at) }}</span>
            </div>
            <div class="stat-item" v-if="item.error">
              <span class="stat-label error">错误:</span>
              <span class="stat-value error">{{ item.error }}</span>
            </div>
          </div>
        </el-card>
      </div>
    </div>

    <!-- 文件夹详情弹窗 -->
    <el-dialog
        v-model="folderDetailDialog.visible"
        :title="`文件夹详情: ${folderDetailDialog.folderName}`"
        width="900px"
        top="5vh"
        @close="onFolderDetailClose"
    >
      <div class="folder-detail">
        <!-- 文件夹统计信息 -->
        <div class="folder-stats">
          <div class="stat-card">
            <div class="stat-label">总文件数</div>
            <div class="stat-value">{{ folderDetailDialog.totalFiles }}</div>
          </div>
          <div class="stat-card">
            <div class="stat-label">已完成</div>
            <div class="stat-value success">{{ folderDetailDialog.completedFiles }}</div>
          </div>
          <!-- 跳过策略命中的文件不会创建子任务，若不单独展示，用户会误以为队列卡住 -->
          <div class="stat-card" v-if="folderDetailDialog.skippedFiles > 0">
            <div class="stat-label">已跳过</div>
            <div class="stat-value warning">{{ folderDetailDialog.skippedFiles }}</div>
          </div>
          <div class="stat-card">
            <div class="stat-label">下载中</div>
            <div class="stat-value primary">{{ folderDetailDialog.downloadingFiles }}</div>
          </div>
          <div class="stat-card">
            <div class="stat-label">待处理</div>
            <div class="stat-value info">{{ folderDetailDialog.pendingFiles }}</div>
          </div>
          <div class="stat-card" v-if="folderDetailDialog.decryptingFiles > 0">
            <div class="stat-label">解密中</div>
            <div class="stat-value primary">{{ folderDetailDialog.decryptingFiles }}</div>
          </div>
          <div class="stat-card" v-if="folderDetailDialog.pausedFiles > 0">
            <div class="stat-label">已暂停</div>
            <div class="stat-value warning">{{ folderDetailDialog.pausedFiles }}</div>
          </div>
          <div class="stat-card" v-if="folderDetailDialog.failedFiles > 0">
            <div class="stat-label">失败</div>
            <div class="stat-value danger">{{ folderDetailDialog.failedFiles }}</div>
          </div>
        </div>

        <!-- 子任务列表 -->
        <div class="subtasks-container">
          <div class="subtasks-header">
            <span>子任务列表 ({{ folderDetailDialog.tasks.length }} 个)</span>
            <el-input
                v-model="folderDetailDialog.searchText"
                placeholder="搜索文件名"
                clearable
                style="width: 250px"
                size="small"
            >
              <template #prefix>
                <el-icon>
                  <Search/>
                </el-icon>
              </template>
            </el-input>
          </div>

          <!-- 命中「跳过」策略的文件不会创建子任务，列表天然为空。
               不加说明的话，用户看到的就是「已完成 + 进度 0% + 详情空白」，
               无从判断到底发生了什么（issue #141 用户反馈）。 -->
          <el-alert
              v-if="folderDetailDialog.tasks.length === 0 && folderDetailDialog.skippedFiles > 0"
              type="success"
              :closable="false"
              show-icon
              style="margin-bottom: 12px"
          >
            <template #title>
              本次共跳过 {{ folderDetailDialog.skippedFiles }} 个文件（本地已存在，符合「跳过」策略），
              无需创建下载任务，因此子任务列表为空。
            </template>
          </el-alert>

          <el-table
              :data="filteredSubtasks"
              stripe
              height="450"
              :default-sort="{ prop: 'status', order: 'ascending' }"
          >
            <el-table-column label="文件名" min-width="300" show-overflow-tooltip>
              <template #default="{ row }">
                <div class="file-name-cell">
                  <el-icon :size="16">
                    <Document/>
                  </el-icon>
                  <span>{{ getFileName(row) }}</span>
                </div>
              </template>
            </el-table-column>

            <el-table-column label="状态" width="100" sortable prop="status">
              <template #default="{ row }">
                <el-tag :type="getStatusType(row.status)" size="small">
                  {{ getStatusText(row.status) }}
                </el-tag>
              </template>
            </el-table-column>

            <el-table-column label="大小" width="120" sortable prop="total_size">
              <template #default="{ row }">
                {{ formatFileSize(row.total_size) }}
              </template>
            </el-table-column>

            <el-table-column label="进度" width="180">
              <template #default="{ row }">
                <el-progress
                    :percentage="Math.min(100, Math.max(0, (row.downloaded_size / (row.total_size || 1)) * 100))"
                    :status="getProgressStatus(row.status)"
                    :stroke-width="6"
                    :text-inside="false"
                    :show-text="true"
                >
                  <template #default="{ percentage }">
                    <span style="font-size: 12px">{{ percentage.toFixed(1) }}%</span>
                  </template>
                </el-progress>
              </template>
            </el-table-column>

            <el-table-column label="速度" width="120">
              <template #default="{ row }">
                <span v-if="row.status === 'downloading'" class="speed-text">
                  {{ formatSpeed(row.speed) }}
                </span>
                <span v-else class="placeholder-text">-</span>
              </template>
            </el-table-column>
          </el-table>
        </div>
      </div>

      <template #footer>
        <el-button @click="closeFolderDetail">关闭</el-button>
        <el-button type="primary" @click="refreshFolderDetail">
          <el-icon>
            <Refresh/>
          </el-icon>
          刷新
        </el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import {ref, computed, onMounted, onUnmounted, nextTick, h} from 'vue'
import {ElMessage, ElMessageBox} from 'element-plus'
import {
  getAllDownloadsMixed,
  getAllDownloads,
  getFolderSkippedFiles,
  pauseDownload,
  resumeDownload,
  deleteDownload,
  pauseFolderDownload,
  resumeFolderDownload,
  cancelFolderDownload,
  clearCompleted,
  clearFailed,
  batchPauseDownloads,
  batchResumeDownloads,
  calculateETA,
  calculateFolderETA,
  formatFileSize,
  formatSpeed,
  formatETA,
  getStatusText,
  getStatusType,
  getFolderStatusText,
  getFolderStatusType,
  type DownloadItemFromBackend,
  type DownloadTask,
  type TaskStatus,
  type FolderStatus,
} from '@/api/download'
import {
  Refresh,
  Document,
  Folder,
  VideoPause,
  VideoPlay,
  Delete,
  FolderOpened,
  List,
  Search,
  Share,
  Lock,
  Unlock,
  ArrowDown,
  SortUp,
  SortDown,
  Check,
  MoreFilled,
} from '@element-plus/icons-vue'
import {formatTimestamp} from '@/api/utils'
import {useRouter, useRoute} from 'vue-router'
import {getOpenFolderCapability, openLocalFolder} from '@/api/system'
import {useIsMobile} from '@/utils/responsive'
import {createAdaptivePoller} from '@/utils/backendHealth'
// 🔥 WebSocket 相关导入
import {getWebSocketClient, connectWebSocket, type ConnectionState} from '@/utils/websocket'
// 多账号集成
import {useAuthStore} from '@/stores/auth'
import AccountFilter from '@/components/AccountFilter.vue'
import AccountBadge from '@/components/AccountBadge.vue'

// 响应式检测
const isMobile = useIsMobile()
import type {DownloadEvent, FolderEvent} from '@/types/events'

// 多账号状态
const authStore = useAuthStore()
const ownerFilter = ref<number | null>(null)

// 排序控件状态
type SortField = 'created_at' | 'name' | 'size' | 'progress' | 'status' | 'speed'
const sortField = ref<SortField>('created_at')
const sortOrder = ref<'asc' | 'desc'>('desc')
const sortOptions: { label: string; value: SortField }[] = [
  { label: '创建时间', value: 'created_at' },
  { label: '名称', value: 'name' },
  { label: '大小', value: 'size' },
  { label: '进度', value: 'progress' },
  { label: '状态', value: 'status' },
  { label: '速度', value: 'speed' },
]
function toggleSortOrder() {
  sortOrder.value = sortOrder.value === 'asc' ? 'desc' : 'asc'
}
// 手机端排序下拉：`field:<字段>` 切换排序字段，`order:<asc|desc>` 切换方向
function handleSortCommand(command: string) {
  const [kind, value] = command.split(':')
  if (kind === 'field' && sortOptions.some(o => o.value === value)) {
    sortField.value = value as SortField
  } else if (kind === 'order' && (value === 'asc' || value === 'desc')) {
    sortOrder.value = value
  }
}
const sortAriaLabel = computed(() => {
  const label = sortOptions.find(o => o.value === sortField.value)?.label ?? ''
  return `排序：${label}，${sortOrder.value === 'asc' ? '升序' : '降序'}`
})

// 状态筛选控件
type StatusFilter = 'all' | 'active' | 'waiting' | 'completed' | 'failed'
const statusFilter = ref<StatusFilter>('all')
const statusFilterOptions: { label: string; value: StatusFilter }[] = [
  { label: '全部', value: 'all' },
  { label: '下载中', value: 'active' },
  { label: '等待中', value: 'waiting' },
  { label: '已完成', value: 'completed' },
  { label: '失败', value: 'failed' },
]
// 把细分状态归入筛选分组
function statusGroup(status?: string): Exclude<StatusFilter, 'all'> | 'other' {
  switch (status) {
    case 'downloading':
    case 'scanning':
    case 'decrypting':
      return 'active'
    case 'pending':
    case 'paused':
      return 'waiting'
    case 'completed':
      return 'completed'
    case 'failed':
      return 'failed'
    default:
      return 'other'
  }
}

// 路由
const router = useRouter()
const route = useRoute()

// 高亮的下载任务 ID 集合（从转存页跳转过来时使用）
const highlightIds = ref<Set<string>>(new Set())

// 状态
const loading = ref(false)
const downloadItems = ref<DownloadItemFromBackend[]>([])
const deletingIds = ref<Set<string>>(new Set()) // 正在删除的任务ID集合

// 文件夹详情弹窗
const folderDetailDialog = ref({
  visible: false,
  folderId: '',
  folderName: '',
  totalFiles: 0,
  completedFiles: 0,
  skippedFiles: 0,
  downloadingFiles: 0,
  pendingFiles: 0,
  failedFiles: 0,
  pausedFiles: 0,
  decryptingFiles: 0,
  tasks: [] as DownloadTask[],
  searchText: '',
})

// 自适应轮询器：WS 未连接时兜底刷新；后端断开后阶梯式退避重连，避免高频刷屏
const refreshPoller = createAdaptivePoller(() => { refreshTasks() }, { baseDelayMs: 1000, maxDelayMs: 30000 })
// 文件夹详情弹窗刷新定时器
let folderDetailTimer: number | null = null
// 🔥 refreshFolderDetail 请求序号 + 最后应用序号，用于丢弃乱序旧响应
let folderDetailRequestSeq = 0      // 每次调用递增
let folderDetailAppliedSeq = 0      // 最后成功应用的序号
// 🔥 记录每个子任务最后被 WS 事件更新的时间戳，用于轮询合并时保护新鲜数据
const folderDetailTaskWsTime = new Map<string, number>()
// 🔥 记录 WS 删除事件的时间戳，防止旧轮询响应把已删除任务带回来
const folderDetailTaskDeletedAt = new Map<string, number>()
// 🔥 主列表 WS 事件时间戳，用于 refreshTasks 合并时保护新鲜数据
const mainListWsTime = new Map<string, number>()
const mainListDeletedAt = new Map<string, number>()
// 🔥 WebSocket 事件订阅清理函数
let unsubscribeDownload: (() => void) | null = null
let unsubscribeFolder: (() => void) | null = null
let unsubscribeConnectionState: (() => void) | null = null
// 🔥 WebSocket 连接状态
const wsConnected = ref(false)
// 🔥 是否已成功加载过一次任务列表，用于初始加载失败时保持重试
let initialLoadDone = false

// 是否有活跃任务（需要实时刷新）
const hasActiveTasks = computed(() => {
  return downloadItems.value.some(item => {
    const status = item.status
    return status === 'downloading' || status === 'scanning' || status === 'paused' || status === 'pending' || status === 'decrypting'
  })
})

// 排序时状态的排列优先级（进行中的排前面）
const STATUS_SORT_RANK: Record<string, number> = {
  downloading: 0,
  scanning: 1,
  decrypting: 2,
  pending: 3,
  paused: 4,
  failed: 5,
  completed: 6,
}

// 提取用于排序的名称
function sortName(item: DownloadItemFromBackend): string {
  if (item.type === 'folder') {
    return (item.name || getFilename(item.remote_root || item.local_root || '')).toLowerCase()
  }
  return getDisplayFilename(item).toLowerCase()
}

// 剩余时间（秒），null 表示无法估算
function itemETA(item: DownloadItemFromBackend): number | null {
  const sizes = {
    total_size: item.total_size || 0,
    downloaded_size: item.downloaded_size || 0,
  }
  if (item.type === 'folder') {
    return calculateFolderETA({
      ...sizes,
      skipped_size: item.skipped_size,
      scan_completed: item.scan_completed,
    }, item.speed || 0)
  }
  return calculateETA({...sizes, speed: item.speed || 0} as DownloadTask)
}

// 提取用于排序的进度（0-1）
function sortProgress(item: DownloadItemFromBackend): number {
  if (item.type === 'folder') {
    const total = item.total_files || 0
    if (total <= 0) return 0
    return (item.completed_files || 0) / total
  }
  const total = item.total_size || 0
  if (total <= 0) return 0
  return (item.downloaded_size || 0) / total
}

// 单个排序字段的比较值
function sortValue(item: DownloadItemFromBackend, field: SortField): number | string {
  switch (field) {
    case 'name':
      return sortName(item)
    case 'size':
      return item.total_size || 0
    case 'progress':
      return sortProgress(item)
    case 'speed':
      return item.speed || 0
    case 'status':
      return STATUS_SORT_RANK[item.status ?? ''] ?? 99
    case 'created_at':
    default:
      return item.created_at || 0
  }
}

// 仅按账号过滤后的列表（状态筛选与计数的基准）
const accountFilteredItems = computed(() => {
  if (ownerFilter.value === null) return downloadItems.value
  return downloadItems.value.filter((item) => item.owner_uid === ownerFilter.value)
})

// 各状态分组的数量（基于账号过滤后的列表）
const statusFilterCounts = computed<Record<StatusFilter, number>>(() => {
  const counts: Record<StatusFilter, number> = {
    all: 0, active: 0, waiting: 0, completed: 0, failed: 0,
  }
  for (const item of accountFilteredItems.value) {
    counts.all++
    const g = statusGroup(item.status)
    if (g !== 'other') counts[g]++
  }
  return counts
})

// 多账号 + 状态过滤后再排序的展示列表
const displayedItems = computed(() => {
  const base = accountFilteredItems.value
  const filtered = statusFilter.value === 'all'
      ? base
      : base.filter((item) => statusGroup(item.status) === statusFilter.value)

  const field = sortField.value
  const dir = sortOrder.value === 'asc' ? 1 : -1
  // 复制一份再排序，避免直接改动源数组
  return [...filtered].sort((a, b) => {
    const va = sortValue(a, field)
    const vb = sortValue(b, field)
    let cmp: number
    if (typeof va === 'string' && typeof vb === 'string') {
      cmp = va.localeCompare(vb, 'zh-Hans-CN')
    } else {
      cmp = (va as number) - (vb as number)
    }
    // 主排序值相等时用创建时间倒序作为稳定的次级排序
    if (cmp === 0 && field !== 'created_at') {
      cmp = ((b.created_at || 0) - (a.created_at || 0)) * dir
    }
    return cmp * dir
  })
})

// 每个账号的任务数
const ownerFilterCounts = computed(() => {
  const map: Record<number, number> = {}
  for (const item of downloadItems.value) {
    const uid = typeof item.owner_uid === 'number' ? item.owner_uid : null
    if (uid !== null) {
      map[uid] = (map[uid] || 0) + 1
    }
  }
  return map
})

// 计算属性
const activeCount = computed(() => {
  return downloadItems.value.filter(item =>
      item.status === 'downloading' || item.status === 'scanning' || item.status === 'decrypting'
  ).length
})

const completedCount = computed(() => {
  return accountFilteredItems.value.filter(item => item.status === 'completed').length
})

const failedCount = computed(() => {
  return accountFilteredItems.value.filter(item => item.status === 'failed').length
})

const pausedCount = computed(() => {
  return downloadItems.value.filter(item => item.status === 'paused').length
})

const activeCountType = computed(() => {
  if (activeCount.value === 0) return 'info'
  if (activeCount.value <= 3) return 'success'
  return 'warning'
})

// 过滤后的子任务（用于弹窗搜索）
const filteredSubtasks = computed(() => {
  const searchText = folderDetailDialog.value.searchText.toLowerCase().trim()
  if (!searchText) {
    return folderDetailDialog.value.tasks
  }
  return folderDetailDialog.value.tasks.filter((task) => {
    const filename = getFileName(task).toLowerCase()
    return filename.includes(searchText)
  })
})

// 获取文件名
function getFilename(path: string): string {
  const parts = path.replace(/\\/g, '/').split('/')
  return parts[parts.length - 1] || path
}

// 🔥 获取显示用的文件名（优先使用原始文件名）
function getDisplayFilename(item: DownloadItemFromBackend): string {
  // 优先使用原始文件名（加密文件解密后的名称）
  if (item.original_filename) {
    return item.original_filename
  }
  return getFilename(item.local_path || '')
}

// 获取文件名（用于子任务表格）
function getFileName(task: DownloadTask): string {
  return task.relative_path || getFilename(task.remote_path)
}

// 获取进度条状态
function getProgressStatus(status: TaskStatus | FolderStatus): 'success' | 'exception' | 'warning' | undefined {
  if (status === 'completed') return 'success'
  if (status === 'failed') return 'exception'
  if (status === 'paused') return 'warning'
  if (status === 'decrypting') return 'warning'
  return undefined
}

// 🔥 跳转到关联的转存任务
function goToTransferTask(transferTaskId: string) {
  router.push({
    name: 'Transfers',
    query: {highlight: transferTaskId}
  })
}

// 刷新任务列表
async function refreshTasks() {
  // 如果正在加载中，跳过本次请求，避免并发请求
  if (loading.value) {
    return
  }

  loading.value = true
  // 🔥 记录请求发出时间，用于合并时判断 WS 事件是否比本次请求更新
  const requestTime = Date.now()
  try {
    const apiItems = await getAllDownloadsMixed()

    // 🔥 合并而非替换：保护在 await 期间被 WS 事件更新/新增/删除过的条目
    const existingMap = new Map<string, DownloadItemFromBackend>(
        downloadItems.value.filter(item => item.id).map(item => [item.id!, item])
    )
    const apiIds = new Set(apiItems.filter(item => item.id).map(item => item.id!))
    const merged: DownloadItemFromBackend[] = []

    for (const apiItem of apiItems) {
      const itemId = apiItem.id
      if (!itemId) { merged.push(apiItem); continue }
      const deletedAt = mainListDeletedAt.get(itemId)
      if (deletedAt && deletedAt > requestTime) {
        continue // WS 在请求发出后删除了这个条目
      }
      const wsTime = mainListWsTime.get(itemId)
      if (wsTime && wsTime > requestTime && existingMap.has(itemId)) {
        merged.push(existingMap.get(itemId)!)
      } else {
        merged.push(apiItem)
      }
    }
    // 补充 WS 在 await 期间新增的条目
    for (const [id, existing] of existingMap) {
      if (!apiIds.has(id)) {
        const wsTime = mainListWsTime.get(id)
        if (wsTime && wsTime > requestTime) {
          merged.unshift(existing)
        }
      }
    }
    downloadItems.value = merged
    initialLoadDone = true
  } catch (error: any) {
    console.error('刷新任务列表失败:', error)
    // 🔥 不清空列表：保留现有数据，避免临时失败导致页面变空 + 轮询停止的死锁
  } finally {
    loading.value = false
    // 无论成功还是失败，都要检查并更新自动刷新状态
    updateAutoRefresh()
  }
}

// 更新自动刷新状态
function updateAutoRefresh() {
  // 🔥 如果 WebSocket 已连接，不使用轮询（由 WebSocket 推送更新）
  if (wsConnected.value) {
    if (refreshPoller.isRunning()) {
      console.log('[DownloadsView] WebSocket 已连接，停止轮询')
      refreshPoller.stop()
    }
    return
  }

  // 🔥 WebSocket 未连接时，回退到轮询模式
  // 有活跃任务 或 初始加载尚未成功时，启动或保持定时刷新
  if (hasActiveTasks.value || !initialLoadDone) {
    if (!refreshPoller.isRunning()) {
      console.log('[DownloadsView] WebSocket 未连接，启动轮询模式，活跃任务数:', activeCount.value)
      refreshPoller.start()
    }
  } else {
    // 没有活跃任务时，停止定时刷新
    if (refreshPoller.isRunning()) {
      console.log('[DownloadsView] 停止轮询，当前任务数:', downloadItems.value.length)
      refreshPoller.stop()
    }
  }
}

// 暂停任务（文件或文件夹）
async function handlePause(item: DownloadItemFromBackend) {
  try {
    if (item.type === 'folder') {
      await pauseFolderDownload(item.id!)
    } else {
      await pauseDownload(item.id!)
    }
    ElMessage.success('任务已暂停')
    refreshTasks()
  } catch (error: any) {
    console.error('暂停任务失败:', error)
  }
}

// 恢复任务（文件或文件夹）
async function handleResume(item: DownloadItemFromBackend) {
  try {
    if (item.type === 'folder') {
      await resumeFolderDownload(item.id!)
    } else {
      await resumeDownload(item.id!)
    }
    ElMessage.success('任务已继续')
    refreshTasks()
  } catch (error: any) {
    console.error('恢复任务失败:', error)
  }
}

// 删除任务（文件或文件夹）
async function handleDelete(item: DownloadItemFromBackend) {
  const status = item.status!
  const hasLocalFile = status === 'completed' || status === 'paused' || status === 'downloading'

  try {
    let deleteFiles = false

    if (hasLocalFile) {
      // 询问用户是否删除本地文件
      const action = await ElMessageBox.confirm(
          '是否同时删除本地已下载的文件？',
          '删除确认',
          {
            confirmButtonText: '删除文件',
            cancelButtonText: '仅删除任务',
            distinguishCancelAndClose: true,
            type: 'warning',
          }
      ).catch((action: string) => action)

      if (action === 'close') {
        return // 用户关闭对话框，取消操作
      }
      deleteFiles = action === 'confirm'
    } else {
      // 没有本地文件，直接确认删除任务
      await ElMessageBox.confirm(
          '确定要删除此任务吗？',
          '删除确认',
          {
            confirmButtonText: '确定',
            cancelButtonText: '取消',
            type: 'warning',
          }
      )
    }

    // 标记为正在删除
    deletingIds.value.add(item.id!)

    // 文件夹删除需要显示加载提示（因为需要等待所有分片停止）
    let loadingInstance: any = null
    if (item.type === 'folder') {
      loadingInstance = ElMessage({
        message: '正在安全停止所有下载任务，请稍候...',
        type: 'info',
        duration: 0, // 不自动关闭
        showClose: false,
      })
    }

    try {
      if (item.type === 'folder') {
        await cancelFolderDownload(item.id!, deleteFiles)
      } else {
        await deleteDownload(item.id!, deleteFiles)
      }

      ElMessage.success(deleteFiles ? '任务和文件已删除' : '任务已删除')
    } finally {
      // 关闭加载提示
      if (loadingInstance) {
        loadingInstance.close()
      }
      // 移除删除状态
      deletingIds.value.delete(item.id!)
    }

    refreshTasks()
  } catch (error: any) {
    // 移除删除状态
    deletingIds.value.delete(item.id!)

    if (error !== 'cancel' && error !== 'close') {
      console.error('删除任务失败:', error)
      ElMessage.error('删除任务失败: ' + (error.message || error))
    }
  }
}

// 按列表中实际出现的归属账号逐个清除（后端 clear 接口按 owner_uid 严格过滤，
// 不带 uid 时只清活跃账号，跨账号聚合列表下会漏清其他账号的任务）
async function clearByOwners(status: 'completed' | 'failed', clearFn: (uid?: number) => Promise<number>) {
  const uids = new Set<number | undefined>()
  for (const item of accountFilteredItems.value) {
    if (item.status !== status) continue
    // 归属缺失的任务交给后端按活跃账号兜底
    uids.add(typeof item.owner_uid === 'number' && item.owner_uid > 0 ? item.owner_uid : undefined)
  }
  let count = 0
  let failed = 0
  for (const uid of uids) {
    try {
      count += await clearFn(uid)
    } catch (error) {
      failed++
      console.error(`清除任务失败 (uid=${uid ?? 'active'}):`, error)
    }
  }
  if (failed > 0) {
    ElMessage.warning(`已清除 ${count} 个任务，${failed} 个账号清除失败`)
  } else {
    ElMessage.success(`已清除 ${count} 个任务`)
  }
}

// 清除已完成
async function handleClearCompleted() {
  try {
    await ElMessageBox.confirm(
        `确定要清除所有已完成的任务吗？（共${completedCount.value}个）`,
        '批量清除',
        {
          confirmButtonText: '确定',
          cancelButtonText: '取消',
          type: 'warning',
        }
    )
    await clearByOwners('completed', clearCompleted)
    refreshTasks()
  } catch (error: any) {
    if (error !== 'cancel') {
      console.error('清除已完成任务失败:', error)
    }
  }
}

// 清除失败
async function handleClearFailed() {
  try {
    await ElMessageBox.confirm(
        `确定要清除所有失败的任务吗？（共${failedCount.value}个）`,
        '批量清除',
        {
          confirmButtonText: '确定',
          cancelButtonText: '取消',
          type: 'warning',
        }
    )
    await clearByOwners('failed', clearFailed)
    refreshTasks()
  } catch (error: any) {
    if (error !== 'cancel') {
      console.error('清除失败任务失败:', error)
    }
  }
}

// 批量操作命令分发
function handleBatchCommand(command: string) {
  switch (command) {
    case 'pause': handleBatchPause(); break
    case 'resume': handleBatchResume(); break
    case 'clearCompleted': handleClearCompleted(); break
    case 'clearFailed': handleClearFailed(); break
  }
}

// 全部暂停
async function handleBatchPause() {
  try {
    const res = await batchPauseDownloads({ all: true })
    ElMessage.success(`已暂停 ${res.success_count} 个任务`)
    refreshTasks()
  } catch (error: any) {
    console.error('批量暂停失败:', error)
  }
}

// 全部继续
async function handleBatchResume() {
  try {
    const res = await batchResumeDownloads({ all: true })
    ElMessage.success(`已恢复 ${res.success_count} 个任务`)
    refreshTasks()
  } catch (error: any) {
    console.error('批量恢复失败:', error)
  }
}

// 打开本地文件夹：后端运行在本机桌面系统、且浏览器在本机访问时直接唤起系统文件管理器
// （文件会被选中）；否则（Docker / 远程访问等）弹窗展示路径供复制
async function openLocalFile(path: string) {
  if (!path) {
    ElMessage.warning('未找到本地保存路径')
    return
  }
  const capability = await getOpenFolderCapability()
  if (capability.supported) {
    try {
      await openLocalFolder(path)
    } catch (error: any) {
      ElMessage.error(error?.message || '打开文件夹失败')
    }
    return
  }
  await showLocalPath(path, capability.reason)
}

async function showLocalPath(path: string, reason?: string) {
  try {
    await ElMessageBox.confirm(
        h('div', [
          h('div', {style: 'word-break: break-all'}, path),
          reason ? h('div', {style: 'margin-top: 8px; font-size: 12px; color: #909399'}, `无法直接打开：${reason}`) : null,
        ]),
        '文件位置',
        {confirmButtonText: '复制路径', cancelButtonText: '关闭', type: 'info'},
    )
  } catch {
    return
  }
  await copyText(path)
}

async function copyText(text: string) {
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text)
    } else {
      // 非安全上下文（局域网 http 访问）没有 Clipboard API，退回 execCommand
      const textarea = document.createElement('textarea')
      textarea.value = text
      textarea.style.position = 'fixed'
      textarea.style.opacity = '0'
      document.body.appendChild(textarea)
      textarea.select()
      const ok = document.execCommand('copy')
      document.body.removeChild(textarea)
      if (!ok) throw new Error('execCommand copy failed')
    }
    ElMessage.success('路径已复制')
  } catch {
    ElMessage.error('复制失败，请手动复制')
  }
}

// 显示文件夹详情弹窗
async function showFolderDetail(item: DownloadItemFromBackend) {
  if (!item.id) return

  // 🔥 先停止旧的定时器和取消旧订阅（此时 folderId 还是旧值）
  stopFolderDetailTimer()

  // 🔥 重置应用序号和 WS 时间戳，让上一个目录的在途异步请求失效
  folderDetailAppliedSeq = ++folderDetailRequestSeq
  folderDetailTaskWsTime.clear()
  folderDetailTaskDeletedAt.clear()

  // 设置新的文件夹信息
  folderDetailDialog.value.visible = true
  folderDetailDialog.value.folderId = item.id
  folderDetailDialog.value.folderName = item.name || '未知文件夹'
  folderDetailDialog.value.searchText = ''

  const wsClient = getWebSocketClient()

  // 🔥 订阅新文件夹子任务事件（保持主列表订阅，因为弹窗时主列表仍然可见）
  wsClient.subscribe([`download:${item.id}`])
  console.log('[DownloadsView] 订阅文件夹子任务:', item.id)

  await refreshFolderDetail()

  // 启动文件夹详情自动刷新定时器
  startFolderDetailTimer()
}

// 启动文件夹详情定时器
// 🔥 修复：即使 WebSocket 已连接，也要启用轮询（2秒一次）
// 用于修正子任务状态，因为借用位暂停时可能没有收到 WebSocket 消息
function startFolderDetailTimer() {
  // 🔥 只清理定时器，不取消订阅（订阅由 showFolderDetail 和 stopFolderDetailTimer 管理）
  if (folderDetailTimer) {
    clearInterval(folderDetailTimer)
    folderDetailTimer = null
  }

  // 🔥 启用轮询，3秒间隔，用于修正状态
  const interval = 2000
  console.log('[DownloadsView] 启动文件夹详情轮询，间隔:', interval, 'ms, wsConnected:', wsConnected.value)
  folderDetailTimer = window.setInterval(() => {
    if (folderDetailDialog.value.visible) {
      refreshFolderDetail()
    } else {
      stopFolderDetailTimer()
    }
  }, interval)
}

// 停止文件夹详情定时器
function stopFolderDetailTimer(alsoUnsubscribe = true) {
  if (folderDetailTimer) {
    clearInterval(folderDetailTimer)
    folderDetailTimer = null
  }

  // 🔥 取消文件夹子任务订阅
  const folderId = folderDetailDialog.value.folderId
  if (alsoUnsubscribe && folderId) {
    const wsClient = getWebSocketClient()
    wsClient.unsubscribe([`download:${folderId}`])
    console.log('[DownloadsView] 取消文件夹子任务订阅:', folderId)
  }
}

// 🔥 关闭文件夹详情弹窗（用户点击关闭按钮）
function closeFolderDetail() {
  folderDetailDialog.value.visible = false
}

// 🔥 文件夹详情弹窗关闭回调（清理资源）
function onFolderDetailClose() {
  // 停止定时器和取消子任务订阅
  stopFolderDetailTimer()

  // 🔥 清理弹窗数据（包括统计，防止下次打开其他目录时闪现旧数据）
  folderDetailDialog.value.folderId = ''
  folderDetailDialog.value.folderName = ''
  folderDetailDialog.value.tasks = []
  folderDetailDialog.value.totalFiles = 0
  folderDetailDialog.value.completedFiles = 0
  folderDetailDialog.value.skippedFiles = 0
  folderDetailDialog.value.downloadingFiles = 0
  folderDetailDialog.value.pendingFiles = 0
  folderDetailDialog.value.failedFiles = 0
  folderDetailDialog.value.pausedFiles = 0
  folderDetailDialog.value.decryptingFiles = 0
  folderDetailDialog.value.searchText = ''
  // 🔥 重置应用序号和 WS 时间戳，让任何在途的异步请求失效
  folderDetailAppliedSeq = ++folderDetailRequestSeq
  folderDetailTaskWsTime.clear()
  folderDetailTaskDeletedAt.clear()

  // 🔥 主列表订阅保持不变（主列表一直需要订阅）
}

// 刷新文件夹详情
async function refreshFolderDetail() {
  const folderId = folderDetailDialog.value.folderId
  if (!folderId) return

  // 🔥 每次调用分配唯一序号，await 后比较 appliedSeq 决定是否应用
  // 不会饥死：只有当更新的响应已经落地时才跳过，不是因为有更新的请求发出
  const mySeq = ++folderDetailRequestSeq
  // 🔥 记录请求发出时间，用于合并时判断 WS 事件是否比本次请求更新
  const requestTime = Date.now()

  try {
    // 获取所有任务，然后过滤出属于该文件夹的任务
    // 🔥 跳过的文件不会创建子任务，不在 /downloads/all 里，需单独取明细
    //    否则「全部跳过」的文件夹详情就是一片空白（issue #141 用户反馈）
    const [allTasks, skippedFiles] = await Promise.all([
      getAllDownloads(),
      getFolderSkippedFiles(folderId).catch(() => []),
    ])

    // 🔥 防止异步响应覆盖：
    // 1. 弹窗已关/已换目录 → folderId 或 visible 不匹配
    // 2. 同目录乱序 → 更新的响应已经应用（mySeq <= appliedSeq）
    if (!folderDetailDialog.value.visible || folderDetailDialog.value.folderId !== folderId) return
    if (mySeq <= folderDetailAppliedSeq) return
    folderDetailAppliedSeq = mySeq

    const apiFolderTasks = allTasks.filter((task) => task.group_id === folderId)

    // 🔥 合并而非替换：保护在 await 期间被 WS 事件更新/新增/删除过的子任务
    const existingMap = new Map(folderDetailDialog.value.tasks.map(t => [t.id, t]))
    const apiTaskIds = new Set(apiFolderTasks.map(t => t.id))
    const mergedTasks: DownloadTask[] = []

    // 遍历 API 任务：跳过 WS 已删除的，保护 WS 已更新的
    for (const apiTask of apiFolderTasks) {
      const deletedAt = folderDetailTaskDeletedAt.get(apiTask.id)
      if (deletedAt && deletedAt > requestTime) {
        // WS 在请求发出后删除了这个任务，不要带回来
        continue
      }
      const wsTime = folderDetailTaskWsTime.get(apiTask.id)
      if (wsTime && wsTime > requestTime && existingMap.has(apiTask.id)) {
        // WS 事件在请求发出后更新过这个任务，保留现有的新鲜数据
        mergedTasks.push(existingMap.get(apiTask.id)!)
      } else {
        mergedTasks.push(apiTask)
      }
    }
    // 补充 WS 在 await 期间新增的任务（API 响应中不包含）
    for (const [id, existing] of existingMap) {
      if (!apiTaskIds.has(id)) {
        const wsTime = folderDetailTaskWsTime.get(id)
        if (wsTime && wsTime > requestTime) {
          mergedTasks.push(existing)
        }
      }
    }

    // 🔥 使用文件夹级别的 completed_files（后端维护的累计值）
    // 不从内存子任务重新计数，因为已完成的子任务会被移除
    const folderItem = downloadItems.value.find((i) => i.id === folderId && i.type === 'folder')
    const folderCompletedFiles = folderItem?.completed_files ?? 0
    const folderSkippedFiles = folderItem?.skipped_count ?? 0
    const folderTotalFiles = folderItem?.total_files ?? mergedTasks.length

    const downloadingFiles = mergedTasks.filter((t) => t.status === 'downloading').length
    const pendingFiles = mergedTasks.filter((t) => t.status === 'pending').length
    const failedFiles = mergedTasks.filter((t) => t.status === 'failed').length
    const pausedFiles = mergedTasks.filter((t) => t.status === 'paused').length
    const decryptingFiles = mergedTasks.filter((t) => t.status === 'decrypting').length
    // 未创建任务的文件数 = 总文件数 - 已完成(文件夹级累计值) - 非完成的内存子任务数
    // 注意：已完成子任务可能尚未从列表移除，要排除否则会被 completedFiles 和 tasks 同时计数
    // 跳过行是合成的展示行、不是真实任务，且其文件数已由 folderSkippedFiles 单独扣除，
    // 若计入 activeTaskCount 会让「待处理」被重复扣减
    const activeTaskCount = mergedTasks.filter(
        (t) => t.status !== 'completed' && t.status !== 'skipped',
    ).length
    // 跳过的文件已处理完且不会产生子任务，必须一并扣除，否则“待处理”会虚高
    const notCreatedYet = Math.max(
        0,
        folderTotalFiles - folderCompletedFiles - folderSkippedFiles - activeTaskCount,
    )

    // 🔥 把跳过的文件合成「跳过」状态的行并入列表，让用户看到具体跳过了哪些文件。
    //    合成 id 加 `skipped-` 前缀，避免与真实任务 id 冲突（这些行没有可操作性）。
    for (const sf of skippedFiles) {
      mergedTasks.push({
        id: `skipped-${folderId}-${sf.relative_path}`,
        fs_id: 0,
        remote_path: sf.relative_path,
        local_path: sf.relative_path,
        filename: sf.relative_path.split('/').pop() || sf.relative_path,
        total_size: sf.size,
        downloaded_size: sf.size,
        status: 'skipped',
        speed: 0,
        created_at: sf.skipped_at,
        group_id: folderId,
        relative_path: sf.relative_path,
      } as unknown as DownloadTask)
    }

    folderDetailDialog.value.tasks = mergedTasks
    folderDetailDialog.value.totalFiles = folderTotalFiles
    folderDetailDialog.value.completedFiles = folderCompletedFiles
    folderDetailDialog.value.skippedFiles = folderSkippedFiles
    folderDetailDialog.value.downloadingFiles = downloadingFiles
    folderDetailDialog.value.pendingFiles = pendingFiles + notCreatedYet
    folderDetailDialog.value.failedFiles = failedFiles
    folderDetailDialog.value.pausedFiles = pausedFiles
    folderDetailDialog.value.decryptingFiles = decryptingFiles
  } catch (error: any) {
    console.error('获取文件夹子任务失败:', error)
    ElMessage.error('获取文件夹子任务失败')
  }
}

// 🔥 处理下载事件
function handleDownloadEvent(event: DownloadEvent) {
  const taskId = event.task_id
  // 🔥 修复：放宽查找条件，只要 id 匹配且不是文件夹类型即可
  const index = downloadItems.value.findIndex(item => item.id === taskId && item.type !== 'folder')

  switch (event.event_type) {
    case 'skipped': {
      // 🔥 冲突策略命中"跳过"：不会创建子任务，只有这条事件能证明队列在推进。
      //    乐观递增文件夹的跳过计数，随后的 folder progress 事件会用后端权威值覆盖。
      if (!event.group_id) break
      const folderIdx = downloadItems.value.findIndex(
          (i) => i.id === event.group_id && i.type === 'folder',
      )
      if (folderIdx !== -1) {
        downloadItems.value[folderIdx].skipped_count =
            (downloadItems.value[folderIdx].skipped_count ?? 0) + 1
      }
      if (folderDetailDialog.value.visible && folderDetailDialog.value.folderId === event.group_id) {
        folderDetailDialog.value.skippedFiles += 1
        folderDetailDialog.value.pendingFiles = Math.max(0, folderDetailDialog.value.pendingFiles - 1)
      }
      break
    }
    case 'created':
      // 新任务创建，添加到列表
      // 🔥 有 group_id 的是文件夹子任务，不应出现在主列表（主列表只显示文件夹行）
      if (index === -1 && !event.group_id) {
        downloadItems.value.unshift({
          id: taskId,
          type: 'file',
          status: 'pending',
          remote_path: event.remote_path,
          local_path: event.local_path,
          total_size: event.total_size,
          downloaded_size: 0,
          speed: 0,
          group_id: event.group_id,
          original_filename: event.original_filename, // 🔥 保存原始文件名
          is_encrypted: !!event.original_filename, // 🔥 有原始文件名说明是加密文件
          // 🔥 透传 owner_uid
          // 后端 Created event 现在带正确 owner_uid（handler override 后再 emit），
          // 前端按 activeUid 过滤时若 item.owner_uid 缺失，会被错误地归到默认账号。
          owner_uid: event.owner_uid,
        } as DownloadItemFromBackend)
        mainListWsTime.set(taskId, Date.now())
      }
      // 🔥 如果是文件夹详情弹窗中的子任务，也添加到弹窗
      if (event.group_id && folderDetailDialog.value.visible && event.group_id === folderDetailDialog.value.folderId) {
        const detailIndex = folderDetailDialog.value.tasks.findIndex(t => t.id === taskId)
        if (detailIndex === -1) {
          folderDetailDialog.value.tasks.push({
            id: taskId,
            status: 'pending',
            remote_path: event.remote_path,
            local_path: event.local_path,
            total_size: event.total_size,
            downloaded_size: 0,
            speed: 0,
            group_id: event.group_id,
            owner_uid: event.owner_uid,
          } as DownloadTask)
          // 🔥 记录 WS 新增时间戳，合并时保护不被旧轮询丢弃
          folderDetailTaskWsTime.set(taskId, Date.now())
          updateFolderDetailStats()
        }
      }
      break

    case 'progress':
      // 更新进度
      if (index !== -1) {
        downloadItems.value[index].downloaded_size = event.downloaded_size
        downloadItems.value[index].total_size = event.total_size
        downloadItems.value[index].speed = event.speed
        // 🔥 owner_uid 自纠错
        // Created event 在某些路径下可能带 startup active uid（manager.owner_uid
        // 而非 effective_uid，因 handler override 在 emit 之后）；progress event
        // 在 override 之后发出，此时 task.owner_uid 已正确 → 用它纠正本地副本。
        if (typeof event.owner_uid === 'number' &&
            downloadItems.value[index].owner_uid !== event.owner_uid) {
          downloadItems.value[index].owner_uid = event.owner_uid
        }
        // 🔥 不更新状态，避免暂停后收到延迟进度事件导致状态回刷
        mainListWsTime.set(taskId, Date.now())
      }
      // 🔥 实时更新文件夹详情弹窗中的子任务进度
      if (folderDetailDialog.value.visible) {
        // 获取文件夹状态，如果文件夹是暂停状态，子任务也应该是暂停状态
        const folderItem = downloadItems.value.find(
            (i) => i.id === folderDetailDialog.value.folderId && i.type === 'folder'
        )
        const isFolderPaused = folderItem?.status === 'paused'

        updateFolderDetailTask(taskId, {
          downloaded_size: event.downloaded_size,
          total_size: event.total_size,
          speed: event.speed,
          // 🔥 如果文件夹是暂停状态，子任务也设为暂停；否则设为 downloading
          status: isFolderPaused ? 'paused' as TaskStatus : 'downloading' as TaskStatus,
        }, true)
      }
      break

    case 'decrypt_progress':
      // 🔥 解密进度更新
      if (index !== -1) {
        // 🔥 修复：如果任务已完成，忽略延迟到达的解密进度事件
        if (downloadItems.value[index].status === 'completed') {
          break
        }
        downloadItems.value[index].decrypt_progress = event.decrypt_progress
        downloadItems.value[index].status = 'decrypting'
        downloadItems.value[index].is_encrypted = true
        mainListWsTime.set(taskId, Date.now())
      }
      // 🔥 更新文件夹详情弹窗中的子任务解密进度
      updateFolderDetailTask(taskId, {
        decrypt_progress: event.decrypt_progress,
        status: 'decrypting' as TaskStatus,
        is_encrypted: true,
      }, true)
      break

    case 'decrypt_completed':
      // 🔥 解密完成
      if (index !== -1) {
        downloadItems.value[index].decrypt_progress = 100
        downloadItems.value[index].local_path = event.decrypted_path
        // 状态变更会由 status_changed 或 completed 事件处理
        mainListWsTime.set(taskId, Date.now())
      }
      // 🔥 更新文件夹详情弹窗中的子任务解密完成
      updateFolderDetailTask(taskId, {
        decrypt_progress: 100,
        local_path: event.decrypted_path,
      })
      break

    case 'status_changed':
      // 状态变更
      if (index !== -1) {
        downloadItems.value[index].status = event.new_status as TaskStatus
        if (event.new_status !== 'downloading') {
          downloadItems.value[index].speed = 0
        }
        // 🔥 退回等待队列时（pending + 携带 error），暴露退回原因便于排查
        if (event.new_status === 'pending' && event.error) {
          downloadItems.value[index].error = event.error
        } else if (event.new_status !== 'failed') {
          // 其他状态变更清空 error（避免遗留旧错误）
          downloadItems.value[index].error = undefined
        }
        mainListWsTime.set(taskId, Date.now())
      }
      // 🔥 更新文件夹详情弹窗中的子任务状态
      updateFolderDetailTask(taskId, {
        status: event.new_status as TaskStatus,
        ...(event.new_status === 'pending' && event.error
            ? { error: event.error }
            : event.new_status !== 'failed'
                ? { error: undefined }
                : {}),
      }, true)
      break

    case 'completed': {
      // 任务完成
      // 🔥 乐观递增文件夹的 completed_files，避免等待 folder progress 事件
      // 使用 event.group_id 而非主列表子任务行，因为子任务不再出现在主列表
      const groupId = event.group_id ?? (index !== -1 ? downloadItems.value[index].group_id : undefined)
      if (groupId) {
        const folderIdx = downloadItems.value.findIndex(i => i.id === groupId && i.type === 'folder')
        if (folderIdx !== -1) {
          downloadItems.value[folderIdx].completed_files = (downloadItems.value[folderIdx].completed_files ?? 0) + 1
          mainListWsTime.set(groupId, Date.now())
        }
      }
      // 🔥 进度事件带 200ms 节流，收尾那一帧多半被丢掉，进度条会停在最后一次采样上
      //    （小文件尤其明显，肉眼可见地卡在 86% 之类）。完成事件自带终值，这里统一采信。
      //    老后端不带该字段 → 回退到各行自己的 total_size。
      const finalSize = event.downloaded_size ?? event.total_size
      if (index !== -1) {
        downloadItems.value[index].status = 'completed'
        // WS 事件是毫秒，REST 列表是秒，统一按秒存
        downloadItems.value[index].completed_at = Math.floor(event.completed_at / 1000)
        downloadItems.value[index].downloaded_size = finalSize ?? downloadItems.value[index].total_size
        downloadItems.value[index].speed = 0
        // 🔥 如果是加密文件，完成时解密进度也应该是 100%
        if (downloadItems.value[index].is_encrypted) {
          downloadItems.value[index].decrypt_progress = 100
        }
        mainListWsTime.set(taskId, Date.now())
      }
      // 🔥 更新文件夹详情弹窗中的子任务完成状态（不设置 decrypt_progress，避免影响普通文件）
      //    这一行的进度条同样按 downloaded_size / total_size 现算，必须一并推到终值
      updateFolderDetailTask(
          taskId,
          {
            status: 'completed' as TaskStatus,
            speed: 0,
            ...(finalSize !== undefined ? {downloaded_size: finalSize} : {}),
          },
          true,
      )
      break
    }

    case 'failed':
      // 任务失败
      if (index !== -1) {
        downloadItems.value[index].status = 'failed'
        downloadItems.value[index].error = event.error
        downloadItems.value[index].speed = 0
        mainListWsTime.set(taskId, Date.now())
      }
      // 🔥 更新文件夹详情弹窗中的子任务失败状态
      updateFolderDetailTask(taskId, {status: 'failed' as TaskStatus, error: event.error, speed: 0}, true)
      break

    case 'paused':
      // 任务暂停
      if (index !== -1) {
        downloadItems.value[index].status = 'paused'
        downloadItems.value[index].speed = 0
        mainListWsTime.set(taskId, Date.now())
      }
      // 🔥 更新文件夹详情弹窗中的子任务暂停状态
      updateFolderDetailTask(taskId, {status: 'paused' as TaskStatus, speed: 0}, true)
      break

    case 'resumed':
      // 任务恢复
      if (index !== -1) {
        // 🔥 设为 downloading 而不是 pending，这样 UI 会显示速度和剩余时间
        // 后续的 progress 事件会更新实际的速度值
        downloadItems.value[index].status = 'downloading'
        mainListWsTime.set(taskId, Date.now())
      }
      // 🔥 更新文件夹详情弹窗中的子任务恢复状态
      updateFolderDetailTask(taskId, {status: 'downloading' as TaskStatus}, true)
      break

    case 'deleted':
      // 任务删除
      // 🔥 无论本地是否已有该行，都记录删除墓碑，防止在途的旧轮询把它带回来
      mainListDeletedAt.set(taskId, Date.now())
      if (index !== -1) {
        downloadItems.value.splice(index, 1)
      }
      // 🔥 从文件夹详情弹窗中删除子任务
      // 使用 event.group_id 判断归属，即使任务尚未出现在弹窗列表中也能记录墓碑
      if (folderDetailDialog.value.visible &&
          event.group_id && event.group_id === folderDetailDialog.value.folderId) {
        folderDetailTaskDeletedAt.set(taskId, Date.now())
        const detailIndex = folderDetailDialog.value.tasks.findIndex(t => t.id === taskId)
        if (detailIndex !== -1) {
          folderDetailDialog.value.tasks.splice(detailIndex, 1)
          updateFolderDetailStats()
        }
      }
      break
  }
}

// 🔥 更新文件夹详情弹窗中的子任务
function updateFolderDetailTask(taskId: string, updates: Partial<DownloadTask>, updateStats = false) {
  if (!folderDetailDialog.value.visible) return

  const detailIndex = folderDetailDialog.value.tasks.findIndex(t => t.id === taskId)
  if (detailIndex !== -1) {
    Object.assign(folderDetailDialog.value.tasks[detailIndex], updates)
    // 🔥 记录 WS 更新时间戳，轮询合并时保护比请求时刻更新的数据
    folderDetailTaskWsTime.set(taskId, Date.now())
    if (updateStats) {
      updateFolderDetailStats()
    }
  }
}

// 🔥 更新文件夹详情弹窗的统计数据
function updateFolderDetailStats() {
  if (!folderDetailDialog.value.visible) return

  const tasks = folderDetailDialog.value.tasks

  // 🔥 使用文件夹级别的 completed_files（后端维护的累计值）
  const folderItem = downloadItems.value.find(
      (i) => i.id === folderDetailDialog.value.folderId && i.type === 'folder'
  )
  const folderCompletedFiles = folderItem?.completed_files ?? 0
  const folderSkippedFiles = folderItem?.skipped_count ?? 0
  const folderTotalFiles = folderItem?.total_files ?? tasks.length

  const downloadingFiles = tasks.filter((t) => t.status === 'downloading').length
  const pendingFiles = tasks.filter((t) => t.status === 'pending').length
  const failedFiles = tasks.filter((t) => t.status === 'failed').length
  const pausedFiles = tasks.filter((t) => t.status === 'paused').length
  const decryptingFiles = tasks.filter((t) => t.status === 'decrypting').length
  // 注意：已完成子任务可能尚未从列表移除，要排除否则会被 completedFiles 和 tasks 同时计数
  // 跳过行是合成的展示行、不是真实任务，且其文件数已由 folderSkippedFiles 单独扣除，
  // 若计入 activeTaskCount 会让「待处理」被重复扣减
  const activeTaskCount = tasks.filter(
      (t) => t.status !== 'completed' && t.status !== 'skipped',
  ).length
  // 跳过的文件已处理完且不会产生子任务，必须一并扣除，否则“待处理”会虚高
  const notCreatedYet = Math.max(
      0,
      folderTotalFiles - folderCompletedFiles - folderSkippedFiles - activeTaskCount,
  )

  folderDetailDialog.value.completedFiles = folderCompletedFiles
  folderDetailDialog.value.skippedFiles = folderSkippedFiles
  folderDetailDialog.value.downloadingFiles = downloadingFiles
  folderDetailDialog.value.pendingFiles = pendingFiles + notCreatedYet
  folderDetailDialog.value.failedFiles = failedFiles
  folderDetailDialog.value.pausedFiles = pausedFiles
  folderDetailDialog.value.decryptingFiles = decryptingFiles
  folderDetailDialog.value.totalFiles = folderTotalFiles
}

// 🔥 处理文件夹事件
function handleFolderEvent(event: FolderEvent) {
  const folderId = event.folder_id
  const index = downloadItems.value.findIndex(item => item.id === folderId && item.type === 'folder')

  switch (event.event_type) {
    case 'created':
      // 新文件夹创建
      if (index === -1) {
        downloadItems.value.unshift({
          id: folderId,
          type: 'folder',
          status: 'scanning',
          name: event.name,
          remote_root: event.remote_root,
          local_root: event.local_root,
          total_files: 0,
          completed_files: 0,
          total_size: 0,
          downloaded_size: 0,
          speed: 0,
          // 🔥 透传文件夹 owner_uid
          // 后端 FolderEvent::Created 现在带 Some(owner_uid)，前端按 ownerFilter
          // 过滤时若 item.owner_uid 缺失会导致新建文件夹瞬间消失。
          owner_uid: event.owner_uid,
        } as DownloadItemFromBackend)
        mainListWsTime.set(folderId, Date.now())
      }
      break

    case 'progress':
      // 更新进度
      if (index !== -1) {
        const currentStatus = downloadItems.value[index].status
        if (currentStatus && ['paused', 'completed', 'failed', 'cancelled'].includes(currentStatus)) {
          break
        }
        downloadItems.value[index].downloaded_size = event.downloaded_size
        downloadItems.value[index].total_size = event.total_size
        // 🔥 只允许递增，防止延迟到达的旧 progress 回写子任务完成时的乐观 +1
        downloadItems.value[index].completed_files = Math.max(
            downloadItems.value[index].completed_files ?? 0, event.completed_files ?? 0
        )
        downloadItems.value[index].skipped_count = Math.max(
            downloadItems.value[index].skipped_count ?? 0, event.skipped_files ?? 0
        )
        downloadItems.value[index].skipped_size = Math.max(
            downloadItems.value[index].skipped_size ?? 0, event.skipped_size ?? 0
        )
        downloadItems.value[index].total_files = event.total_files
        downloadItems.value[index].speed = event.speed
        // 🔥 不更新状态，避免暂停后收到延迟进度事件导致状态回刷
        mainListWsTime.set(folderId, Date.now())
      }
      // 🔥 同步刷新详情弹窗统计（completed_files/total_files 可能已变）
      updateFolderDetailStats()
      break

    case 'status_changed':
      if (index !== -1) {
        downloadItems.value[index].status = event.new_status as FolderStatus
        if (event.new_status !== 'downloading') {
          downloadItems.value[index].speed = 0
        }
        mainListWsTime.set(folderId, Date.now())
      }
      break

    case 'scan_completed':
      if (index !== -1) {
        downloadItems.value[index].total_files = event.total_files
        downloadItems.value[index].total_size = event.total_size
        downloadItems.value[index].scan_completed = true
        downloadItems.value[index].status = 'downloading'
        mainListWsTime.set(folderId, Date.now())
      }
      // 🔥 同步刷新详情弹窗统计（total_files 已变）
      updateFolderDetailStats()
      break

    case 'completed':
      if (index !== -1) {
        downloadItems.value[index].status = 'completed'
        // WS 事件是毫秒，REST 列表是秒，统一按秒存
        downloadItems.value[index].completed_at = Math.floor(event.completed_at / 1000)
        downloadItems.value[index].speed = 0
        // 🔥 文件夹完成 = 所有子任务都成功，将 completed_files 推到终值
        // 防止乐观 +1 被跳过时头部统计少 1
        downloadItems.value[index].completed_files = downloadItems.value[index].total_files
        mainListWsTime.set(folderId, Date.now())
      }
      updateFolderDetailStats()
      break

    case 'failed':
      if (index !== -1) {
        downloadItems.value[index].status = 'failed'
        downloadItems.value[index].error = event.error
        downloadItems.value[index].speed = 0
        mainListWsTime.set(folderId, Date.now())
      }
      updateFolderDetailStats()
      break

    case 'paused':
      if (index !== -1) {
        downloadItems.value[index].status = 'paused'
        downloadItems.value[index].speed = 0
        mainListWsTime.set(folderId, Date.now())
      }
      break

    case 'resumed':
      // 🔥 不设置状态：后端先发 StatusChanged(已按 scan_completed 设为 scanning/downloading)再发 Resumed
      // StatusChanged 已经设置了正确状态，这里不再覆盖
      break

    case 'deleted':
      // 🔥 无论本地是否已有该行，都记录删除墓碑，防止在途的旧轮询把它带回来
      mainListDeletedAt.set(folderId, Date.now())
      if (index !== -1) {
        downloadItems.value.splice(index, 1)
      }
      break
  }
}

// 🔥 设置 WebSocket 订阅
function setupWebSocketSubscriptions() {
  const wsClient = getWebSocketClient()

  // 🔥 订阅服务端事件（下载管理页面只订阅普通文件和文件夹，不订阅子任务）
  wsClient.subscribe(['download:file', 'folder'])

  // 订阅下载事件（客户端回调）
  unsubscribeDownload = wsClient.onDownloadEvent(handleDownloadEvent)

  // 订阅文件夹事件（客户端回调）
  unsubscribeFolder = wsClient.onFolderEvent(handleFolderEvent)

  // 🔥 订阅连接状态变化
  unsubscribeConnectionState = wsClient.onConnectionStateChange((state: ConnectionState) => {
    const wasConnected = wsConnected.value
    wsConnected.value = state === 'connected'

    console.log('[DownloadsView] WebSocket 状态变化:', state, ', 是否连接:', wsConnected.value)

    // 🔥 任何状态变化都检查轮询策略（包括 connecting 状态）
    updateAutoRefresh()

    // 🔥 文件夹详情：连接时依赖推送，断开时启用兜底轮询
    if (wsConnected.value) {
      // 保留订阅，仅停止轮询
      stopFolderDetailTimer(false)
    } else if (folderDetailDialog.value.visible) {
      startFolderDetailTimer()
    }

    // 🔥 WebSocket 重新连接成功时，刷新一次获取最新数据
    if (!wasConnected && wsConnected.value) {
      refreshTasks()
    }
  })

  // 确保连接
  connectWebSocket()

  console.log('[DownloadsView] WebSocket 订阅已设置')
}

// 🔥 清理 WebSocket 订阅
function cleanupWebSocketSubscriptions() {
  const wsClient = getWebSocketClient()

  // 🔥 取消服务端订阅
  wsClient.unsubscribe(['download:file', 'folder'])

  if (unsubscribeDownload) {
    unsubscribeDownload()
    unsubscribeDownload = null
  }
  if (unsubscribeFolder) {
    unsubscribeFolder()
    unsubscribeFolder = null
  }
  if (unsubscribeConnectionState) {
    unsubscribeConnectionState()
    unsubscribeConnectionState = null
  }
  console.log('[DownloadsView] WebSocket 订阅已清理')
}

// 组件挂载时加载任务列表
onMounted(async () => {
  // 解析 highlight 参数（支持逗号分隔的多个 ID）
  // 文件夹下载 ID 带 "folder:" 前缀，需要去掉前缀才能匹配 item.id
  const highlightParam = route.query.highlight as string | undefined
  if (highlightParam) {
    highlightIds.value = new Set(
        highlightParam.split(',').filter(Boolean).map(id => id.replace(/^folder:/, ''))
    )
  }

  await refreshTasks()

  // 高亮任务加载完成后滚动到第一个高亮任务
  if (highlightIds.value.size > 0) {
    nextTick(() => {
      const firstId = [...highlightIds.value][0]
      const el = document.querySelector(`[data-task-id="${firstId}"]`)
      if (el) {
        el.scrollIntoView({ behavior: 'smooth', block: 'center' })
      }
      // 3 秒后清除高亮
      setTimeout(() => {
        highlightIds.value = new Set()
        // 清除 URL 中的 highlight 参数
        router.replace({ query: {} })
      }, 3000)
    })
  }

  // 🔥 设置 WebSocket 订阅
  setupWebSocketSubscriptions()
  // updateAutoRefresh 会在 refreshTasks 完成后根据任务状态自动启动定时器

  // 多账号 active 切换 → 强制重拉一次任务列表
  window.addEventListener('multi-account:active-changed', handleActiveChanged)
})

// 多账号切换处理器
function handleActiveChanged() {
  refreshTasks()
}

// 组件卸载时清除定时器
onUnmounted(() => {
  refreshPoller.stop()
  stopFolderDetailTimer()
  // 🔥 清理 WebSocket 订阅
  cleanupWebSocketSubscriptions()
  // 多账号事件清理
  window.removeEventListener('multi-account:active-changed', handleActiveChanged)
})
</script>

<style scoped lang="scss">
@use '@/styles/mobile-toolbar' as mt;

.skipped-hint {
  margin-left: 4px;
  color: var(--el-color-warning);
}
.downloads-container {
  width: 100%;
  height: 100%;
  display: flex;
  flex-direction: column;
  background: #f5f5f5;
}

.toolbar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  background: white;
  border-bottom: 1px solid #e0e0e0;
  padding: 16px 20px;

  .header-left {
    display: flex;
    align-items: center;
    gap: 20px;

    h2 {
      margin: 0;
      font-size: 18px;
      color: #333;
    }
  }

  .header-right {
    display: flex;
    align-items: center;
    gap: 10px;
  }

  .sort-control {
    display: flex;
    align-items: center;
    gap: 6px;

    .sort-select {
      width: 110px;
    }
  }
}

.status-filter-bar {
  background: white;
  border-bottom: 1px solid #e0e0e0;
  padding: 10px 20px;
  overflow-x: auto;
  white-space: nowrap;

  .status-count {
    display: inline-block;
    margin-left: 4px;
    padding: 0 5px;
    border-radius: 8px;
    font-size: 11px;
    line-height: 16px;
    background: rgba(0, 0, 0, 0.06);
    color: inherit;
  }
}

.task-container {
  flex: 1;
  padding: 20px;
  overflow: auto;
}

.task-list {
  display: flex;
  flex-direction: column;
  gap: 15px;
}

.task-card {
  transition: all 0.3s;

  &.task-active {
    border-color: #409eff;
    box-shadow: 0 2px 12px rgba(64, 158, 255, 0.2);
  }

  &.is-folder {
    border-left: 4px solid #67c23a;
  }

  &.task-highlighted {
    border-color: #e6a23c;
    box-shadow: 0 2px 16px rgba(230, 162, 60, 0.35);
    animation: highlight-fade 3s ease-out;
  }

  @keyframes highlight-fade {
    0% { box-shadow: 0 2px 16px rgba(230, 162, 60, 0.5); }
    70% { box-shadow: 0 2px 16px rgba(230, 162, 60, 0.35); }
    100% { box-shadow: none; border-color: transparent; }
  }

  &:hover {
    transform: translateY(-2px);
  }
}

.scanning-hint {
  color: #909399;
  font-size: 12px;
  margin-left: 8px;
}

.task-header {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  margin-bottom: 15px;
}

.task-info {
  flex: 1;
  min-width: 0;
}

.task-title {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 8px;

  .file-icon {
    flex-shrink: 0;
    color: #409eff;
  }

  .filename {
    font-size: 16px;
    font-weight: 500;
    color: #333;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
}

.task-path {
  font-size: 12px;
  color: #999;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  padding-left: 30px;
}

.task-actions {
  display: flex;
  gap: 8px;
  flex-shrink: 0;
  margin-left: 20px;
}

.task-progress {
  margin-bottom: 15px;

  .progress-text {
    font-size: 12px;
    font-weight: 500;
  }
}

.task-stats {
  display: flex;
  gap: 20px;
  flex-wrap: wrap;

  .stat-item {
    display: flex;
    align-items: center;
    gap: 6px;
    font-size: 13px;

    .stat-label {
      color: #666;

      &.error {
        color: #f56c6c;
      }
    }

    .stat-value {
      color: #333;
      font-weight: 500;

      &.speed {
        color: #67c23a;
        font-weight: 600;
      }

      &.error {
        color: #f56c6c;
      }
    }
  }
}

:deep(.el-progress__text) {
  font-size: 12px !important;
}

// =====================
// 解密进度样式
// =====================
.decrypt-progress {
  margin-bottom: 15px;
  padding: 10px;
  background: #fdf6ec;
  border-radius: 4px;

  .decrypt-header {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-bottom: 8px;
    color: #e6a23c;
    font-size: 13px;

    .decrypt-icon {
      animation: pulse 1.5s infinite;
    }
  }

  .progress-text {
    font-size: 12px;
    font-weight: 500;
  }
}

@keyframes pulse {
  0%, 100% { opacity: 1; }
  50% { opacity: 0.5; }
}

// 文件夹详情弹窗样式
.folder-detail {
  .folder-stats {
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 16px;
    margin-bottom: 20px;

    .stat-card {
      background: #f5f7fa;
      border-radius: 8px;
      padding: 16px;
      text-align: center;

      .stat-label {
        font-size: 12px;
        color: #909399;
        margin-bottom: 8px;
      }

      .stat-value {
        font-size: 24px;
        font-weight: 600;
        color: #303133;

        &.success {
          color: #67c23a;
        }

        &.primary {
          color: #409eff;
        }

        &.info {
          color: #909399;
        }

        &.warning {
          color: #e6a23c;
        }

        &.danger {
          color: #f56c6c;
        }
      }
    }
  }

  .subtasks-container {
    .subtasks-header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 12px;
      font-size: 14px;
      font-weight: 500;
      color: #606266;
    }

    .file-name-cell {
      display: flex;
      align-items: center;
      gap: 8px;
    }

    .speed-text {
      color: #67c23a;
      font-weight: 500;
    }

    .placeholder-text {
      color: #c0c4cc;
    }
  }
}

// =====================
// 移动端样式
// =====================
.is-mobile {
  .task-container {
    padding: 12px;
  }

  .task-list {
    gap: 10px;
  }

  .task-header {
    flex-direction: column;
    gap: 12px;
  }

  .task-actions {
    margin-left: 0;
    flex-wrap: wrap;
  }

  .task-title {
    flex-wrap: wrap;

    .filename {
      font-size: 14px;
      max-width: 100%;
    }
  }

  .task-path {
    padding-left: 0;
  }

  .task-stats {
    gap: 12px;

    .stat-item {
      font-size: 12px;
    }
  }
}

// 移动端对话框适配
@media (max-width: 767px) {
  :deep(.el-dialog) {
    width: 95% !important;
    margin: 3vh auto !important;
  }

  .folder-detail .folder-stats {
    grid-template-columns: repeat(2, 1fr);
  }
}

// 手机端工具栏 / 状态筛选：统一规则见 styles/_mobile-toolbar.scss（放在最后以覆盖上方桌面样式）
.downloads-container.is-mobile {
  @include mt.mobile-toolbar;
  @include mt.mobile-status-filter;
}
</style>
