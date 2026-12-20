<template>
  <div class="settings-container" :class="{ 'is-mobile': isMobile }">
    <el-container>
      <!-- 顶部标题 -->
      <el-header height="60px" class="header">
        <h2 v-if="!isMobile">系统设置</h2>
        <div class="header-actions">
          <template v-if="!isMobile">
            <el-button @click="handleReset" :loading="resetting">
              <el-icon><RefreshLeft /></el-icon>
              恢复推荐配置
            </el-button>
            <el-button type="primary" @click="handleSave" :loading="saving">
              <el-icon><Check /></el-icon>
              保存设置
            </el-button>
          </template>
          <template v-else>
            <el-button circle @click="handleReset" :loading="resetting">
              <el-icon><RefreshLeft /></el-icon>
            </el-button>
            <el-button type="primary" circle @click="handleSave" :loading="saving">
              <el-icon><Check /></el-icon>
            </el-button>
          </template>
        </div>
      </el-header>

      <!-- 设置内容 -->
      <el-main>
        <div class="settings-layout">
          <!-- 左侧锚点导航（仅桌面端） -->
          <nav v-if="!isMobile" class="settings-nav">
            <ul>
              <li
                  v-for="item in navItems"
                  :key="item.id"
                  :class="{ active: activeSection === item.id }"
                  @click="scrollToSection(item.id)"
              >
                <span class="nav-dot" :style="{ background: item.color }"></span>
                <span class="nav-label">{{ item.label }}</span>
              </li>
            </ul>
          </nav>

          <!-- 右侧内容区 -->
          <div class="settings-content" ref="contentRef">
            <el-skeleton :loading="loading" :rows="8" animated>
              <el-form
                  v-if="formData"
                  ref="formRef"
                  :model="formData"
                  :rules="rules"
                  label-width="140px"
                  label-position="left"
                  @submit.prevent
              >
                <!-- 账号管理 -->
                <div id="section-accounts">
                  <AccountManagementSection />
                </div>

                <!-- 多账号资源配额 -->
                <div id="section-budget" class="budget-section-wrap">
                  <BudgetPanel />
                </div>

                <!-- 服务器配置 -->
                <el-card id="section-server" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#409eff">
                        <Monitor />
                      </el-icon>
                      <span>服务器配置</span>
                    </div>
                  </template>

                  <el-form-item label="监听地址" prop="server.host">
                    <el-input
                        v-model="formData.server.host"
                        placeholder="例如: 127.0.0.1"
                        clearable
                    >
                      <template #prepend>
                        <el-icon><Connection /></el-icon>
                      </template>
                    </el-input>
                    <div class="form-tip">服务器监听的IP地址</div>
                  </el-form-item>

                  <el-form-item label="监听端口" prop="server.port">
                    <el-input-number
                        v-model="formData.server.port"
                        :min="1"
                        :max="65535"
                        :step="1"
                        controls-position="right"
                        style="width: 100%"
                    />
                    <div class="form-tip">服务器监听的端口号，修改后需要重启服务器</div>
                  </el-form-item>

                  <el-form-item
                      v-if="formData.persistence"
                      label="重启后自动继续"
                      prop="persistence.auto_resume_on_restart"
                  >
                    <el-switch
                        v-model="formData.persistence.auto_resume_on_restart"
                        :disabled="formData.persistence.auto_recover_tasks === false"
                    />
                    <div class="form-tip">
                      开启后，服务重启前未完成的下载、上传、文件夹下载任务会自动继续，
                      仍按并发数排队；手动暂停的任务保持暂停。自动备份与分享同步任务不受此开关影响
                    </div>
                  </el-form-item>
                </el-card>

                <!-- 界面偏好 -->
                <el-card id="section-ui" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#409eff">
                        <Operation />
                      </el-icon>
                      <span>界面偏好</span>
                    </div>
                  </template>

                  <el-form-item label="保留网盘目录">
                    <el-switch v-model="formData.ui!.remember_netdisk_path" />
                    <div class="form-tip">
                      开启后，从其他页面切回「网盘管理」时回到上次浏览的目录（按账号分别记忆，刷新页面后回到根目录）；
                      关闭则每次回到根目录
                    </div>
                  </el-form-item>

                  <el-form-item label="账号快捷切换条">
                    <el-switch v-model="formData.ui!.account_quick_bar" />
                    <div class="form-tip">
                      开启后，登录多个账号时在顶部栏横向列出所有账号，点击即可切换（原头像下拉菜单保留；手机端不显示）
                    </div>
                  </el-form-item>

                  <el-form-item label="高亮失效分享">
                    <el-switch v-model="formData.ui!.highlight_dead_shares" />
                    <div class="form-tip">
                      在「我的分享」里用浅红底标出文件已被删除的分享、浅黄底标出已过期的分享
                    </div>
                  </el-form-item>

                  <el-form-item label="失效分享只能取消">
                    <el-switch v-model="formData.ui!.disable_dead_share_actions" />
                    <div class="form-tip">
                      开启后，失效分享的「提取码」「复制」「有效期」按钮置灰，只保留「取消分享」
                    </div>
                  </el-form-item>
                </el-card>

                <!-- Web 访问认证设置 -->
                <div id="section-auth">
                  <AuthSettingsSection />
                </div>

                <!-- 下载配置 -->
                <el-card id="section-download" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#67c23a">
                        <Download />
                      </el-icon>
                      <span>下载配置</span>
                    </div>
                  </template>

                  <!-- VIP 等级信息 -->
                  <el-alert
                      v-if="recommended"
                      :title="`您的会员等级: ${recommended.vip_name}`"
                      type="info"
                      :closable="false"
                      style="margin-bottom: 20px"
                  >
                    <template #default>
                      <div class="vip-info">
                        <div class="vip-item">
                          <el-icon><User /></el-icon>
                          <span>推荐线程数: {{ recommended.recommended.threads }} 个</span>
                        </div>
                        <div class="vip-item">
                          <el-icon><Files /></el-icon>
                          <span>推荐分片大小: {{ recommended.recommended.chunk_size }} MB</span>
                        </div>
                        <div class="vip-item">
                          <el-icon><Download /></el-icon>
                          <span>最大同时下载: {{ recommended.recommended.max_tasks }} 个文件</span>
                        </div>
                      </div>
                    </template>
                  </el-alert>

                  <!-- 警告提示 -->
                  <el-alert
                      v-if="recommended && recommended.warnings && recommended.warnings.length > 0"
                      type="warning"
                      :closable="false"
                      style="margin-bottom: 20px"
                  >
                    <template #default>
                      <div v-for="(warning, index) in recommended.warnings" :key="index">
                        <div style="white-space: pre-wrap">{{ warning }}</div>
                      </div>
                    </template>
                  </el-alert>

                  <el-form-item label="下载目录" prop="download.download_dir">
                    <div class="input-with-button">
                      <el-input
                          v-model="formData.download.download_dir"
                          placeholder="请输入绝对路径，例如: /app/downloads 或 D:\Downloads"
                          clearable
                      >
                        <template #prepend>
                          <el-icon><Folder /></el-icon>
                        </template>
                      </el-input>
                      <el-button
                          type="primary"
                          @click="handleSelectDownloadDir"
                      >
                        <el-icon><FolderOpened /></el-icon>
                        <span v-if="!isMobile">浏览</span>
                      </el-button>
                    </div>
                    <div class="form-tip">
                      <div>文件下载的保存目录，必须使用绝对路径</div>
                      <div style="margin-top: 4px;">
                        Windows 示例: <code>D:\Downloads</code> 或 <code>C:\Users\YourName\Downloads</code><br/>
                        Linux/Docker 示例: <code>/app/downloads</code> 或 <code>/home/user/downloads</code>
                      </div>
                    </div>
                  </el-form-item>

                  <el-form-item label="下载时选择目录" prop="download.ask_each_time">
                    <el-switch
                        v-model="formData.download.ask_each_time"
                        active-text="每次询问"
                        inactive-text="使用默认"
                    />
                    <div class="form-tip">
                      开启后，每次下载都会弹出文件资源管理器让您选择保存位置；
                      关闭后将直接使用默认下载目录
                    </div>
                  </el-form-item>

                  <!--
                    线程数 / 同时下载数统一由上方「资源配额」面板按账号分配，
                    此处的全局滑块在任何模式下都不再直接生效，故隐藏，避免误导。
                  -->
                  <el-alert
                      type="info"
                      :closable="false"
                      show-icon
                      style="margin-bottom: 20px"
                  >
                    <template #title>
                      线程数与同时下载数由上方「资源配额」面板按账号设置（每账号实际配额），此处不再单独提供全局设置。
                    </template>
                  </el-alert>

                  <!-- 分片大小说明（自适应，不可配置） -->
                  <el-alert
                      title="智能分片大小"
                      type="success"
                      :closable="false"
                      style="margin-bottom: 20px"
                  >
                    <template #default>
                      <div style="line-height: 1.8">
                        系统会根据文件大小和您的VIP等级自动选择最优分片大小：<br/>
                        • 小文件（&lt;5MB）使用 256KB 分片<br/>
                        • 中等文件（5-10MB）使用 512KB 分片<br/>
                        • 中大型文件（10-500MB）使用 1MB-4MB 分片<br/>
                        • 大文件（≥500MB）使用 5MB 分片<br/>
                        • VIP限制：普通用户最高4MB，普通会员最高4MB，SVIP最高5MB<br/>
                        • 注意：百度网盘限制单个Range请求最大5MB，超过会返回403错误
                      </div>
                    </template>
                  </el-alert>

                  <el-form-item label="最大重试次数" prop="download.max_retries">
                    <el-input-number
                        v-model="formData.download.max_retries"
                        :min="0"
                        :max="10"
                        :step="1"
                        controls-position="right"
                        style="width: 100%"
                    />
                    <div class="form-tip">下载分片失败后的重试次数，0 表示不重试</div>
                  </el-form-item>
                </el-card>

                <!-- 上传配置 -->
                <el-card id="section-upload" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#e6a23c">
                        <Upload />
                      </el-icon>
                      <span>上传配置</span>
                    </div>
                  </template>

                  <!--
                    线程数 / 同时上传数统一由上方「资源配额」面板按账号分配，
                    此处的全局滑块在任何模式下都不再直接生效，故隐藏，避免误导。
                  -->
                  <el-alert
                      type="info"
                      :closable="false"
                      show-icon
                      style="margin-bottom: 20px"
                  >
                    <template #title>
                      线程数与同时上传数由上方「资源配额」面板按账号设置（每账号实际配额），此处不再单独提供全局设置。
                    </template>
                  </el-alert>

                  <el-form-item label="最大重试次数" prop="upload.max_retries">
                    <el-input-number
                        v-model="formData.upload.max_retries"
                        :min="0"
                        :max="10"
                        :step="1"
                        controls-position="right"
                        style="width: 100%"
                    />
                    <div class="form-tip">上传分片失败后的重试次数，0 表示不重试</div>
                  </el-form-item>

                  <el-form-item label="跳过隐藏文件" prop="upload.skip_hidden_files">
                    <el-switch
                        v-model="formData.upload.skip_hidden_files"
                        active-text="跳过"
                        inactive-text="不跳过"
                    />
                    <div class="form-tip">
                      上传文件夹时是否跳过以"."开头的隐藏文件/文件夹（如 .git、.DS_Store 等）
                    </div>
                  </el-form-item>

                  <el-form-item label="跳过秒传" prop="upload.skip_rapid_upload">
                    <el-switch
                        v-model="formData.upload.skip_rapid_upload"
                        active-text="默认跳过"
                        inactive-text="先尝试秒传"
                    />
                    <div class="form-tip">
                      同 BaiduPCS-Go v4.0.0 的 <code>--norapid</code>：开启后上传不再整文件计算 MD5、不尝试秒传，直接分片上传（合并时使用服务器返回的分片校验值）。
                      适合上传网盘里肯定没有的新文件（如自己打包的压缩包），可省去读取整个文件的时间；但相同文件也会重新完整上传。
                      上传对话框中可对单次上传单独开关；自动备份等未单独指定的上传跟随此设置，修改后对之后开始的任务生效。
                    </div>
                  </el-form-item>

                  <!-- 分片大小说明（自适应，不可配置） -->
                  <el-alert
                      title="智能分片大小（自动适配）"
                      type="success"
                      :closable="false"
                  >
                    <template #default>
                      <div style="line-height: 1.8">
                        系统会根据文件大小和您的VIP等级自动选择最优分片大小：<br/>
                        • 普通用户：固定 4MB 分片<br/>
                        • 普通会员：智能选择 4-16MB 分片<br/>
                        • 超级会员：智能选择 4-32MB 分片<br/>
                        <br/>
                        <strong>⚠️ 重要说明：</strong><br/>
                        • 上传时的实际分片大小（4-32MB）用于提升传输效率<br/>
                      </div>
                    </template>
                  </el-alert>
                </el-card>

                <!-- 冲突策略配置 -->
                <el-card id="section-conflict" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#f56c6c">
                        <Warning />
                      </el-icon>
                      <span>冲突策略配置</span>
                    </div>
                  </template>

                  <el-alert
                      title="关于冲突策略"
                      type="info"
                      :closable="false"
                      style="margin-bottom: 20px"
                  >
                    <template #default>
                      <div style="line-height: 1.8">
                        当上传/下载的文件路径已存在时，系统将按照您选择的策略处理冲突。<br/>
                        这里配置的是默认策略，您也可以在每次操作时单独选择。
                      </div>
                    </template>
                  </el-alert>

                  <el-form-item label="上传默认策略">
                    <el-select
                        v-model="formData!.conflict_strategy!.default_upload_strategy"
                        placeholder="请选择上传冲突策略"
                        style="width: 100%"
                    >
                      <el-option value="smart_dedup" label="智能去重">
                        <div class="strategy-option">
                          <span>智能去重</span>
                          <el-tooltip content="比较文件内容，相同则秒传，不同则自动重命名" placement="right">
                            <el-icon class="info-icon"><InfoFilled /></el-icon>
                          </el-tooltip>
                        </div>
                      </el-option>
                      <el-option value="auto_rename" label="自动重命名">
                        <div class="strategy-option">
                          <span>自动重命名</span>
                          <el-tooltip content="如果远程路径已存在文件则自动生成新文件名" placement="right">
                            <el-icon class="info-icon"><InfoFilled /></el-icon>
                          </el-tooltip>
                        </div>
                      </el-option>
                      <el-option value="overwrite" label="覆盖">
                        <div class="strategy-option">
                          <span>覆盖</span>
                          <el-tooltip content="直接覆盖远程已存在的文件（危险操作）" placement="right">
                            <el-icon class="info-icon"><InfoFilled /></el-icon>
                          </el-tooltip>
                        </div>
                      </el-option>
                    </el-select>
                    <div class="form-tip">
                      上传文件时的默认冲突处理策略（推荐：智能去重）
                    </div>
                  </el-form-item>

                  <el-form-item label="下载默认策略">
                    <el-select
                        v-model="formData!.conflict_strategy!.default_download_strategy"
                        placeholder="请选择下载冲突策略"
                        style="width: 100%"
                    >
                      <el-option value="overwrite" label="覆盖">
                        <div class="strategy-option">
                          <span>覆盖</span>
                          <el-tooltip content="如果本地文件已存在则覆盖" placement="right">
                            <el-icon class="info-icon"><InfoFilled /></el-icon>
                          </el-tooltip>
                        </div>
                      </el-option>
                      <el-option value="skip" label="跳过">
                        <div class="strategy-option">
                          <span>跳过</span>
                          <el-tooltip content="如果本地文件已存在则跳过下载" placement="right">
                            <el-icon class="info-icon"><InfoFilled /></el-icon>
                          </el-tooltip>
                        </div>
                      </el-option>
                      <el-option value="auto_rename" label="自动重命名">
                        <div class="strategy-option">
                          <span>自动重命名</span>
                          <el-tooltip content="如果本地文件已存在则自动生成新文件名" placement="right">
                            <el-icon class="info-icon"><InfoFilled /></el-icon>
                          </el-tooltip>
                        </div>
                      </el-option>
                    </el-select>
                    <div class="form-tip">
                      下载文件时的默认冲突处理策略（推荐：覆盖）
                    </div>
                  </el-form-item>
                </el-card>

                <!-- 转存配置 -->
                <el-card id="section-transfer" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#909399">
                        <Share />
                      </el-icon>
                      <span>转存配置</span>
                    </div>
                  </template>

                  <el-form-item label="默认行为">
                    <el-radio-group v-model="transferBehavior">
                      <el-radio value="transfer_only">仅转存到网盘</el-radio>
                      <el-radio value="transfer_and_download">转存后自动下载</el-radio>
                    </el-radio-group>
                    <div class="form-tip">
                      选择"转存后自动下载"时，会根据下载配置决定是否弹出文件选择器
                    </div>
                  </el-form-item>

                  <el-form-item label="网盘临时目录">
                    <el-button :loading="cleaningTempDirs" @click="openTempCleanupDialog">
                      清理残留临时目录
                    </el-button>
                    <div class="form-tip">
                      分享直下 / 分享同步（仅同步到本地）会先把文件转存到网盘临时目录再下载，任务中断时可能留下残留、占用网盘空间。
                      只清理当前账号网盘中没有任务在用的目录。
                    </div>
                  </el-form-item>
                </el-card>

                <!-- 分享同步 -->
                <el-card id="section-sharesync" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#67c23a">
                        <Connection />
                      </el-icon>
                      <span>分享同步</span>
                    </div>
                  </template>

                  <el-form-item label="排除规则常用词表">
                    <div class="preset-rules-editor">
                      <div class="preset-rules-kind-row">
                        <el-radio-group v-model="presetKind" size="small" aria-label="常用规则类型">
                          <el-radio-button value="glob">通配符</el-radio-button>
                          <el-radio-button value="regex" :disabled="!regexRuleSupported">正则表达式</el-radio-button>
                        </el-radio-group>
                        <span
                            v-if="!regexRuleSupported && regexRuleReady"
                            class="preset-rules-empty"
                        >当前后端仅支持通配符</span>
                      </div>
                      <div class="preset-rules-tags">
                        <el-tag
                            v-for="(p, i) in activePresetRules"
                            :key="presetKind + p + i"
                            closable
                            :type="presetKind === 'regex' ? 'warning' : 'info'"
                            style="margin: 2px 4px 2px 0"
                            @close="removePresetRule(i)"
                        ><span v-if="presetKind === 'regex'" class="rule-kind">正则</span>{{ p }}</el-tag>
                        <span
                            v-if="activePresetRules.length === 0"
                            class="preset-rules-empty"
                        >暂无常用规则</span>
                      </div>
                      <div class="preset-rules-input-row">
                        <!-- textarea：回车提交；粘贴多行 → 每行一条（与订阅编辑器一致）。
                             逗号等标点是合法文件名字符，不作分隔。 -->
                        <el-input
                            v-model="presetRuleInput"
                            type="textarea"
                            :autosize="{ minRows: 1, maxRows: 4 }"
                            resize="none"
                            size="small"
                            :placeholder="presetKind === 'regex' ? '输入正则，每行一条' : '输入规则，每行一条'"
                            :aria-label="presetKind === 'regex' ? '输入正则常用规则' : '输入通配符常用规则'"
                            style="width: 320px"
                            @keydown.enter="onPresetRuleEnter"
                        />
                        <el-button size="small" plain type="primary" :loading="validatingPresets" @click="addPresetRules">添加</el-button>
                        <el-button size="small" text type="primary" @click="showPresetRuleHelp = !showPresetRuleHelp">
                          <el-icon style="margin-right: 2px"><QuestionFilled /></el-icon>使用说明
                        </el-button>
                      </div>
                      <p v-if="presetRuleError" class="preset-rules-error" role="alert">{{ presetRuleError }}</p>
                    </div>
                    <div class="form-tip">
                      创建/编辑分享同步订阅时，词表中的规则可一键点选添加，免去重复手输。
                    </div>
                    <ExcludeRuleHelp v-if="showPresetRuleHelp" :kind="presetKind" />
                  </el-form-item>
                </el-card>

                <!-- 加密设置 -->
                <el-card id="section-encryption" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#f56c6c">
                        <Key />
                      </el-icon>
                      <span>加密设置</span>
                    </div>
                  </template>
                  <!-- 免责声明 -->
                  <el-alert
                      type="error"
                      :closable="false"
                      style="margin-bottom: 20px; border-left: 4px solid #f56c6c;"
                  >
                    <template #title>
                      <div style="font-weight: 600; margin-bottom: 8px;">⚠️ 重要提示</div>
                      <div style="line-height: 1.8; font-size: 13px;">
                        本加密功能采用客户端侧加密技术，可在一定程度上保护您的文件隐私，但请注意：
                        <ul style="margin: 8px 0 0 0; padding-left: 20px; line-height: 1.8;">
                          <li>加密技术无法提供100%的绝对安全保障，百度官方可能通过其他技术手段检测到加密文件</li>
                          <li>强烈建议对重要文件进行多重备份，并妥善保管加密密钥</li>
                          <li>使用前请充分了解相关风险，并自行评估是否适合您的使用场景</li>
                        </ul>
                      </div>
                    </template>
                  </el-alert>

                  <!-- 加密状态卡片 -->
                  <div class="encryption-status-card">
                    <div class="status-header">
                      <span class="status-label">加密密钥状态</span>
                      <el-tag :type="encryptionStatus?.has_key ? 'success' : 'info'" size="small">
                        {{ encryptionStatus?.has_key ? '已配置' : '未配置' }}
                      </el-tag>
                    </div>
                    <div v-if="encryptionStatus?.has_key" class="status-detail">
                      算法: {{ encryptionStatus.algorithm }}<br>
                      创建时间: {{ encryptionStatus.key_created_at ? formatDate(encryptionStatus.key_created_at) : '-' }}
                    </div>
                  </div>

                  <!-- 未配置密钥时显示 -->
                  <div v-if="!encryptionStatus?.has_key" class="encryption-form">
                    <el-form-item label="加密算法">
                      <el-select v-model="keyAlgorithm" style="width: 100%">
                        <el-option value="AES-256-GCM" label="AES-256-GCM（推荐）" />
                        <el-option value="ChaCha20-Poly1305" label="ChaCha20-Poly1305" />
                      </el-select>
                    </el-form-item>
                    <el-button type="primary" style="width: 100%" @click="handleGenerateKey">
                      <el-icon><Key /></el-icon>
                      生成新密钥
                    </el-button>
                    <el-divider>或</el-divider>
                    <el-form-item label="导入密钥">
                      <el-input v-model="encryptionKey" placeholder="粘贴Base64编码的密钥" />
                    </el-form-item>
                    <el-button style="width: 100%" @click="handleImportKey">
                      <el-icon><Upload /></el-icon>
                      导入密钥
                    </el-button>
                  </div>

                  <!-- 已配置密钥时显示 -->
                  <div v-else class="encryption-actions">
                    <el-button @click="handleExportKey">
                      <el-icon><CopyDocument /></el-icon>
                      导出密钥
                    </el-button>
                    <el-button type="danger" plain @click="handleDeleteKey">
                      <el-icon><Delete /></el-icon>
                      删除密钥
                    </el-button>
                  </div>

                  <!-- 导出解密数据区域 -->
                  <el-divider v-if="encryptionStatus?.has_key" content-position="left">导出解密数据</el-divider>
                  <div v-if="encryptionStatus?.has_key" class="export-decrypt-section">
                    <el-alert
                        type="warning"
                        :closable="false"
                        show-icon
                        style="margin-bottom: 16px"
                    >
                      <template #title>
                        <strong>安全提示：</strong>导出的数据包含敏感的加密密钥和文件映射信息，请妥善保管！
                      </template>
                    </el-alert>

                    <div class="export-actions">
                      <el-button type="primary" @click="handleExportDecryptBundle" :loading="exportingBundle">
                        <el-icon><Download /></el-icon>
                        导出解密数据包
                      </el-button>
                      <el-dropdown @command="handleSeparateExport" trigger="click">
                        <el-button :loading="exportingSeparate">
                          <el-icon><Document /></el-icon>
                          分别导出
                          <el-icon class="el-icon--right"><ArrowDown /></el-icon>
                        </el-button>
                        <template #dropdown>
                          <el-dropdown-menu>
                            <el-dropdown-item command="keys">导出密钥配置 (encryption.json)</el-dropdown-item>
                            <el-dropdown-item command="mapping">导出映射数据 (mapping.json)</el-dropdown-item>
                          </el-dropdown-menu>
                        </template>
                      </el-dropdown>
                    </div>

                    <div class="form-tip" style="margin-top: 12px">
                      <strong>解密数据包</strong>：包含 encryption.json（密钥配置）和 mapping.json（文件映射），可配合 decrypt-cli 工具在其他机器上解密文件。
                    </div>
                  </div>

                  <el-alert type="warning" :closable="false" show-icon style="margin-top: 16px">
                    <template #title>
                      <strong>重要提示：</strong>请妥善保管加密密钥。如果密钥丢失，将无法解密已加密的文件！
                    </template>
                  </el-alert>

                  <div class="form-tip" style="margin-top: 12px">
                    加密密钥用于自动备份和上传时的客户端侧加密。配置密钥后，可在创建备份任务或上传文件时选择是否启用加密。
                  </div>

                  <template v-if="formData.stream">
                    <el-divider content-position="left">在线播放</el-divider>
                    <el-form-item label="加密音视频边下边解">
                      <el-switch v-model="formData.stream.progressive_decrypt" />
                      <div class="form-tip">
                        开启后，加密音视频无需等整块（约 16MB）下载并校验完即可边下边播，起播和拖动更快（仍在本地解密，不会泄露密钥或内容）。保存后对下一次播放立即生效，无需重启。
                        <div style="color: var(--el-color-danger, #f56c6c); margin-top: 4px">
                          注意：完整性校验通过前的数据会先送进播放器，个人独享账号可放心开启；若与他人共享网盘账号，存在密文被篡改/投毒的风险，建议保持关闭。
                        </div>
                      </div>
                    </el-form-item>
                  </template>
                </el-card>

                <!-- 自动备份设置 -->
                <el-card id="section-backup" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#67c23a">
                        <Refresh />
                      </el-icon>
                      <span>自动备份设置</span>
                    </div>
                  </template>

                  <!-- 前置条件提示 -->
                  <el-alert
                      v-if="!encryptionStatus?.has_key"
                      title="需要先配置加密密钥才能使用自动备份功能"
                      type="warning"
                      :closable="false"
                      show-icon
                      style="margin-bottom: 16px"
                  />

                  <!-- 文件监听能力状态 -->
                  <div class="watch-capability-card" :class="{ 'is-available': watchCapability?.available }">
                    <div class="capability-header">
                      <span class="capability-label">文件监听能力</span>
                      <el-tag :type="watchCapability?.available ? 'success' : 'danger'" size="small">
                        {{ watchCapability?.available ? '可用' : '不可用' }}
                      </el-tag>
                    </div>
                    <div class="capability-detail">
                      平台: {{ watchCapability?.platform || '-' }} | 后端: {{ watchCapability?.backend || '-' }}
                    </div>
                    <div v-if="watchCapability?.reason" class="capability-reason">
                      原因: {{ watchCapability.reason }}
                    </div>
                    <div v-if="watchCapability?.suggestion" class="capability-suggestion">
                      建议: {{ watchCapability.suggestion }}
                    </div>
                    <div v-if="watchCapability?.warnings?.length" class="capability-warnings">
                      <div v-for="(warning, index) in watchCapability.warnings" :key="index" class="warning-item">
                        {{ warning }}
                      </div>
                    </div>
                  </div>

                  <el-divider content-position="left">上传备份触发方式</el-divider>

                  <!-- 文件系统监听 -->
                  <el-form-item>
                    <el-checkbox
                        v-model="triggerConfig.upload_trigger.watch_enabled"
                        :disabled="!encryptionStatus?.has_key || !watchCapability?.available"
                        @change="handleTriggerConfigChange"
                    >
                      启用文件系统监听（实时检测本地文件变化）
                    </el-checkbox>
                  </el-form-item>

                  <div v-if="triggerConfig.upload_trigger.watch_enabled" class="nested-config">
                    <el-divider content-position="left" style="margin: 12px 0">
                      <span style="font-size: 12px; color: #909399">监听兜底设置（防止监听遗漏）</span>
                    </el-divider>

                    <!-- 间隔时间兜底 -->
                    <el-form-item>
                      <el-checkbox
                          v-model="triggerConfig.upload_trigger.fallback_interval_enabled"
                          :disabled="!encryptionStatus?.has_key"
                          @change="handleTriggerConfigChange"
                      >
                        启用间隔时间兜底
                      </el-checkbox>
                    </el-form-item>
                    <el-form-item v-if="triggerConfig.upload_trigger.fallback_interval_enabled" label="间隔时间（分钟）">
                      <el-input-number
                          v-model="triggerConfig.upload_trigger.fallback_interval_minutes"
                          :min="10"
                          :max="1440"
                          :step="10"
                          :disabled="!encryptionStatus?.has_key"
                          @change="handleTriggerConfigChange"
                      />
                      <div class="form-tip">每隔指定时间进行一次增量扫描（最小 10 分钟，防止触发风控）</div>
                    </el-form-item>

                    <!-- 指定时间全量扫描 -->
                    <el-form-item>
                      <el-checkbox
                          v-model="triggerConfig.upload_trigger.fallback_scheduled_enabled"
                          :disabled="!encryptionStatus?.has_key"
                          @change="handleTriggerConfigChange"
                      >
                        启用指定时间全量扫描
                      </el-checkbox>
                    </el-form-item>
                    <el-form-item v-if="triggerConfig.upload_trigger.fallback_scheduled_enabled" label="扫描时间">
                      <el-time-picker
                          v-model="uploadScheduledTime"
                          format="HH:mm"
                          :disabled="!encryptionStatus?.has_key"
                          @change="handleUploadScheduledTimeChange"
                      />
                      <div class="form-tip">每天在指定时间进行一次全量扫描</div>
                    </el-form-item>
                  </div>

                  <el-divider content-position="left">下载备份触发方式（仅支持轮询）</el-divider>

                  <el-form-item label="轮询模式">
                    <el-radio-group
                        v-model="triggerConfig.download_trigger.poll_mode"
                        :disabled="!encryptionStatus?.has_key"
                        @change="handleTriggerConfigChange"
                    >
                      <el-radio value="interval">间隔轮询</el-radio>
                      <el-radio value="scheduled">指定时间（推荐）</el-radio>
                    </el-radio-group>
                  </el-form-item>

                  <el-form-item v-if="triggerConfig.download_trigger.poll_mode === 'interval'" label="轮询间隔（分钟）">
                    <el-input-number
                        v-model="triggerConfig.download_trigger.poll_interval_minutes"
                        :min="10"
                        :max="1440"
                        :step="10"
                        :disabled="!encryptionStatus?.has_key"
                        @change="handleTriggerConfigChange"
                    />
                    <div class="form-tip">每隔指定时间检查云端文件变化（最小 10 分钟，防止触发风控）</div>
                  </el-form-item>

                  <el-form-item v-if="triggerConfig.download_trigger.poll_mode === 'scheduled'" label="轮询时间">
                    <el-time-picker
                        v-model="downloadScheduledTime"
                        format="HH:mm"
                        :disabled="!encryptionStatus?.has_key"
                        @change="handleDownloadScheduledTimeChange"
                    />
                    <div class="form-tip">每天在指定时间检查云端文件变化（推荐凌晨，避免频繁API调用）</div>
                  </el-form-item>

                  <el-alert type="info" :closable="false" show-icon style="margin-top: 16px">
                    <template #title>
                      下载备份不支持文件系统监听，因为百度网盘API不提供目录变化通知接口。建议使用"指定时间"模式，避免频繁调用API导致限速。
                    </template>
                  </el-alert>

                  <el-divider content-position="left">双向同步触发方式</el-divider>

                  <el-alert type="info" :closable="false" show-icon>
                    <template #title>同步备份复用上传备份的触发设置</template>
                    <template #default>
                      <div style="font-size: 12px; line-height: 1.8; color: #606266;">
                        双向同步配置会自动使用上方「上传备份触发方式」中的文件监听和轮询兜底设置来检测本地变化，同时按相同的间隔/时间轮询云端目录以发现远端变更。无需额外配置。
                      </div>
                    </template>
                  </el-alert>
                </el-card>

                <!-- 网络代理配置 -->
                <el-card id="section-proxy" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#9b59b6">
                        <Promotion />
                      </el-icon>
                      <span>网络代理</span>
                    </div>
                  </template>

                  <el-form-item label="代理类型">
                    <el-radio-group v-model="proxyType" @change="handleProxyTypeChange">
                      <el-radio value="none">无代理</el-radio>
                      <el-radio value="http">HTTP 代理</el-radio>
                      <el-radio value="socks5">SOCKS5 代理</el-radio>
                    </el-radio-group>
                  </el-form-item>

                  <template v-if="proxyType !== 'none'">
                    <el-form-item label="主机地址">
                      <el-input
                          v-model="proxyHost"
                          placeholder="例如: 127.0.0.1"
                          clearable
                      />
                    </el-form-item>

                    <el-form-item label="端口">
                      <el-input-number
                          v-model="proxyPort"
                          :min="1"
                          :max="65535"
                          :step="1"
                          controls-position="right"
                          style="width: 100%"
                      />
                    </el-form-item>

                    <el-form-item label="用户名">
                      <el-input
                          v-model="proxyUsername"
                          placeholder="可选"
                          clearable
                      />
                    </el-form-item>

                    <el-form-item label="密码">
                      <el-input
                          v-model="proxyPassword"
                          type="password"
                          placeholder="可选"
                          show-password
                          clearable
                          autocomplete="new-password"
                      />
                    </el-form-item>

                    <el-form-item label="自动回退">
                      <el-switch
                          v-model="proxyAllowFallback"
                          active-text="允许"
                          inactive-text="禁止"
                      />
                      <div class="form-tip" style="margin-top: 4px;">
                        代理故障时自动回退到直连模式。关闭后，若代理不可用将无法访问本页面，需手动编辑 config/app.toml 修改代理配置。
                      </div>
                    </el-form-item>

                    <!-- 代理运行状态指示器 -->
                    <el-form-item label="运行状态">
                      <div class="proxy-status-indicator">
                        <el-tag
                            v-if="proxyRuntimeStatus === 'normal'"
                            type="success"
                            effect="light"
                            size="small"
                        >
                          ● 代理正常
                        </el-tag>
                        <el-tag
                            v-else-if="proxyRuntimeStatus === 'fallen_back_to_direct'"
                            type="warning"
                            effect="light"
                            size="small"
                        >
                          ● 已回退到直连
                        </el-tag>
                        <el-tag
                            v-else-if="proxyRuntimeStatus === 'probing'"
                            type="primary"
                            effect="light"
                            size="small"
                            class="probing-tag"
                        >
                          ● 探测中
                          <span v-if="proxyNextProbeIn !== null"> ({{ proxyNextProbeIn }}s)</span>
                        </el-tag>
                        <el-tag
                            v-else
                            type="info"
                            effect="light"
                            size="small"
                        >
                          ● 未配置
                        </el-tag>
                        <span v-if="proxyFlapCount > 0" class="flap-count">
                      抖动次数: {{ proxyFlapCount }}
                    </span>
                      </div>
                    </el-form-item>

                    <!-- 测试连接按钮 -->
                    <el-form-item label=" ">
                      <el-button
                          type="primary"
                          plain
                          :loading="testingProxy"
                          @click="handleTestProxy"
                          :disabled="!proxyHost || !proxyPort"
                      >
                        <el-icon v-if="!testingProxy"><Connection /></el-icon>
                        测试连接
                      </el-button>
                    </el-form-item>
                  </template>

                  <div class="form-tip">
                    配置代理后，所有网络请求（登录、API 调用、文件下载）将通过代理服务器转发。保存后立即生效，无需重启。
                  </div>
                </el-card>

                <!-- 消息通知 -->
                <div id="section-notification">
                  <NotificationSettingsSection v-model="formData.notification!" />
                </div>

                <!-- 关于信息 -->
                <el-card id="section-about" class="setting-card" shadow="hover">
                  <template #header>
                    <div class="card-header">
                      <el-icon :size="20" color="#909399">
                        <InfoFilled />
                      </el-icon>
                      <span>关于</span>
                    </div>
                  </template>

                  <div class="about-content">
                    <div class="about-item">
                      <span class="label">项目名称:</span>
                      <span class="value">百度网盘 Rust 客户端</span>
                    </div>
                    <div class="about-item">
                      <span class="label">版本:</span>
                      <span class="value">{{ APP_VERSION_LABEL }}</span>
                    </div>
                    <div class="about-item">
                      <span class="label">后端技术:</span>
                      <span class="value">Rust + Axum + Tokio</span>
                    </div>
                    <div class="about-item">
                      <span class="label">前端技术:</span>
                      <span class="value">Vue 3 + TypeScript + Element Plus</span>
                    </div>
                    <div class="about-item">
                      <span class="label">许可证:</span>
                      <span class="value">MIT License</span>
                    </div>
                    <div class="about-item">
                      <span class="label">项目仓库:</span>
                      <a
                          class="value repo-link"
                          href="https://github.com/komorebiCarry/BaiduPCS-Rust"
                          target="_blank"
                          rel="noopener noreferrer"
                      >
                        https://github.com/komorebiCarry/BaiduPCS-Rust
                      </a>
                    </div>
                  </div>
                </el-card>
              </el-form>
            </el-skeleton>
          </div>
        </div>
      </el-main>
    </el-container>

    <!-- 目录选择器 -->
    <FilePickerModal
        v-model="showDirPicker"
        mode="select-directory"
        title="选择下载目录"
        confirm-text="确定"
        :initial-path="formData?.download?.download_dir"
        @confirm="handleDirConfirm"
    />

    <!-- 清理残留临时目录对话框 -->
    <el-dialog
        v-model="tempCleanupDialogVisible"
        title="清理残留临时目录"
        :width="isMobile ? '92%' : '480px'"
        :close-on-click-modal="!cleaningTempDirs"
        :show-close="!cleaningTempDirs"
    >
      <p class="temp-cleanup-desc">
        将删除当前账号网盘临时目录中、已经没有任何转存或下载任务在用的残留目录。删除的文件会进入网盘回收站，清空回收站后才会释放空间。
      </p>
      <el-checkbox v-model="tempCleanupIncludeForeign" :disabled="cleaningTempDirs">
        同时清理其他实例留下的目录
      </el-checkbox>
      <el-alert
          v-if="tempCleanupIncludeForeign"
          type="warning"
          :closable="false"
          show-icon
          style="margin-top: 12px"
      >
        <template #title>
          同一个百度账号同时登录在多个实例上时，会删掉其他实例正在使用的目录。仅在确认没有其他实例在运行时勾选（例如容器重建前遗留的目录）。
        </template>
      </el-alert>
      <template #footer>
        <el-button :disabled="cleaningTempDirs" @click="tempCleanupDialogVisible = false">取消</el-button>
        <el-button type="primary" :loading="cleaningTempDirs" @click="handleCleanupTempDirs">
          开始清理
        </el-button>
      </template>
    </el-dialog>

    <!-- 密钥显示对话框 -->
    <el-dialog v-model="showKeyDialog" title="加密密钥" width="450px" :close-on-click-modal="false">
      <el-alert type="warning" :closable="false" show-icon style="margin-bottom: 16px">
        <template #title>请立即备份此密钥到安全的地方！</template>
      </el-alert>
      <el-input
          :model-value="encryptionKey"
          :type="showKey ? 'text' : 'password'"
          readonly
          class="key-input"
      >
        <template #suffix>
          <el-button link @click="showKey = !showKey">
            <el-icon v-if="!showKey"><View /></el-icon>
            <el-icon v-else><Hide /></el-icon>
          </el-button>
          <el-button link @click="copyToClipboard(encryptionKey)">
            <el-icon><CopyDocument /></el-icon>
          </el-button>
        </template>
      </el-input>
      <template #footer>
        <el-button type="primary" style="width: 100%" @click="showKeyDialog = false; encryptionKey = ''; showKey = false">
          我已保存密钥
        </el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { ref, reactive, computed, onMounted, onUnmounted, nextTick } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage, ElMessageBox, type FormInstance, type FormRules } from 'element-plus'
import { useIsMobile } from '@/utils/responsive'
import { APP_VERSION_LABEL } from '@/utils/version'
import {
  describeRuleErrorFrom,
  mergeRules,
  normalizeRuleList,
  parseRuleInput,
  sameRuleList,
  type ExcludeRuleKind as RuleKind,
} from '@/utils/excludeRules'
import { getExcludeRuleCapabilities, validateExcludeRules } from '@/api/shareSync'
import { useConfigStore } from '@/stores/config'
import type { AppConfig, ProxyType, ProxyRuntimeStatus } from '@/api/config'
import {
  getRecommendedConfig,
  resetToRecommended,
  getProxyStatus,
  testProxyConnection,
  normalizeNotificationConfig,
} from '@/api/config'
import type { UploadConflictStrategy } from '@/api/upload'
import type { DownloadConflictStrategy } from '@/api/download'
import { FilePickerModal } from '@/components/FilePicker'
import AuthSettingsSection from '@/components/settings/AuthSettingsSection.vue'
import AccountManagementSection from '@/components/settings/AccountManagementSection.vue'
import NotificationSettingsSection from '@/components/settings/NotificationSettingsSection.vue'
import BudgetPanel from '@/views/settings/BudgetPanel.vue'
import ExcludeRuleHelp from '@/components/ExcludeRuleHelp.vue'
import {
  Check,
  RefreshLeft,
  Monitor,
  Connection,
  Download,
  Upload,
  Folder,
  InfoFilled,
  User,
  Files,
  Share,
  FolderOpened,
  Key,
  CopyDocument,
  Delete,
  View,
  Hide,
  Refresh,
  Document,
  ArrowDown,
  Promotion,
  QuestionFilled,
  Operation,
} from '@element-plus/icons-vue'
import { getTransferConfig, updateTransferConfig } from '@/api/config'
import { cleanupOrphanedTempDirs } from '@/api/transfer'
import {
  getEncryptionStatus,
  generateEncryptionKey,
  importEncryptionKey,
  exportEncryptionKey,
  deleteEncryptionKey,
  getWatchCapability,
  getTriggerConfig,
  updateTriggerConfig,
  exportDecryptBundle,
  downloadMappingJson,
  downloadKeysJson,
  type EncryptionStatus,
  type WatchCapability,
  type GlobalTriggerConfig,
} from '@/api/autobackup'

const configStore = useConfigStore()
const route = useRoute()

// 响应式检测
const isMobile = useIsMobile()

// 状态
const loading = ref(false)
const saving = ref(false)
const resetting = ref(false)
const formRef = ref<FormInstance>()
const formData = ref<AppConfig | null>(null)
const recommended = ref<any>(null)
const transferBehavior = ref('transfer_only')

// ==================== 分享同步：排除规则常用词表 ====================
const presetRuleInput = ref('')
const showPresetRuleHelp = ref(false)
// 词表类型：通配符（历史默认）/ 正则，两类独立存储
const presetKind = ref<RuleKind>('glob')
const regexRuleSupported = ref(false)
const regexRuleReady = ref(false)
const presetRuleError = ref<string | null>(null)
const validatingPresets = ref(false)

const activePresetRules = computed<string[]>(() => {
  const cfg = formData.value?.share_sync
  if (!cfg) return []
  return presetKind.value === 'regex'
      ? normalizeRuleList(cfg.exclude_regex_preset_rules)
      : normalizeRuleList(cfg.exclude_preset_rules)
})

async function loadRuleCapabilities() {
  try {
    const caps = await getExcludeRuleCapabilities()
    regexRuleSupported.value = caps.supports_regex === true
  } catch {
    regexRuleSupported.value = false
  } finally {
    regexRuleReady.value = true
  }
}

/**
 * 提交输入框内容：按行拆成规则并写入当前类型的词表（正则先经后端校验）。
 *
 * 校验是异步的：发起时快照类型、输入与两份词表，返回后任何一项已变（用户继续
 * 输入、切换类型、删除/重载词表）就整批丢弃，既不覆盖更新的文本，也不会把
 * 已删掉的词表项复活。只有来源输入仍未变时才清空它。
 */
async function addPresetRules() {
  const cfg = formData.value?.share_sync
  if (!cfg) return
  const inputSnapshot = presetRuleInput.value
  const incoming = parseRuleInput(inputSnapshot)
  if (incoming.length === 0 || validatingPresets.value) return
  const kind = presetKind.value
  const globs = normalizeRuleList(cfg.exclude_preset_rules)
  const regexes = normalizeRuleList(cfg.exclude_regex_preset_rules)
  const nextGlobs = kind === 'glob' ? mergeRules(globs, incoming) : globs
  const nextRegexes = kind === 'regex' ? mergeRules(regexes, incoming) : regexes

  /** 发起时的输入、类型与两份词表是否都还保持原样 */
  const unchanged = () => {
    if (presetKind.value !== kind) return false
    if (presetRuleInput.value !== inputSnapshot) return false
    const cur = formData.value?.share_sync
    if (!cur) return false
    return sameRuleList(normalizeRuleList(cur.exclude_preset_rules), globs)
        && sameRuleList(normalizeRuleList(cur.exclude_regex_preset_rules), regexes)
  }

  if (nextRegexes.length > 0 && kind === 'regex') {
    validatingPresets.value = true
    try {
      const resp = await validateExcludeRules({
        exclude_patterns: nextGlobs,
        exclude_regex_patterns: nextRegexes,
      })
      if (!unchanged()) return
      if (!resp.valid) {
        const baseLength = kind === 'regex' ? regexes.length : globs.length
        presetRuleError.value = resp.errors.length
            ? describeRuleErrorFrom(resp.errors[0], kind, baseLength)
            : '常用规则校验失败'
        return
      }
    } catch (e) {
      if (unchanged()) presetRuleError.value = ruleValidationUnavailable(e)
      return
    } finally {
      validatingPresets.value = false
    }
  }

  if (!unchanged()) return
  presetRuleError.value = null
  cfg.exclude_preset_rules = nextGlobs
  cfg.exclude_regex_preset_rules = nextRegexes
  presetRuleInput.value = ''
}

/** 后端不可用时给出可读文案，绝不把失败当成校验通过 */
function ruleValidationUnavailable(e: unknown): string {
  const detail = (e as Error)?.message
  return detail
      ? `无法校验常用规则：${detail}`
      : '无法校验常用规则：当前后端不支持正则校验'
}

/** textarea 回车 = 提交而非换行；输入法组词期间的回车（选字）不触发 */
function onPresetRuleEnter(e: Event) {
  const ke = e as KeyboardEvent
  if (ke.isComposing) return
  ke.preventDefault()
  void addPresetRules()
}

function removePresetRule(i: number) {
  const cfg = formData.value?.share_sync
  if (!cfg) return
  presetRuleError.value = null
  if (presetKind.value === 'regex') {
    const list = normalizeRuleList(cfg.exclude_regex_preset_rules)
    list.splice(i, 1)
    cfg.exclude_regex_preset_rules = list
    return
  }
  const list = normalizeRuleList(cfg.exclude_preset_rules)
  list.splice(i, 1)
  cfg.exclude_preset_rules = list
}
const showDirPicker = ref(false)

// 锚点导航
const contentRef = ref<HTMLElement>()
const activeSection = ref('section-server')
let sectionObserver: IntersectionObserver | null = null

const navItems = [
  { id: 'section-accounts', label: '账号管理', color: '#409eff' },
  { id: 'section-budget', label: '资源配额', color: '#9b59b6' },
  { id: 'section-server', label: '服务器', color: '#409eff' },
  { id: 'section-ui', label: '界面偏好', color: '#409eff' },
  { id: 'section-auth', label: '访问认证', color: '#e6a23c' },
  { id: 'section-download', label: '下载', color: '#67c23a' },
  { id: 'section-upload', label: '上传', color: '#e6a23c' },
  { id: 'section-conflict', label: '冲突策略', color: '#f56c6c' },
  { id: 'section-transfer', label: '转存', color: '#909399' },
  { id: 'section-sharesync', label: '分享同步', color: '#67c23a' },
  { id: 'section-encryption', label: '加密', color: '#f56c6c' },
  { id: 'section-backup', label: '自动备份', color: '#67c23a' },
  { id: 'section-proxy', label: '网络代理', color: '#9b59b6' },
  { id: 'section-notification', label: '消息通知', color: '#e6a23c' },
  { id: 'section-about', label: '关于', color: '#909399' },
]

// 代理相关状态
const proxyType = ref<ProxyType>('none')
const proxyHost = ref('')
const proxyPort = ref(0)
const proxyUsername = ref('')
const proxyPassword = ref('')
const proxyAllowFallback = ref(true)

// 代理测试连接
const testingProxy = ref(false)

// 代理运行状态
const proxyRuntimeStatus = ref<ProxyRuntimeStatus>('no_proxy')
const proxyFlapCount = ref(0)
const proxyNextProbeIn = ref<number | null>(null)
let proxyStatusTimer: ReturnType<typeof setInterval> | null = null

// 加密相关状态
const encryptionStatus = ref<EncryptionStatus | null>(null)
const encryptionKey = ref('')
const keyAlgorithm = ref('AES-256-GCM')
const showKeyDialog = ref(false)
const showKey = ref(false)

// 导出解密数据相关状态
const exportingBundle = ref(false)
const exportingSeparate = ref(false)

// 自动备份相关状态
const watchCapability = ref<WatchCapability | null>(null)
const triggerConfig = ref<GlobalTriggerConfig>({
  upload_trigger: {
    watch_enabled: true,
    watch_debounce_ms: 3000,
    watch_recursive: true,
    fallback_interval_enabled: true,
    fallback_interval_minutes: 30,
    fallback_scheduled_enabled: true,
    fallback_scheduled_hour: 2,
    fallback_scheduled_minute: 0,
  },
  download_trigger: {
    poll_mode: 'scheduled',
    poll_interval_minutes: 60,
    poll_scheduled_hour: 2,
    poll_scheduled_minute: 0,
  },
})
const uploadScheduledTime = ref<Date | null>(null)
const downloadScheduledTime = ref<Date | null>(null)

// 表单验证规则
const rules = reactive<FormRules<AppConfig>>({
  'server.host': [
    { required: true, message: '请输入监听地址', trigger: 'blur' },
  ],
  'server.port': [
    { required: true, message: '请输入监听端口', trigger: 'blur' },
    { type: 'number', min: 1, max: 65535, message: '端口范围: 1-65535', trigger: 'blur' },
  ],
  'download.download_dir': [
    { required: true, message: '请输入下载目录', trigger: 'blur' },
    {
      validator: (_rule: any, value: any, callback: any) => {
        if (!value) {
          callback(new Error('请输入下载目录'))
          return
        }
        // 检查是否为绝对路径
        // Windows: 以盘符开头 (如 C:\, D:\) 或 UNC路径 (\\server\share)
        // Linux/Mac: 以 / 开头
        const isWindowsAbsolute = /^[A-Za-z]:\\/.test(value) || /^\\\\/.test(value)
        const isUnixAbsolute = /^\//.test(value)

        if (!isWindowsAbsolute && !isUnixAbsolute) {
          callback(new Error('请输入绝对路径（Windows: D:\\Downloads, Linux: /app/downloads）'))
          return
        }
        callback()
      },
      trigger: 'blur'
    }
  ],
  'download.max_global_threads': [
    { required: true, message: '请选择全局最大线程数', trigger: 'change' },
    { type: 'number', min: 1, max: 20, message: '线程数范围: 1-20', trigger: 'change' },
  ],
  'download.max_concurrent_tasks': [
    { required: true, message: '请选择最大同时下载数', trigger: 'change' },
    { type: 'number', min: 1, max: 10, message: '同时下载数范围: 1-10', trigger: 'change' },
  ],
  'download.max_retries': [
    { required: true, message: '请输入最大重试次数', trigger: 'blur' },
    { type: 'number', min: 0, max: 10, message: '重试次数范围: 0-10', trigger: 'blur' },
  ],
  'upload.max_global_threads': [
    { required: true, message: '请选择上传全局最大线程数', trigger: 'change' },
    { type: 'number', min: 1, max: 20, message: '线程数范围: 1-20', trigger: 'change' },
  ],
  'upload.max_concurrent_tasks': [
    { required: true, message: '请选择最大同时上传数', trigger: 'change' },
    { type: 'number', min: 1, max: 10, message: '同时上传数范围: 1-10', trigger: 'change' },
  ],
  'upload.max_retries': [
    { required: true, message: '请输入最大重试次数', trigger: 'blur' },
    { type: 'number', min: 0, max: 10, message: '重试次数范围: 0-10', trigger: 'blur' },
  ],
})

// 加载配置
async function loadConfig() {
  loading.value = true
  try {
    const config = await configStore.fetchConfig()
    formData.value = JSON.parse(JSON.stringify(config)) // 深拷贝

    // 初始化冲突策略配置（如果不存在则使用默认值）
    if (formData.value && !formData.value.conflict_strategy) {
      formData.value.conflict_strategy = {
        default_upload_strategy: 'smart_dedup' as UploadConflictStrategy,
        default_download_strategy: 'overwrite' as DownloadConflictStrategy
      }
    }

    // 初始化分享同步配置（老后端不返回该段 / 缺新字段时兜底为空词表）
    if (formData.value && !formData.value.share_sync) {
      formData.value.share_sync = { exclude_preset_rules: [], exclude_regex_preset_rules: [] }
    } else if (formData.value?.share_sync) {
      formData.value.share_sync.exclude_preset_rules =
          normalizeRuleList(formData.value.share_sync.exclude_preset_rules)
      formData.value.share_sync.exclude_regex_preset_rules =
          normalizeRuleList(formData.value.share_sync.exclude_regex_preset_rules)
    }

    // 初始化消息通知（老后端不返回该段时用默认值）
    if (formData.value) {
      formData.value.notification = normalizeNotificationConfig(formData.value.notification)
    }

    // 初始化界面偏好（老后端不返回该段时用默认值）
    if (formData.value) {
      formData.value.ui = {
        remember_netdisk_path: formData.value.ui?.remember_netdisk_path ?? true,
        account_quick_bar: formData.value.ui?.account_quick_bar ?? false,
        highlight_dead_shares: formData.value.ui?.highlight_dead_shares ?? true,
        disable_dead_share_actions: formData.value.ui?.disable_dead_share_actions ?? false,
      }
    }

    // 初始化代理配置状态
    if (formData.value?.network?.proxy) {
      const p = formData.value.network.proxy
      proxyType.value = p.proxy_type || 'none'
      proxyHost.value = p.host || ''
      proxyPort.value = p.port || 0
      proxyUsername.value = p.username || ''
      proxyPassword.value = p.password || ''
      proxyAllowFallback.value = p.allow_fallback !== false
    } else {
      proxyType.value = 'none'
      proxyHost.value = ''
      proxyPort.value = 0
      proxyUsername.value = ''
      proxyPassword.value = ''
      proxyAllowFallback.value = true
    }

    // 同时加载推荐配置
    try {
      recommended.value = await getRecommendedConfig()
    } catch (error) {
      console.warn('获取推荐配置失败:', error)
    }

    // 加载转存配置
    try {
      const transferConfig = await getTransferConfig()
      transferBehavior.value = transferConfig.default_behavior || 'transfer_only'
    } catch (error) {
      console.warn('获取转存配置失败:', error)
    }

    // 根据代理配置决定是否启动状态轮询
    if (proxyType.value !== 'none') {
      startProxyStatusPolling()
    } else {
      stopProxyStatusPolling()
    }
  } catch (error: any) {
    ElMessage.error('加载配置失败: ' + (error.message || '未知错误'))
  } finally {
    loading.value = false
    nextTick(() => initSectionObserver())
  }
}

// ==================== 清理残留临时目录 ====================
const tempCleanupDialogVisible = ref(false)
const tempCleanupIncludeForeign = ref(false)
const cleaningTempDirs = ref(false)

function openTempCleanupDialog() {
  tempCleanupIncludeForeign.value = false
  tempCleanupDialogVisible.value = true
}

async function handleCleanupTempDirs() {
  cleaningTempDirs.value = true
  try {
    const result = await cleanupOrphanedTempDirs(tempCleanupIncludeForeign.value)
    const parts = [`已清理 ${result.deleted_count} 个残留目录`]
    if (result.failed_paths.length > 0) {
      parts.push(`${result.failed_paths.length} 个清理失败，可稍后重试`)
    }
    if (result.foreign_namespace_skipped > 0) {
      parts.push(`另有 ${result.foreign_namespace_skipped} 组其他实例的目录未清理，如确认不再使用可勾选"同时清理其他实例留下的目录"`)
    }
    const message = parts.join('；')
    if (result.failed_paths.length > 0 || result.foreign_namespace_skipped > 0) {
      ElMessage.warning({ message, duration: 8000 })
    } else {
      ElMessage.success(message)
    }
    tempCleanupDialogVisible.value = false
  } catch (error: any) {
    if (error && typeof error.code === 'number') {
      // 业务错误（code≠0）拦截器不弹提示，这里统一提示
      ElMessage.error('清理失败: ' + (error.message || '未知错误'))
    } else {
      // 网络错误 / 超时：拦截器已提示过错误本身。残留很多时清理可能超过请求超时，
      // 但后端仍会在后台继续完成，提示用户稍后再看，避免反复点击
      ElMessage.info({
        message: '若残留目录较多，清理可能仍在后台进行，请过几分钟再点一次确认是否已清理完',
        duration: 8000,
      })
    }
  } finally {
    cleaningTempDirs.value = false
  }
}

// 恢复推荐配置
async function handleReset() {
  try {
    await ElMessageBox.confirm(
        '确定要恢复为推荐配置吗？这将根据您的VIP等级应用最佳配置。',
        '提示',
        {
          confirmButtonText: '确定',
          cancelButtonText: '取消',
          type: 'warning',
        }
    )

    resetting.value = true
    await resetToRecommended()
    ElMessage.success('已恢复为推荐配置')

    // 重新加载配置
    await loadConfig()
  } catch (error: any) {
    if (error !== 'cancel') {
      ElMessage.error('恢复配置失败: ' + (error.message || '未知错误'))
    }
  } finally {
    resetting.value = false
  }
}

// 保存配置
async function handleSave() {
  if (!formRef.value || !formData.value) return

  try {
    // 验证表单
    await formRef.value.validate()

    // 代理启用时验证必填字段
    if (proxyType.value !== 'none') {
      if (!proxyHost.value || !proxyHost.value.trim()) {
        ElMessage.error('代理主机地址不能为空')
        return
      }
      if (!proxyPort.value || proxyPort.value <= 0) {
        ElMessage.error('代理端口不能为空')
        return
      }
    }

    // 消息通知：去掉未填写名称的请求头（后端会拒绝空名称）
    if (formData.value.notification) {
      formData.value.notification.webhook.headers =
          formData.value.notification.webhook.headers.filter((h) => h.name.trim() !== '')
    }

    saving.value = true
    // 同步代理配置到 formData
    if (!formData.value.network) {
      formData.value.network = { proxy: { proxy_type: 'none', host: '', port: 0 } }
    }
    formData.value.network.proxy = {
      proxy_type: proxyType.value,
      host: proxyHost.value,
      port: proxyPort.value,
      username: proxyUsername.value || undefined,
      password: proxyPassword.value || undefined,
      allow_fallback: proxyAllowFallback.value,
    }
    await configStore.saveConfig(formData.value)

    // 同时保存转存配置
    try {
      await updateTransferConfig({ default_behavior: transferBehavior.value })
    } catch (error) {
      console.warn('保存转存配置失败:', error)
    }

    // 同时保存自动备份触发配置
    try {
      await updateTriggerConfig({
        upload_trigger: triggerConfig.value.upload_trigger,
        download_trigger: triggerConfig.value.download_trigger,
      })
    } catch (error) {
      console.warn('保存自动备份触发配置失败:', error)
    }

    ElMessage.success(proxyType.value !== 'none' ? '代理配置已保存并生效' : '配置已保存')

    // 根据代理类型启动/停止状态轮询
    if (proxyType.value !== 'none') {
      startProxyStatusPolling()
    } else {
      stopProxyStatusPolling()
    }

    // 重新加载推荐配置以更新警告
    try {
      recommended.value = await getRecommendedConfig()
    } catch (error) {
      console.warn('更新推荐配置失败:', error)
    }
  } catch (error: any) {
    // 提取详细的错误消息
    let errorMessage = '未知错误'

    if (error.response?.data?.details) {
      // 后端返回的详细错误信息在 response.data.details 中
      errorMessage = error.response.data.details
    } else if (error.response?.data?.message) {
      // 后端返回的通用错误消息
      errorMessage = error.response.data.message
    } else if (error.message) {
      // axios 默认的错误消息
      errorMessage = error.message
    }

    ElMessage.error('保存配置失败: ' + errorMessage)
  } finally {
    saving.value = false
  }
}

// 选择下载目录
function handleSelectDownloadDir() {
  showDirPicker.value = true
}

// 目录选择确认
function handleDirConfirm(path: string) {
  if (formData.value && path) {
    formData.value.download.download_dir = path
    ElMessage.success('已选择目录: ' + path)
  }
  showDirPicker.value = false
}

// 代理类型变更
function handleProxyTypeChange(val: ProxyType) {
  if (val === 'none') {
    proxyHost.value = ''
    proxyPort.value = 0
    proxyUsername.value = ''
    proxyPassword.value = ''
  }
}

// 测试代理连接
async function handleTestProxy() {
  if (!proxyHost.value || !proxyPort.value) {
    ElMessage.warning('请先填写代理主机和端口')
    return
  }
  testingProxy.value = true
  try {
    const resp = await testProxyConnection({
      proxy_type: proxyType.value,
      host: proxyHost.value,
      port: proxyPort.value,
      username: proxyUsername.value || undefined,
      password: proxyPassword.value || undefined,
      allow_fallback: proxyAllowFallback.value,
    })
    if (resp.success) {
      ElMessage.success(`代理连接成功，延迟 ${resp.latency_ms}ms`)
    } else {
      ElMessage.error(`代理连接失败: ${resp.error}`)
    }
  } catch (e: any) {
    ElMessage.error(e.message || '测试请求失败')
  } finally {
    testingProxy.value = false
  }
}

// 获取代理运行状态
async function fetchProxyStatus() {
  try {
    const resp = await getProxyStatus()
    proxyRuntimeStatus.value = resp.status
    proxyFlapCount.value = resp.flap_count
    proxyNextProbeIn.value = resp.next_probe_in_secs
  } catch {
    // 静默失败，不影响用户操作
  }
}

// 启动代理状态轮询（5秒间隔）
function startProxyStatusPolling() {
  stopProxyStatusPolling()
  fetchProxyStatus()
  proxyStatusTimer = setInterval(fetchProxyStatus, 5000)
}

// 停止代理状态轮询
function stopProxyStatusPolling() {
  if (proxyStatusTimer) {
    clearInterval(proxyStatusTimer)
    proxyStatusTimer = null
  }
}

// 加载加密状态
async function loadEncryptionStatus() {
  try {
    encryptionStatus.value = await getEncryptionStatus()
  } catch (error) {
    console.warn('获取加密状态失败:', error)
  }
}

// 加载文件监听能力
async function loadWatchCapability() {
  try {
    watchCapability.value = await getWatchCapability()
  } catch (error) {
    console.warn('获取文件监听能力失败:', error)
  }
}

// 加载触发配置
async function loadTriggerConfig() {
  try {
    const config = await getTriggerConfig()
    triggerConfig.value = config

    // 初始化时间选择器的值
    uploadScheduledTime.value = new Date()
    uploadScheduledTime.value.setHours(config.upload_trigger.fallback_scheduled_hour)
    uploadScheduledTime.value.setMinutes(config.upload_trigger.fallback_scheduled_minute)

    downloadScheduledTime.value = new Date()
    downloadScheduledTime.value.setHours(config.download_trigger.poll_scheduled_hour)
    downloadScheduledTime.value.setMinutes(config.download_trigger.poll_scheduled_minute)
  } catch (error) {
    console.warn('获取触发配置失败:', error)
  }
}

// 处理触发配置变更
async function handleTriggerConfigChange() {
  try {
    await updateTriggerConfig({
      upload_trigger: triggerConfig.value.upload_trigger,
      download_trigger: triggerConfig.value.download_trigger,
    })
    ElMessage.success('自动备份触发配置已更新')
  } catch (error: any) {
    ElMessage.error('更新触发配置失败: ' + (error.message || '未知错误'))
  }
}

// 处理上传定时时间变更
function handleUploadScheduledTimeChange(time: Date | null) {
  if (time) {
    triggerConfig.value.upload_trigger.fallback_scheduled_hour = time.getHours()
    triggerConfig.value.upload_trigger.fallback_scheduled_minute = time.getMinutes()
    handleTriggerConfigChange()
  }
}

// 处理下载定时时间变更
function handleDownloadScheduledTimeChange(time: Date | null) {
  if (time) {
    triggerConfig.value.download_trigger.poll_scheduled_hour = time.getHours()
    triggerConfig.value.download_trigger.poll_scheduled_minute = time.getMinutes()
    handleTriggerConfigChange()
  }
}

// 生成密钥
async function handleGenerateKey() {
  try {
    const key = await generateEncryptionKey(keyAlgorithm.value)
    encryptionKey.value = key
    showKeyDialog.value = true
    await loadEncryptionStatus()
    ElMessage.success('密钥生成成功，请妥善保管')
  } catch (error: any) {
    ElMessage.error('生成密钥失败: ' + (error.message || '未知错误'))
  }
}

// 导入密钥
async function handleImportKey() {
  if (!encryptionKey.value) {
    ElMessage.warning('请输入密钥')
    return
  }
  try {
    await importEncryptionKey(encryptionKey.value, keyAlgorithm.value)
    encryptionKey.value = ''
    await loadEncryptionStatus()
    ElMessage.success('密钥导入成功')
  } catch (error: any) {
    ElMessage.error('导入密钥失败: ' + (error.message || '未知错误'))
  }
}

// 导出密钥
async function handleExportKey() {
  try {
    const key = await exportEncryptionKey()
    encryptionKey.value = key
    showKeyDialog.value = true
  } catch (error: any) {
    ElMessage.error('导出密钥失败: ' + (error.message || '未知错误'))
  }
}

// 删除密钥
async function handleDeleteKey() {
  try {
    await ElMessageBox.confirm(
        '确定要删除加密密钥吗？删除后将无法解密已加密的文件！',
        '危险操作',
        {
          confirmButtonText: '确定删除',
          cancelButtonText: '取消',
          type: 'error',
        }
    )
    await deleteEncryptionKey()
    await loadEncryptionStatus()
    ElMessage.success('密钥已删除')
  } catch (error: any) {
    if (error !== 'cancel') {
      ElMessage.error('删除密钥失败: ' + (error.message || '未知错误'))
    }
  }
}

// 导出解密数据包
async function handleExportDecryptBundle() {
  try {
    // 显示风险提示对话框
    await ElMessageBox.confirm(
        '导出的数据包包含敏感的加密密钥和文件映射信息。\n\n请注意：\n• 妥善保管导出的文件，避免泄露\n• 不要将文件上传到公共网络或分享给他人\n• 建议将文件存储在安全的离线位置',
        '安全提示',
        {
          confirmButtonText: '我已了解，继续导出',
          cancelButtonText: '取消',
          type: 'warning',
        }
    )

    exportingBundle.value = true
    await exportDecryptBundle()
    ElMessage.success('解密数据包导出成功')
  } catch (error: any) {
    if (error !== 'cancel') {
      ElMessage.error('导出失败: ' + (error.message || '未知错误'))
    }
  } finally {
    exportingBundle.value = false
  }
}

// 分别导出密钥或映射
async function handleSeparateExport(command: string) {
  try {
    // 显示风险提示对话框
    await ElMessageBox.confirm(
        command === 'keys'
            ? '导出的密钥文件包含敏感的加密密钥信息。\n\n请注意：\n• 妥善保管导出的文件，避免泄露\n• 密钥丢失将无法解密已加密的文件'
            : '导出的映射文件包含文件名和路径的对应关系。\n\n请注意：\n• 映射文件需要配合密钥文件使用\n• 妥善保管，避免泄露文件结构信息',
        '安全提示',
        {
          confirmButtonText: '我已了解，继续导出',
          cancelButtonText: '取消',
          type: 'warning',
        }
    )

    exportingSeparate.value = true
    if (command === 'keys') {
      await downloadKeysJson()
      ElMessage.success('密钥配置导出成功')
    } else if (command === 'mapping') {
      await downloadMappingJson()
      ElMessage.success('映射数据导出成功')
    }
  } catch (error: any) {
    if (error !== 'cancel') {
      ElMessage.error('导出失败: ' + (error.message || '未知错误'))
    }
  } finally {
    exportingSeparate.value = false
  }
}

// 复制到剪贴板
function copyToClipboard(text: string) {
  navigator.clipboard.writeText(text)
  ElMessage.success('已复制到剪贴板')
}

// 格式化日期
function formatDate(dateStr: string): string {
  return new Date(dateStr).toLocaleString('zh-CN')
}

// 组件挂载
// 锚点导航：平滑滚动到指定分区
function scrollToSection(id: string) {
  const el = document.getElementById(id)
  const container = contentRef.value
  if (el && container) {
    // 仅滚动设置内容容器，避免 scrollIntoView 连带滚动外层（overflow:hidden 仍可被程序滚动），
    // 否则会把顶部「保存设置」栏一起顶出可视区。
    const top = el.getBoundingClientRect().top - container.getBoundingClientRect().top + container.scrollTop
    container.scrollTo({ top, behavior: 'smooth' })
  }
}

// 锚点导航：初始化 IntersectionObserver 追踪当前可见分区
function initSectionObserver() {
  if (isMobile.value) return
  const root = contentRef.value
  if (!root) return
  const ids = navItems.map(n => n.id)
  sectionObserver = new IntersectionObserver(
      (entries) => {
        for (const entry of entries) {
          if (entry.isIntersecting) {
            activeSection.value = entry.target.id
          }
        }
      },
      { root, rootMargin: '-10% 0px -60% 0px', threshold: 0 }
  )
  for (const id of ids) {
    const el = document.getElementById(id)
    if (el) sectionObserver.observe(el)
  }
}

onMounted(() => {
  loadConfig()
  void loadRuleCapabilities()
  loadEncryptionStatus()
  loadWatchCapability()
  loadTriggerConfig()
  // 代理状态轮询在 loadConfig 完成后根据代理类型决定是否启动

  // 支持 ?tab=accounts 直接定位到账号管理 section
  const targetTab = route.query.tab
  if (typeof targetTab === 'string') {
    const targetId = `section-${targetTab}`
    const valid = navItems.some((n) => n.id === targetId)
    if (valid) {
      // 等待 DOM 完成首次渲染后再滚动。依赖 formData 的 section（v-if=formData）
      // 要等 loadConfig 异步完成后才挂载，单次 nextTick 大概率扑空 —— 用短间隔
      // 重试轮询兜底（最多 ~2s），账号等不依赖 formData 的 section 首次即命中。
      const tryScrollToTarget = (attempt = 0) => {
        if (document.getElementById(targetId)) {
          scrollToSection(targetId)
          activeSection.value = targetId
        } else if (attempt < 20) {
          setTimeout(() => tryScrollToTarget(attempt + 1), 100)
        }
      }
      nextTick(() => tryScrollToTarget())
    }
  }
})

// 组件卸载
onUnmounted(() => {
  stopProxyStatusPolling()
  if (sectionObserver) {
    sectionObserver.disconnect()
    sectionObserver = null
  }
})
</script>

<style scoped lang="scss">
.temp-cleanup-desc {
  margin: 0 0 12px;
  color: var(--el-text-color-regular);
  line-height: 1.6;
}

.settings-container {
  width: 100%;
  height: 100%;
  background: #f5f5f5;
}

.el-container {
  height: 100%;
}

.header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  background: white;
  border-bottom: 1px solid #e0e0e0;
  padding: 0 20px;

  h2 {
    margin: 0;
    font-size: 20px;
    color: #333;
  }

  .header-actions {
    display: flex;
    gap: 10px;
  }
}

.el-main {
  padding: 0;
  overflow: hidden;
}

.settings-layout {
  display: flex;
  height: 100%;
}

.settings-nav {
  width: 120px;
  min-width: 120px;
  background: white;
  border-right: 1px solid #e8e8e8;
  padding: 16px 0;
  overflow-y: auto;
  position: sticky;
  top: 0;

  ul {
    list-style: none;
    margin: 0;
    padding: 0;
  }

  li {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 10px 16px;
    cursor: pointer;
    font-size: 13px;
    color: #666;
    transition: all 0.2s;
    border-left: 3px solid transparent;

    &:hover {
      color: #333;
      background: #f5f7fa;
    }

    &.active {
      color: #409eff;
      font-weight: 600;
      background: #ecf5ff;
      border-left-color: #409eff;
    }
  }

  .nav-dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    flex-shrink: 0;
  }

  .nav-label {
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
}

.settings-content {
  flex: 1;
  overflow-y: auto;
  // 仅纵向滚动：设置项应换行而非横向滚动；否则 overflow-x 会随 overflow-y 计算为 auto，
  // 子项略超宽时出现的横向滚动条会盖住底部卡片的下边框（滑到底时尤为明显）。
  overflow-x: hidden;
  padding: 20px;
  scroll-behavior: smooth;
}

.setting-card {
  margin-bottom: 20px;

  .card-header {
    display: flex;
    align-items: center;
    gap: 8px;
    font-size: 16px;
    font-weight: 600;
    color: #333;
  }
}

.form-tip {
  margin-top: 4px;
  font-size: 12px;
  color: #999;
  line-height: 1.5;

  code {
    padding: 0 4px;
    background: var(--el-fill-color-light);
    border-radius: 3px;
  }
}

// 分享同步：排除规则常用词表
.preset-rules-editor {
  width: 100%;
}

.preset-rules-tags {
  min-height: 24px;
}

.preset-rules-empty {
  font-size: 12px;
  color: #999;
}

.preset-rules-kind-row {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 4px 8px;
  margin-bottom: 6px;
}

.preset-rules-error {
  margin: 6px 0 0;
  font-size: 12px;
  line-height: 1.5;
  color: var(--el-color-danger);
  word-break: break-word;
}

.rule-kind {
  margin-right: 4px;
  padding: 0 3px;
  border-radius: 2px;
  background: rgba(0, 0, 0, 0.06);
  font-size: 11px;
}

.preset-rules-input-row {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 4px;
  margin-top: 4px;
}

.value-display {
  margin-top: 8px;
  font-size: 14px;
  font-weight: 600;
  color: #409eff;
  text-align: right;

  .recommend-hint {
    font-size: 12px;
    font-weight: normal;
    color: #67c23a;
    margin-left: 8px;
  }
}

.warning-tip {
  color: #e6a23c !important;
  font-weight: 600;
  margin-top: 8px;
}

.input-with-button {
  display: flex;
  gap: 10px;
  width: 100%;

  .el-input {
    flex: 1;
  }
}

.vip-info {
  display: flex;
  gap: 20px;
  flex-wrap: wrap;
  margin-top: 10px;

  .vip-item {
    display: flex;
    align-items: center;
    gap: 6px;
    font-size: 13px;
    color: #606266;

    .el-icon {
      color: #409eff;
    }
  }
}

.about-content {
  .about-item {
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding: 12px 0;
    border-bottom: 1px solid #f0f0f0;

    &:last-child {
      border-bottom: none;
    }

    .label {
      font-size: 14px;
      color: #666;
    }

    .value {
      font-size: 14px;
      font-weight: 500;
      color: #333;
    }

    .repo-link {
      color: #409eff;
      text-decoration: none;
      word-break: break-all;

      &:hover {
        text-decoration: underline;
      }
    }
  }
}

:deep(.el-slider__marks-text) {
  font-size: 11px;
}

// 加密设置样式
.encryption-status-card {
  background: #f5f7fa;
  border-radius: 8px;
  padding: 16px;
  margin-bottom: 16px;

  .status-header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    margin-bottom: 8px;

    .status-label {
      font-size: 14px;
      font-weight: 500;
    }
  }

  .status-detail {
    font-size: 13px;
    color: #909399;
  }
}

.encryption-form {
  margin-top: 16px;
}

.encryption-actions {
  margin-top: 16px;
  display: flex;
  gap: 12px;

  .el-button {
    flex: 1;
  }
}

// 导出解密数据区域样式
.export-decrypt-section {
  margin-top: 16px;
}

.export-actions {
  display: flex;
  gap: 12px;
  flex-wrap: wrap;

  .el-button {
    flex: 1;
    min-width: 140px;
  }
}

.key-input {
  font-family: monospace;
}

// 自动备份设置样式
.watch-capability-card {
  background: #fef0f0;
  border-radius: 8px;
  padding: 16px;
  margin-bottom: 16px;
  border-left: 4px solid #f56c6c;

  &.is-available {
    background: #f0f9eb;
    border-left-color: #67c23a;
  }

  .capability-header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    margin-bottom: 8px;

    .capability-label {
      font-size: 14px;
      font-weight: 500;
    }
  }

  .capability-detail {
    font-size: 13px;
    color: #606266;
  }

  .capability-reason {
    font-size: 13px;
    color: #f56c6c;
    margin-top: 8px;
  }

  .capability-suggestion {
    font-size: 13px;
    color: #e6a23c;
    margin-top: 4px;
  }

  .capability-warnings {
    margin-top: 8px;

    .warning-item {
      font-size: 12px;
      color: #e6a23c;
      padding: 4px 0;
    }
  }
}

.nested-config {
  margin-left: 24px;
  padding-left: 16px;
  border-left: 2px solid #e4e7ed;
}

// =====================
// 移动端样式
// =====================
.is-mobile {
  .header {
    padding: 0 16px;

    h2 {
      font-size: 16px;
    }
  }

  .el-main {
    padding: 0;
  }

  .settings-content {
    padding: 12px;
  }

  .setting-card {
    margin-bottom: 12px;

    :deep(.el-card__body) {
      padding: 16px;
    }

    .card-header {
      font-size: 14px;
    }
  }

  // 表单标签垂直布局
  :deep(.el-form-item) {
    flex-direction: column;
    align-items: flex-start;

    .el-form-item__label {
      width: 100% !important;
      text-align: left;
      padding-bottom: 8px;
    }

    .el-form-item__content {
      width: 100%;
    }
  }

  .form-tip {
    font-size: 11px;
  }

  .value-display {
    font-size: 12px;
    text-align: left;

    .recommend-hint {
      display: block;
      margin-left: 0;
      margin-top: 4px;
    }
  }

  .vip-info {
    flex-direction: column;
    gap: 8px;
  }

  .about-content .about-item {
    flex-direction: column;
    align-items: flex-start;
    gap: 4px;
  }

  // 29.1 加密操作按钮组优化 - 移动端垂直布局全宽按钮
  .encryption-actions {
    flex-direction: column;
    gap: 8px;

    .el-button {
      width: 100%;
      margin-left: 0 !important;
    }
  }

  // 导出解密数据按钮组 - 移动端垂直布局
  .export-actions {
    flex-direction: column;
    gap: 8px;

    .el-button {
      width: 100%;
      min-width: unset;
      margin-left: 0 !important;
    }
  }

  // 29.2 嵌套配置减少左边距 - 适配小屏幕
  .nested-config {
    margin-left: 8px !important;
    padding-left: 8px !important;
  }

  // 29.3 时间选择器和数字输入框优化 - 全宽布局和触摸友好
  .el-time-picker,
  :deep(.el-time-picker) {
    width: 100% !important;
  }

  .el-input-number,
  :deep(.el-input-number) {
    width: 100% !important;
  }

  // 增加触摸友好的控件大小
  :deep(.el-input-number__decrease),
  :deep(.el-input-number__increase) {
    width: 40px;
    height: 40px;
  }

  :deep(.el-input-number .el-input__inner) {
    height: 40px;
    line-height: 40px;
  }

  // 时间选择器触摸优化
  :deep(.el-time-picker .el-input__inner) {
    height: 40px;
    line-height: 40px;
  }
}

// 代理运行状态指示器
.proxy-status-indicator {
  display: flex;
  align-items: center;
  gap: 8px;
}

.probing-tag {
  animation: probing-blink 1.5s ease-in-out infinite;
}

@keyframes probing-blink {
  0%, 100% { opacity: 1; }
  50% { opacity: 0.5; }
}

.flap-count {
  font-size: 12px;
  color: #909399;
}
</style>
