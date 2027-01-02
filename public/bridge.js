let STATE = null
let SELECTED_ACCOUNT_ID = ''
let SELECTED_SESS_ACCOUNT_ID = ''
let SELECTED_SESSION_ID = ''
let ACTIVE_SESS_SUBTAB = 'binding'
let PENDING_MIGRATE_TO = null
let CACHED_WORKSPACES = []
let CACHED_REMOTE_SESSIONS = []
let BATCH_MODE = false
const BATCH_SELECTED = new Set()
let REMOTE_CONTACTS_CACHE = { accountId: '', friends: [], groups: [], ok: false, detail: '' }
const ADD_CONTACTS_PICKED = new Set()

async function api(path, body) {
  const res = await fetch(path, {
    method: body ? 'POST' : 'GET',
    headers: body ? { 'Content-Type': 'application/json' } : undefined,
    body: body ? JSON.stringify(body) : undefined
  })
  return res.json()
}

function escapeHtml(s) {
  return String(s ?? '').replace(/[&<>"']/g, (m) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[m])
}

const ask = window.DSSNexus.confirmAction

const notify = (message) => ask(message, 'alert')
const requestText = (message, initial) => ask(message, 'prompt', initial)

const tabs = [
  ['overview', '概览与向导', 'nav'],
  ['accounts', '账号与工作区', 'network'],
  ['sessions', '会话与规则', 'chat'],
  ['tools', 'QQ 工具与表情', 'tools'],
  ['monitor', '实时流与日志', 'chart']
].map(([id, title, icon]) => ({ id, title, icon, nodes: [document.getElementById(`tab-${id}`)] }))
const terminal = window.DSSNexus.mount({
  title: 'QQ 桥接',
  themeKey: 'dss-qq-theme',
  tabs,
  toolbar: [document.querySelector('.top-actions')],
  extras: [document.getElementById('dlg-add-contacts')].filter(Boolean)
})
window.switchTab = function (id) {
  terminal.select(id)
}

function markChoice(key, value) {
  for (const button of document.querySelectorAll(`[data-${key}]`)) {
    const selected = button.dataset[key] === value
    button.classList.toggle('active', selected)
    button.setAttribute('aria-pressed', String(selected))
  }
}
window.switchSessSubtab = function (id) {
  ACTIVE_SESS_SUBTAB = id
  markChoice('subtab', id)
  renderSessionDetail()
}

window.switchMonTab = function (id) {
  markChoice('montab', id)
  document.getElementById('mon-stream-pane').style.display = id === 'stream' ? 'flex' : 'none'
  document.getElementById('mon-logs-pane').style.display = id === 'logs' ? 'flex' : 'none'
  document.getElementById('stream-controls').style.display = id === 'stream' ? 'flex' : 'none'
}

// ==================== WebSocket 实时推送 ====================
function connectWS() {
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:'
  const ws = new WebSocket(`${proto}//${location.host}/ws`)
  ws.onmessage = (ev) => {
    const msg = JSON.parse(ev.data)
    if (msg.type === 'state') {
      STATE = msg.data
      renderAll()
    } else if (msg.type === 'stream' && STATE) {
      STATE.liveStream.push(msg.data)
      if (STATE.liveStream.length > 250) STATE.liveStream.shift()
      renderLiveStream(false)
    } else if (msg.type === 'task' && STATE) {
      STATE.tasks = [msg.data, ...(STATE.tasks || []).filter((t) => t.taskId !== msg.data.taskId)]
      renderTasks()
    } else if (msg.type === 'diagnostic' && STATE) {
      STATE.diagnostics.unshift(msg.data)
      if (STATE.diagnostics.length > 80) STATE.diagnostics.pop()
      renderLogs()
    }
  }
  ws.onclose = () => setTimeout(connectWS, 1500)
}

async function refreshState() {
  STATE = await api('/api/state')
  renderAll()
}

function getSelectedAccount() {
  if (!STATE?.accounts?.length) return null
  return STATE.accounts.find((a) => a.accountId === SELECTED_ACCOUNT_ID) || STATE.accounts[0]
}
function getSelectedSession() {
  if (!STATE?.sessions?.length) return null
  return STATE.sessions.find((s) => s.sessionId === SELECTED_SESSION_ID) || STATE.sessions[0]
}

function renderAll() {
  if (!STATE) return
  SELECTED_ACCOUNT_ID = getSelectedAccount()?.accountId || ''
  SELECTED_SESSION_ID = getSelectedSession()?.sessionId || ''

  renderTopbar()
  renderOverview()
  renderAccounts()
  renderSessionList()
  renderSessionDetail()
  renderTools()
  renderStreamFilterOptions()
  renderLiveStream(false)
  renderLogs()
}

// ==================== 顶栏 ====================
function renderTopbar() {
  const acc = getSelectedAccount()
  const pill = document.getElementById('host-pill')
  if (acc) {
    const dotCls = !STATE.globalEnabled ? 'danger' : acc.connected ? 'ok' : 'off'
    const st = !STATE.globalEnabled ? '已急停' : acc.connected ? '在线' : '未连接'
    pill.innerHTML = `<span class="dot ${dotCls}"></span><span class="host-name">${escapeHtml(acc.botDisplayName || acc.remark)}</span> · ${st}`
  } else {
    pill.innerHTML = `<span class="dot off"></span> 尚未接入账号`
  }

  const emBtn = document.getElementById('emergency-btn')
  emBtn.textContent = STATE.globalEnabled ? '全局急停' : '恢复收发'
  emBtn.dataset.dssWhaleButton = STATE.globalEnabled ? 'danger' : 'outline'
  emBtn.className = STATE.globalEnabled ? 'btn danger sm' : 'btn ok sm'

  tabs[0].count = STATE.pendingApprovals.filter((a) => a.status === 'pending').length || undefined
  tabs[1].count = STATE.accounts.length
  tabs[2].count = STATE.sessions.filter((s) => s.open).length
  terminal.refresh()

  const tzBtn = document.getElementById('tz-btn')
  if (tzBtn) tzBtn.textContent = `${STATE.timezone}`
  const stEl = document.getElementById('stream-toggle')
  if (stEl) stEl.checked = STATE.liveStreamEnabled
}

// ==================== 1. 概览 ====================
function renderOverview() {
  const hasAcc = STATE.accounts.length > 0
  const hasConn = STATE.accounts.some((a) => a.connected)
  const hasWs = STATE.accounts.some((a) => a.workspaceName || a.workspaceDir)
  const hasOwner = STATE.accounts.some((a) => Object.keys(a.ownerBindings || {}).length > 0)
  const openCount = STATE.sessions.filter((s) => s.open).length

  const steps = [
    {
      n: 1,
      done: hasConn,
      title: '连接 QQ 机器人',
      desc: hasConn ? '已在线收发 QQ 消息' : hasAcc ? '账号已建，点击去连接' : '添加账号并连上 OneBot / 官方 QQ',
      tab: 'accounts'
    },
    { n: 2, done: hasWs && hasAcc, title: '绑定宿主工作区', desc: hasWs ? '已选定宿主工作区，/new 自动归位' : '拉取 DSH 工作区列表并选定', tab: 'accounts' },
    { n: 3, done: hasOwner, title: '核实本人 QQ', desc: hasOwner ? '已识别本人，群聊与斜杠命令已保护' : '填你的 QQ 号与称呼，防止叫错网名', tab: 'accounts' },
    {
      n: 4,
      done: openCount > 0,
      title: '开放私聊或群聊',
      desc: openCount > 0 ? `已开放 ${openCount} 个会话` : '默认全关闭，点开要聊天的私聊或群',
      tab: 'sessions'
    }
  ]
  document.getElementById('onboarding-steps').innerHTML = steps
    .map(
      (s) => `
        <button type="button" class="dss-setting-row step-link" onclick="switchTab('${s.tab}')">
          <span class="step-num">${s.done ? '✓' : s.n}</span>
          <span class="dss-setting-info">
            <span class="dss-setting-title">${s.title}</span>
            <span class="dss-setting-hint">${s.desc}</span>
          </span>
          <span class="badge ${s.done ? 'ok' : ''}">${s.done ? '已完成' : '待设置'}</span>
        </button>
      `
    )
    .join('')

  document.getElementById('ov-topology').innerHTML = STATE.accounts.length
    ? STATE.accounts
        .map((a) => {
          const openSess = STATE.sessions.filter((s) => s.accountId === a.accountId && s.open)
          return `
          <div class="subpanel stack-sm">
            <div class="row" style="justify-content:space-between;">
              <strong>${escapeHtml(a.botDisplayName || a.remark)}</strong>
              <span class="badge ${a.connected ? 'ok' : 'warn'}">${a.connected ? '在线' : '未连接'}</span>
            </div>
            <div class="muted">工作区：<strong>${escapeHtml(a.workspaceName || a.workspaceDir || '未绑定')}</strong> · 开放会话 ${openSess.length} 个</div>
            ${openSess.length ? `<div class="chip-wrap">${openSess.map((s) => `<span class="badge accent">${escapeHtml(s.remark || s.name)} → ${escapeHtml(s.hostBinding?.hostSessionTitle || '首句自动建')}</span>`).join('')}</div>` : ''}
          </div>
        `
        })
        .join('')
    : '<div class="muted">暂无账号，点击上方「1 · 连接 QQ 机器人」开始配置。</div>'

  const pending = STATE.pendingApprovals.filter((a) => a.status === 'pending')
  document.getElementById('approvals-list').innerHTML = pending.length
    ? pending
        .map(
          (p) => `
        <div class="subpanel row" style="justify-content:space-between;">
          <div>
            <strong>${escapeHtml(p.groupName)}</strong> <span class="muted">(${escapeHtml(p.channelId)})</span>
            <div class="muted">由本人 ${escapeHtml(p.requestedBy)} 发起申请</div>
          </div>
          <div class="row">
            <button class="btn ok sm" onclick="decideApproval('${p.requestId}', true, 'close-group')">同意（熟人群）</button>
            <button class="btn sm" onclick="decideApproval('${p.requestId}', true, 'normal-group')">同意（普通群）</button>
            <button class="btn danger sm" onclick="decideApproval('${p.requestId}', false)">拒绝</button>
          </div>
        </div>
      `
        )
        .join('')
    : '<div class="muted">暂无待处理的群放行申请。</div>'
}

// ==================== 2. 账号与工作区 ====================
window.selectAccount = function (id) {
  SELECTED_ACCOUNT_ID = id
  renderAccounts()
  renderTopbar()
  document.querySelector('#account-list [aria-pressed="true"]')?.focus({ preventScroll: true })
}
function renderAccounts() {
  document.getElementById('account-list').innerHTML = STATE.accounts.length
    ? STATE.accounts
        .map(
          (a) => `
        <div class="list-item">
          <button type="button" class="row" aria-pressed="${a.accountId === SELECTED_ACCOUNT_ID}" data-account="${escapeHtml(a.accountId)}" onclick="selectAccount(this.dataset.account)">
            <span class="row" style="justify-content:space-between;">
              <strong style="font-size:13.5px;">${escapeHtml(a.remark || a.botDisplayName)}</strong>
              <span class="badge ${a.connected ? 'ok' : ''}">${a.connected ? '在线' : '离线'}</span>
            </span>
            <span class="muted">${a.adapterKind === 'official-qq-sdk' ? '官方 QQ SDK' : 'OneBot v11'} · ${escapeHtml(a.workspaceName || '未选工作区')}</span>
          </button>
        </div>
      `
        )
        .join('')
    : '<div class="muted" style="padding:8px 4px;">暂无账号</div>'

  const acc = getSelectedAccount()
  document.getElementById('account-empty-hint').style.display = acc ? 'none' : 'block'
  document.getElementById('account-detail-wrap').style.display = acc ? 'flex' : 'none'
  if (!acc) return

  document.getElementById('acc-title').textContent = `${acc.remark}（${acc.botDisplayName || acc.botSelfId}）`
  const cb = document.getElementById('acc-conn-badge')
  cb.className = `badge ${acc.connected ? 'ok' : 'warn'}`
  cb.textContent = acc.connected ? '已连接' : '未连接'
  document.getElementById('acc-sub').textContent =
    `${acc.adapterKind === 'official-qq-sdk' ? '腾讯官方 QQ SDK' : '外部 OneBot v11'} · 账号 ${acc.botSelfId || '待核验'}`
  document.getElementById('btn-toggle-acc-pause').textContent = acc.paused ? '恢复账号' : '暂停'
  document.getElementById('acc-autoreconnect').checked = acc.autoReconnect !== false

  const isOfficial = acc.adapterKind === 'official-qq-sdk'
  document.getElementById('onebot-panel').style.display = isOfficial ? 'none' : 'flex'
  document.getElementById('official-panel').style.display = isOfficial ? 'flex' : 'none'

  const obUrl = document.getElementById('ob-url')
  const obBot = document.getElementById('ob-botid')
  const obMedia = document.getElementById('ob-media')
  if (acc.onebotConfig) {
    if (document.activeElement !== obUrl) obUrl.value = acc.onebotConfig.wsUrl || 'ws://127.0.0.1:3001'
    if (document.activeElement !== obBot) obBot.value = acc.onebotConfig.expectedBotId || acc.botSelfId || ''
    obMedia.value = acc.onebotConfig.mediaDeliveryMode || 'upload-base64'
  } else if (document.activeElement !== obBot && !obBot.value) {
    obBot.value = acc.botSelfId || ''
  }
  if (acc.officialSdkConfig) {
    const aq = document.getElementById('oq-appid')
    if (document.activeElement !== aq) aq.value = acc.officialSdkConfig.appId || ''
    document.getElementById('oq-sandbox').checked = Boolean(acc.officialSdkConfig.sandboxMode)
  }

  const wsCur = document.getElementById('acc-ws-current')
  wsCur.textContent = acc.workspaceName ? `${acc.workspaceName}（${acc.workspaceDir}）` : acc.workspaceDir || '尚未绑定'
  const wsIn = document.getElementById('acc-workspace-input')
  if (wsIn && document.activeElement !== wsIn) wsIn.value = acc.workspaceDir || ''
  const dshcUrl = document.getElementById('real-dshc-url')
  if (dshcUrl && document.activeElement !== dshcUrl && STATE.realDriverConfigs?.dshConnector?.endpointUrl) {
    dshcUrl.value = STATE.realDriverConfigs.dshConnector.endpointUrl
  }
  const codexCmd = document.getElementById('real-codex-cmd')
  if (codexCmd && document.activeElement !== codexCmd) codexCmd.value = STATE.realDriverConfigs?.codex?.command || 'auto'

  // 切换对应宿主专属配置区
  const activeDrv = STATE.drivers.find((d) => d.driverId === acc.driverId)
  const badgeEl = document.getElementById('acc-active-host-badge')
  if (badgeEl) badgeEl.textContent = activeDrv?.displayName || acc.driverId
  document.getElementById('host-cfg-dsh-connector').style.display = acc.driverId === 'dsh-desktop-connector' ? 'flex' : 'none'
  document.getElementById('host-cfg-codex').style.display = acc.driverId === 'codex-real-app-server' ? 'flex' : 'none'
  const probeBtn = document.getElementById('btn-probe-active-host')
  if (probeBtn) probeBtn.textContent = acc.driverId === 'codex-real-app-server' ? '探测 Codex Desktop' : '探测 DSH Desktop'
  const codexHint = document.getElementById('codex-detected-hint')
  const detBin = STATE.realDriverConfigs?.codex?.detectedBinary
  if (codexHint && detBin) {
    codexHint.innerHTML = `✓ 已自动检测到本机 Codex Desktop 内核：<code class="notranslate" translate="no">${escapeHtml(detBin)}</code>`
  }

  const shortNameMap = {
    'dsh-desktop-connector': 'DSH Desktop',
    'codex-real-app-server': 'Codex Desktop'
  }
  document.getElementById('driver-cards').innerHTML = STATE.drivers
    .map((d) => {
      const cur = d.driverId === acc.driverId
      const p = STATE.driverProbes?.[d.driverId]
      return `
          <div class="host-card ${cur ? 'active' : ''}">
            <div class="stack-sm" style="gap:6px;">
              <div class="row" style="justify-content:space-between;">
                <span class="host-card-title">${escapeHtml(shortNameMap[d.driverId] || d.displayName)}</span>
                ${p ? `<span class="badge ${p.online ? 'ok' : 'warn'}">${p.online ? '在线' : '离线'}</span>` : cur ? '<span class="badge ok">当前</span>' : ''}
              </div>
              <div class="host-card-desc">${escapeHtml(p?.reason || d.notes)}</div>
            </div>
            <div class="row" style="justify-content:space-between;">
              <button class="btn xs" onclick="probeDriver('${d.driverId}')">探测</button>
              ${cur ? '<span class="badge accent">✓ 使用中</span>' : `<button class="btn primary xs" onclick="previewMigration('${d.driverId}')">切换到此宿主</button>`}
            </div>
          </div>
        `
    })
    .join('')

  const ownerNameEl = document.getElementById('owner-name-input')
  if (ownerNameEl && document.activeElement !== ownerNameEl) ownerNameEl.value = acc.ownerDisplayName || ''
  const ownerEntries = Object.entries(acc.ownerBindings || {})
  const nameBadge = acc.ownerDisplayName
    ? `<span class="badge purple">称呼：${escapeHtml(acc.ownerDisplayName)}</span>`
    : `<span class="badge">称呼：沿用宿主默认</span>`
  document.getElementById('acc-owner-summary').innerHTML = ownerEntries.length
    ? nameBadge +
      ownerEntries
        .map(
          ([k, v]) =>
            `<span class="badge ok">${k === 'private' ? '本人 QQ' : `群 ${escapeHtml(k)}`}: ${escapeHtml(v)} <button type="button" class="dss-icon-btn" aria-label="解绑${escapeHtml(v)}" data-account="${escapeHtml(acc.accountId)}" value="${escapeHtml(k)}" onclick="unbindOwner(this.dataset.account,this.value)">×</button></span>`
        )
        .join('')
    : '<span class="muted">尚未绑定本人 QQ（建议绑定，群聊才能识别你并启用 /new 等本人命令）</span>'
  const activeCode = STATE.activeBindChallenges.filter((c) => c.accountId === acc.accountId).slice(-1)[0]
  document.getElementById('bind-code-display').innerHTML = activeCode ? `<span class="code-box">${activeCode.code}</span>` : ''

  // 填充账号级默认设置表单
  for (const [id, key] of [
    ['def-image-workflow', 'approvedImageWorkflow'],
    ['def-video-workflow', 'approvedVideoWorkflow']
  ]) {
    const field = document.getElementById(id)
    if (field && document.activeElement !== field) field.value = acc.capabilities?.[key] || ''
  }
  const gd = acc.defaults?.group
  const pd = acc.defaults?.private
  if (gd) {
    const el = (id) => document.getElementById(id)
    if (el('def-grp-mode')) el('def-grp-mode').value = gd.participationMode || 'continuous'
    if (el('def-grp-react')) el('def-grp-react').value = String(Boolean(gd.reactionOnMention))
    if (el('def-grp-long')) el('def-grp-long').value = gd.longText || 'single'
    if (el('def-grp-vision')) el('def-grp-vision').value = String(Boolean(gd.visionAutoUnderstand))
    if (el('def-grp-rate') && document.activeElement !== el('def-grp-rate')) el('def-grp-rate').value = String(gd.rateLimitPerMinute ?? 0)
  }
  if (pd) {
    const el = (id) => document.getElementById(id)
    if (el('def-pri-react')) el('def-pri-react').value = String(Boolean(pd.reactionOnMention))
    if (el('def-pri-long')) el('def-pri-long').value = pd.longText || 'single'
    if (el('def-pri-multi')) el('def-pri-multi').value = String(Boolean(pd.multiStepReply))
    if (el('def-pri-vision')) el('def-pri-vision').value = String(Boolean(pd.visionAutoUnderstand))
    if (el('def-pri-wait') && document.activeElement !== el('def-pri-wait')) el('def-pri-wait').value = String(pd.baseWaitSec ?? 3)
  }
}

// ==================== 3. 会话与规则 ====================
function syncSessionAccountFilter() {
  const sel = document.getElementById('sess-account-filter')
  if (!sel || !STATE) return
  const accounts = STATE.accounts || []
  if (!accounts.length) {
    SELECTED_SESS_ACCOUNT_ID = ''
    sel.innerHTML = '<option value="">请先添加机器人账号</option>'
    return
  }
  const validIds = new Set(accounts.map((a) => a.accountId))
  if (
    !SELECTED_SESS_ACCOUNT_ID ||
    (SELECTED_SESS_ACCOUNT_ID !== '__all__' && !validIds.has(SELECTED_SESS_ACCOUNT_ID))
  ) {
    SELECTED_SESS_ACCOUNT_ID =
      SELECTED_ACCOUNT_ID && validIds.has(SELECTED_ACCOUNT_ID) ? SELECTED_ACCOUNT_ID : accounts[0].accountId
  }
  const opts = accounts.map(
    (a) =>
      `<option value="${escapeHtml(a.accountId)}">${escapeHtml(a.botDisplayName || a.remark || a.botSelfId || a.accountId)} (${a.connected ? '在线' : '离线'})</option>`,
  )
  if (accounts.length > 1) {
    opts.push('<option value="__all__">全部账号</option>')
  }
  sel.innerHTML = opts.join('')
  sel.value = SELECTED_SESS_ACCOUNT_ID
}

window.onSessionAccountFilterChange = function () {
  const sel = document.getElementById('sess-account-filter')
  SELECTED_SESS_ACCOUNT_ID = sel ? sel.value : ''
  BATCH_SELECTED.clear()
  renderSessionList()
  renderSessionDetail()
}

function getSelectedSessionAccount() {
  const accounts = STATE?.accounts || []
  if (SELECTED_SESS_ACCOUNT_ID && SELECTED_SESS_ACCOUNT_ID !== '__all__') {
    const found = accounts.find((a) => a.accountId === SELECTED_SESS_ACCOUNT_ID)
    if (found) return found
  }
  return getSelectedAccount() || accounts[0] || null
}

function getFilteredSessions() {
  const q = (document.getElementById('sess-search')?.value || '').trim().toLowerCase()
  const flt = document.getElementById('sess-filter')?.value || 'all'
  const grp = document.getElementById('sess-group-filter')?.value || ''
  return [...STATE.sessions]
    .filter((s) => {
      if (SELECTED_SESS_ACCOUNT_ID && SELECTED_SESS_ACCOUNT_ID !== '__all__' && s.accountId !== SELECTED_SESS_ACCOUNT_ID) {
        return false
      }
      if (flt === 'fav' && !s.favorite) return false
      if (flt === 'open' && !s.open) return false
      if (flt === 'closed' && s.open) return false
      if (flt === 'group' && s.channelType !== 'group') return false
      if (flt === 'private' && s.channelType !== 'private') return false
      if (grp && (s.groupTag || '') !== grp) return false
      if (q && !`${s.name} ${s.remark || ''} ${s.groupTag || ''} ${s.channelId}`.toLowerCase().includes(q)) return false
      return true
    })
    .sort((a, b) => {
      if (Boolean(b.favorite) !== Boolean(a.favorite)) return b.favorite ? 1 : -1
      if (b.open !== a.open) return b.open ? 1 : -1
      return (a.remark || a.name).localeCompare(b.remark || b.name, 'zh-CN')
    })
}

window.selectSession = function (id) {
  SELECTED_SESSION_ID = id
  renderSessionList()
  renderSessionDetail()
  document.querySelector('#session-list [aria-pressed="true"]')?.focus({ preventScroll: true })
}
function renderSessionList() {
  syncSessionAccountFilter()
  // 更新分组筛选下拉
  const grpSel = document.getElementById('sess-group-filter')
  if (grpSel) {
    const curVal = grpSel.value
    const scopedSessions =
      SELECTED_SESS_ACCOUNT_ID && SELECTED_SESS_ACCOUNT_ID !== '__all__'
        ? STATE.sessions.filter((s) => s.accountId === SELECTED_SESS_ACCOUNT_ID)
        : STATE.sessions
    const tags = Array.from(new Set(scopedSessions.map((s) => s.groupTag).filter(Boolean)))
    grpSel.innerHTML = `<option value="">全部分组</option>${tags.map((t) => `<option value="${escapeHtml(t)}">${escapeHtml(t)}</option>`).join('')}`
    grpSel.value = tags.includes(curVal) ? curVal : ''
  }

  const showAccBadge = SELECTED_SESS_ACCOUNT_ID === '__all__'
  const accMap = new Map((STATE.accounts || []).map((a) => [a.accountId, a.botDisplayName || a.remark || a.botSelfId || a.accountId]))
  const list = getFilteredSessions()
  const cur = getSelectedSession()
  document.getElementById('session-list').innerHTML = list.length
    ? list
        .map((s) => {
          const b = s.hostBinding
          const displayName = s.remark ? `${s.remark}` : s.name
          const checked = BATCH_SELECTED.has(s.sessionId) ? 'checked' : ''
          const accBadge = showAccBadge ? `<span class="badge">${escapeHtml(accMap.get(s.accountId) || s.accountId)}</span>` : ''
          return `
          <div class="list-item">
            ${BATCH_MODE ? `<input type="checkbox" ${checked} aria-label="勾选${escapeHtml(displayName)}" value="${escapeHtml(s.sessionId)}" onchange="toggleBatchItem(this.value)" />` : ''}
            <button type="button" class="row" aria-pressed="${s.sessionId === cur?.sessionId}" data-session="${escapeHtml(s.sessionId)}" onclick="selectSession(this.dataset.session)">
              <span class="row-nowrap" style="justify-content:space-between;">
                <span class="row-nowrap" style="min-width:0;overflow:hidden;">
                  ${s.favorite ? '<svg width="14" height="14" viewBox="0 0 24 24" fill="var(--warn)" aria-label="已收藏"><use href="#favorite-path"/></svg>' : ''}
                  <strong style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${escapeHtml(displayName)}</strong>
                </span>
                <span class="badge ${s.open ? 'ok' : ''}">${s.open ? '开放' : '关闭'}</span>
              </span>
              <span class="row-nowrap muted" style="justify-content:space-between;margin-top:4px;">
                <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${b?.hostSessionId ? escapeHtml(b.hostSessionTitle || '已绑宿主会话') : '○首句自动建'}</span>
                <span class="row-nowrap" style="gap:4px;">${accBadge}${s.groupTag ? `<span class="badge">${escapeHtml(s.groupTag)}</span>` : `<span>${s.channelType === 'group' ? '群' : '私聊'}</span>`}</span>
              </span>
            </button>
          </div>
        `
        })
        .join('')
    : '<div class="muted" style="padding:12px 4px;">没有匹配的会话，可点上方「+ 添加」从 QQ 导入</div>'

  const lbl = document.getElementById('batch-count-label')
  if (lbl) lbl.textContent = `已选 ${BATCH_SELECTED.size} 个会话`
}

function renderSettingRow(session, { title, desc, key, controlHtml }) {
  const field = session.resolved[key]
  const isOverridden = field?.source === 'session-override'
  const srcBadge = isOverridden
    ? `<span class="badge purple">本会话覆盖</span>`
    : field?.source === 'template'
      ? `<span class="badge accent">${escapeHtml(field.sourceLabel)}</span>`
      : `<span class="badge">默认</span>`
  const warnHtml = field?.degradedReason ? `<div class="setting-warn">注意：${escapeHtml(field.degradedReason)}</div>` : ''
  const resetBtn = isOverridden
    ? `<button class="btn xs ghost" onclick="clearOverride('${session.sessionId}','${key}')" aria-label="重置${title}" title="恢复跟随上级模板或默认">重置</button>`
    : ''
  return `
        <div class="dss-setting-row">
          <div class="dss-setting-info">
            <div class="dss-setting-title">${title} ${srcBadge}</div>
            ${desc ? `<div class="dss-setting-hint">${desc}</div>` : ''}
            ${warnHtml}
          </div>
          <div class="dss-setting-control" role="group" aria-label="${title}">
            ${controlHtml}
            ${resetBtn}
          </div>
        </div>
      `
}

function selectBool(sessionId, key, val) {
  return `<select onchange="setOverride('${sessionId}','${key}',this.value==='true')"><option value="true" ${val ? 'selected' : ''}>开启</option><option value="false" ${!val ? 'selected' : ''}>关闭</option></select>`
}

function renderSessionDetail() {
  const s = getSelectedSession()
  document.getElementById('session-empty-hint').style.display = s ? 'none' : 'block'
  document.getElementById('session-detail-wrap').style.display = s ? 'flex' : 'none'
  if (!s) return

  const favBtn = document.getElementById('sess-fav-btn')
  favBtn.setAttribute('aria-pressed', String(!!s.favorite))
  favBtn.classList.toggle('on', !!s.favorite)
  favBtn.querySelector('svg').setAttribute('fill', s.favorite ? 'currentColor' : 'none')
  document.getElementById('sess-title').textContent = s.remark ? `${s.remark}（${s.name}）` : s.name
  document.getElementById('sess-type-badge').textContent = s.channelType === 'group' ? 'QQ 群聊' : 'QQ 私聊'
  document.getElementById('sess-id-label').textContent = s.sessionId

  const remEl = document.getElementById('sess-remark-in')
  const grpEl = document.getElementById('sess-grouptag-in')
  if (document.activeElement !== remEl) remEl.value = s.remark || ''
  if (document.activeElement !== grpEl) grpEl.value = s.groupTag || ''

  document.getElementById('cfg-template-select').value = s.templateId || ''
  const btnOpen = document.getElementById('btn-toggle-open')
  btnOpen.textContent = s.open ? '✓ 已开放' : '未开放'
  btnOpen.title = s.open ? '当前已开放，点击关闭' : '当前未开放，点击开放'
  btnOpen.dataset.dssWhaleButton = s.open ? 'outline' : 'primary'

  const acc = STATE.accounts.find((a) => a.accountId === s.accountId)
  const r = s.resolved
  const box = document.getElementById('sess-subtab-content')

  if (ACTIVE_SESS_SUBTAB === 'binding') {
    const b = s.hostBinding
    const effectiveDrvId = s.driverId || acc?.driverId || 'dsh-desktop-connector'
    const effectiveDrv = STATE.drivers.find((d) => d.driverId === effectiveDrvId)
    box.innerHTML = `
          <div class="col" style="gap:14px;">
            <div class="subpanel row" style="justify-content:space-between;">
              <div class="stack-sm" style="gap:4px;">
                <span class="muted">当前绑定的宿主与会话</span>
                <strong style="font-size:15px;color:var(--accent);">${b?.hostSessionId ? escapeHtml(b.hostSessionTitle || '已绑定宿主会话') : '尚未绑定（发第一条消息自动新建）'}</strong>
                <span class="muted">负责宿主：<strong>${escapeHtml(effectiveDrv?.displayName || effectiveDrvId)}</strong>${s.driverId ? '（本会话单独指定）' : '（跟随账号默认）'} · 工作区：<strong>${escapeHtml(acc?.workspaceName || acc?.workspaceDir || '默认')}</strong> · 已聊 ${b?.turnCount || 0} 轮</span>
              </div>
              <span class="badge ${b?.hostSessionId ? 'ok' : 'warn'}">${b?.hostSessionId ? '已绑定' : '自动建'}</span>
            </div>

            <div class="subpanel row" style="justify-content:space-between;">
              <div>
                <strong style="font-size:13.5px;">多宿主路由：为当前会话单独指定宿主（可选）</strong>
                <div class="muted">同一 QQ 号可以让私聊/熟人群连 DSH Desktop，工作群连 Codex Desktop，互不冲突。</div>
              </div>
              <select aria-label="当前会话宿主" style="width:230px;" onchange="setSessionDriver('${s.sessionId}', this.value)">
                <option value="" ${!s.driverId ? 'selected' : ''}>跟随账号默认宿主</option>
                ${STATE.drivers.map((d) => `<option value="${escapeHtml(d.driverId)}" ${s.driverId === d.driverId ? 'selected' : ''}>单独使用：${escapeHtml(d.displayName)}</option>`).join('')}
              </select>
            </div>

            <div class="subpanel col">
              <div class="row" style="justify-content:space-between;">
                <strong style="font-size:13.5px;">从宿主选择已有会话（按真实名称）或一键新建</strong>
                <div class="row">
                  <button class="btn primary sm" onclick="loadRemoteHostSessions('${s.accountId}')">拉取会话列表</button>
                  <button class="btn sm" onclick="bindHostSession('${s.sessionId}', true)">在工作区新建</button>
                  <button class="btn danger sm" onclick="resetHostSession('${s.sessionId}')">解绑</button>
                </div>
              </div>
              <div id="remote-host-sessions-box" class="muted">点右上角「拉取会话列表」，即可按名称选定 DSH Desktop 或 Codex Desktop 里现有的会话。</div>
              <div id="bind-host-feedback" class="muted"></div>
              <details class="fold">
                <summary>备选：查看底层 Session ID 或手动输入 ID</summary>
                <div class="fold-body col">
                  <div class="muted">当前底层 ID：<code class="notranslate" translate="no">${escapeHtml(b?.hostSessionId || '未分配')}</code></div>
                  <div class="row">
                    <input type="text" id="bind-host-sid-input" placeholder="粘贴宿主 Session ID" style="flex:1;" />
                    <button class="btn sm" onclick="bindHostSession('${s.sessionId}', false)">按 ID 绑定</button>
                  </div>
                </div>
              </details>
            </div>
          </div>
        `
    if (CACHED_REMOTE_SESSIONS.length) renderRemoteSessionDropdown(s.sessionId)
  } else if (ACTIVE_SESS_SUBTAB === 'pacing') {
    const trig = r.triggers.effectiveValue
    box.innerHTML = `
          <div class="dss-setting-list">
            ${renderSettingRow(s, {
              title: '群内参与方式',
              desc: '控制什么时候接话。「连续交流」回复后自动接 90 秒追问；「自然参与」在冷却间隔内顺着话题搭话。',
              key: 'participationMode',
              controlHtml: `<select onchange="setOverride('${s.sessionId}','participationMode',this.value)">
                <option value="silent" ${r.participationMode.effectiveValue === 'silent' ? 'selected' : ''}>完全静默</option>
                <option value="mention" ${r.participationMode.effectiveValue === 'mention' ? 'selected' : ''}>点名才回应</option>
                <option value="continuous" ${r.participationMode.effectiveValue === 'continuous' ? 'selected' : ''}>连续交流（推荐）</option>
                <option value="natural" ${r.participationMode.effectiveValue === 'natural' ? 'selected' : ''}>自然参与</option>
              </select>`
            })}
            ${renderSettingRow(s, {
              title: '点名触发条件',
              desc: '勾选命中的任意一种方式即可触发接话。',
              key: 'triggers',
              controlHtml: `<div class="row" style="gap:10px;">
                <label class="muted row-nowrap"><input type="checkbox" ${trig.atBot ? 'checked' : ''} onchange="toggleTrigger('${s.sessionId}','atBot',this.checked)"> @机器人</label>
                <label class="muted row-nowrap"><input type="checkbox" ${trig.replyBot ? 'checked' : ''} onchange="toggleTrigger('${s.sessionId}','replyBot',this.checked)"> 回复消息</label>
                <label class="muted row-nowrap"><input type="checkbox" ${trig.wakeWords ? 'checked' : ''} onchange="toggleTrigger('${s.sessionId}','wakeWords',this.checked)"> 句首叫名字</label>
                <label class="muted row-nowrap"><input type="checkbox" ${trig.poke ? 'checked' : ''} onchange="toggleTrigger('${s.sessionId}','poke',this.checked)"> 戳一戳</label>
              </div>`
            })}
            ${renderTagSettingRow({
              sessionId: s.sessionId,
              key: 'wakeWordList',
              title: '句首唤醒词',
              desc: '仅认发言人自己在句首直接呼叫的名字。输入词后按「回车」或点右侧按钮即可添加，点词上的 × 直接删除。',
              field: r.wakeWordList,
              placeholder: '输入唤醒词后按回车添加（如 星见）...'
            })}
            ${renderSettingRow(s, {
              title: '连发合并等待',
              desc: '「跟随语速」自动学习对方连发停顿，多条碎句合并成一轮送给宿主，并支持撤回更正。',
              key: 'waitMode',
              controlHtml: `<select onchange="setOverride('${s.sessionId}','waitMode',this.value)">
                <option value="adaptive" ${r.waitMode.effectiveValue === 'adaptive' ? 'selected' : ''}>跟随语速（默认）</option>
                <option value="fixed" ${r.waitMode.effectiveValue === 'fixed' ? 'selected' : ''}>固定等待</option>
                <option value="instant" ${r.waitMode.effectiveValue === 'instant' ? 'selected' : ''}>立即提交</option>
              </select>`
            })}
            ${renderSettingRow(s, {
              title: '触发时自动贴 QQ 表情确认',
              desc: '命中点名或触发条件后，0.2 秒内先给原消息贴一个小表情（如 ），让对方知道听见了。',
              key: 'reactionOnMention',
              controlHtml: `${selectBool(s.sessionId, 'reactionOnMention', r.reactionOnMention.effectiveValue)}
                <select aria-label="自动确认表情" onchange="setOverride('${s.sessionId}','reactionEmojiId',this.value)">
                  <option value="128064" ${r.reactionEmojiId.effectiveValue === '128064' ? 'selected' : ''}>👀 正在看</option>
                  <option value="10024" ${r.reactionEmojiId.effectiveValue === '10024' ? 'selected' : ''}>✨ 收到</option>
                  <option value="124" ${r.reactionEmojiId.effectiveValue === '124' ? 'selected' : ''}>👌 OK</option>
                  <option value="76" ${r.reactionEmojiId.effectiveValue === '76' ? 'selected' : ''}>👍 赞</option>
                </select>`
            })}
            ${renderSettingRow(s, {
              title: '多步骤实时先发过渡句',
              desc: 'Agent 调工具或画图耗时较长时，每干完一小步立刻先发过渡话到 QQ，避免干等。',
              key: 'multiStepReply',
              controlHtml: selectBool(s.sessionId, 'multiStepReply', r.multiStepReply.effectiveValue)
            })}
            ${renderSettingRow(s, {
              title: '自然参与活跃度',
              desc: '仅在「自然参与」模式下生效：一键控制插话积极度、热聊续聊轮数与冷场自动降温退避节奏。',
              key: 'naturalActivityLevel',
              controlHtml: `<select onchange="setOverride('${s.sessionId}','naturalActivityLevel',this.value)">
                <option value="lurker" ${r.naturalActivityLevel.effectiveValue === 'lurker' ? 'selected' : ''}>潜水观察（克制，戳中好梗才冒泡）</option>
                <option value="casual" ${r.naturalActivityLevel.effectiveValue === 'casual' ? 'selected' : ''}>熟人群友（推荐，自然读空气接梗）</option>
                <option value="lively" ${r.naturalActivityLevel.effectiveValue === 'lively' ? 'selected' : ''}>气氛担当（活跃，爱接话爱斗图）</option>
              </select>`
            })}
            ${renderSettingRow(s, {
              title: '群友互 @ / 一对一回复避让',
              desc: '「自然参与」读空气开关：群友互相 @ 或一对一回复他人时自动避让不抢话（仅默默收进上下文）。',
              key: 'naturalAvoidPeerChat',
              controlHtml: selectBool(s.sessionId, 'naturalAvoidPeerChat', r.naturalAvoidPeerChat.effectiveValue)
            })}
            ${renderSettingRow(s, {
              title: '轻量化自然插话（去客服味）',
              desc: '自然插话时不贴「收到」表情、不强行引用原消息、不 @ 发言人，允许只发表情包/贴表情，并自动短气泡轻排版。',
              key: 'naturalLightStyle',
              controlHtml: selectBool(s.sessionId, 'naturalLightStyle', r.naturalLightStyle.effectiveValue)
            })}
            ${renderTagSettingRow({
              sessionId: s.sessionId,
              key: 'naturalTopics',
              title: '自然参与关注话题词',
              desc: '仅在「自然参与」模式下生效：添加关心的话题词后，命中才顺嘴搭话；留空则按活跃度档位与互动语气自然判断。',
              field: r.naturalTopics,
              placeholder: '输入话题词后按回车添加（如 画图、星空）...'
            })}
            ${renderSettingRow(s, {
              title: '空 @ 等待补句',
              desc: '只发了 @机器人 没正文时，等待同一人补下一句的秒数（0 表示关闭）。',
              key: 'emptyAtWaitSec',
              controlHtml: `<input type="number" min="0" max="30" value="${r.emptyAtWaitSec.effectiveValue}" style="width:76px;" onchange="setOverride('${s.sessionId}','emptyAtWaitSec',Number(this.value))" /><span class="muted">秒</span>`
            })}
            ${renderSettingRow(s, {
              title: '免打扰时段',
              desc: `当前时区 ${STATE.timezone}，时段内不主动接话，本人叫停仍生效。`,
              key: 'dndEnabled',
              controlHtml: `${selectBool(s.sessionId, 'dndEnabled', r.dndEnabled.effectiveValue)}
                <span class="dnd-times">
                  <input type="text" aria-label="免打扰开始时间" value="${escapeHtml(r.dndStart.effectiveValue)}" onchange="setOverride('${s.sessionId}','dndStart',this.value)" />
                  <span class="muted">至</span>
                  <input type="text" aria-label="免打扰结束时间" value="${escapeHtml(r.dndEnd.effectiveValue)}" onchange="setOverride('${s.sessionId}','dndEnd',this.value)" />
                </span>`
            })}
          </div>

          <details class="fold" style="margin-top:12px;">
            <summary>高级节奏、跟聊窗口与限频参数</summary>
            <div class="fold-body" style="padding:0;">
              <div class="dss-setting-list" style="border:none;border-radius:0;">
                ${renderSettingRow(s, {
                  title: '连发合并基础停顿',
                  desc: '同一人连发碎句时的基础等待秒数（自适应语速会在此基础上动态微调）。',
                  key: 'baseWaitSec',
                  controlHtml: `<input type="number" min="0" max="20" value="${r.baseWaitSec.effectiveValue}" style="width:76px;" onchange="setOverride('${s.sessionId}','baseWaitSec',Number(this.value))" /><span class="muted">秒</span>`
                })}
                ${renderSettingRow(s, {
                  title: '连续交流跟聊窗口',
                  desc: '首次回复后允许同一人免 @ 直接追问的时长与最多轮数。',
                  key: 'followUpWindowSec',
                  controlHtml: `<input type="number" min="10" max="600" value="${r.followUpWindowSec.effectiveValue}" style="width:76px;" onchange="setOverride('${s.sessionId}','followUpWindowSec',Number(this.value))" /><span class="muted">秒 / 最多</span>
                    <input type="number" aria-label="连续交流最多轮数" min="1" max="10" value="${r.followUpMaxTurns.effectiveValue}" style="width:64px;" onchange="setOverride('${s.sessionId}','followUpMaxTurns',Number(this.value))" /><span class="muted">轮</span>`
                })}
                ${renderSettingRow(s, {
                  title: '自然参与取材、防抖与冷却',
                  desc: '暂存窗口与条数；防抖停顿（等群友聊完一小波停顿几秒再插话，0=不防抖）；冷却间隔（0=不限，连续冷场会自动指数降温）。',
                  key: 'naturalIntervalMin',
                  controlHtml: `<input type="number" aria-label="自然参与取材秒数" min="15" max="600" value="${r.naturalWindowSec.effectiveValue}" style="width:62px;" onchange="setOverride('${s.sessionId}','naturalWindowSec',Number(this.value))" /><span class="muted">秒 ·</span>
                    <input type="number" aria-label="自然参与取材条数" min="2" max="20" value="${r.naturalMaxMsgs.effectiveValue}" style="width:52px;" onchange="setOverride('${s.sessionId}','naturalMaxMsgs',Number(this.value))" /><span class="muted">条 · 防抖</span>
                    <input type="number" aria-label="自然参与防抖秒数" min="0" max="15" value="${r.naturalDebounceSec.effectiveValue}" style="width:52px;" onchange="setOverride('${s.sessionId}','naturalDebounceSec',Math.max(0, Number(this.value)||0))" /><span class="muted">秒 · 冷却</span>
                    <input type="number" aria-label="自然参与冷却分钟数" min="0" max="60" value="${r.naturalIntervalMin.effectiveValue}" style="width:52px;" onchange="setOverride('${s.sessionId}','naturalIntervalMin',Math.max(0, Number(this.value)||0))" /><span class="muted">分</span>`
                })}
                ${renderSettingRow(s, {
                  title: '每分钟回复限频（防刷屏）',
                  desc: '同一发言人每分钟最多触发多少轮回复（0 表示不附加本地限制）。',
                  key: 'rateLimitPerMinute',
                  controlHtml: `<input type="number" min="0" max="60" value="${r.rateLimitPerMinute.effectiveValue}" style="width:76px;" onchange="setOverride('${s.sessionId}','rateLimitPerMinute',Number(this.value))" /><span class="muted">轮/分</span>`
                })}
              </div>
            </div>
          </details>
        `
  } else if (ACTIVE_SESS_SUBTAB === 'express') {
    box.innerHTML = `
          <div class="dss-setting-list">
            ${renderSettingRow(s, {
              title: '表情类型权限',
              desc: '控制本会话允许发哪类表情。设为「仅自定义表情库」会自动拦截官方小黄脸；设为「仅官方小黄脸」会自动拦截自定义表情包。',
              key: 'emojiStyle',
              controlHtml: `<select onchange="setOverride('${s.sessionId}','emojiStyle',this.value)">
                <option value="both" ${r.emojiStyle.effectiveValue === 'both' ? 'selected' : ''}>全部允许（官方小黄脸 + 自定义表情库）</option>
                <option value="custom-only" ${r.emojiStyle.effectiveValue === 'custom-only' ? 'selected' : ''}>仅使用自定义表情库</option>
                <option value="official-only" ${r.emojiStyle.effectiveValue === 'official-only' ? 'selected' : ''}>仅使用 QQ 官方小黄脸</option>
                <option value="off" ${r.emojiStyle.effectiveValue === 'off' ? 'selected' : ''}>关闭所有表情（纯文字）</option>
              </select>`
            })}
            ${renderSettingRow(s, {
              title: '发送表情频率',
              desc: '控制 Agent 在本会话聊天时发表情/斗图的积极程度，修改后下一句立刻生效。',
              key: 'emojiFrequency',
              controlHtml: `<select onchange="setOverride('${s.sessionId}','emojiFrequency',this.value)">
                <option value="off" ${r.emojiFrequency.effectiveValue === 'off' ? 'selected' : ''}>关闭（不主动发表情）</option>
                <option value="rare" ${r.emojiFrequency.effectiveValue === 'rare' ? 'selected' : ''}>偶尔（约 20%，克制点缀）</option>
                <option value="normal" ${r.emojiFrequency.effectiveValue === 'normal' ? 'selected' : ''}>适中（约 50%，自然聊天）</option>
                <option value="frequent" ${r.emojiFrequency.effectiveValue === 'frequent' ? 'selected' : ''}>高频（约 80%，活泼爱斗图）</option>
                <option value="always" ${r.emojiFrequency.effectiveValue === 'always' ? 'selected' : ''}>每轮都带（100%，几乎每句配表情）</option>
              </select>`
            })}
            ${renderSettingRow(s, {
              title: '自定义表情最短冷却（防刷屏）',
              desc: '限制同一会话两次发送自定义表情包的最短间隔秒数（0 表示不限制，填如 30 秒则 30 秒内最多发 1 张）。',
              key: 'stickerCooldownSec',
              controlHtml: `<input type="number" min="0" max="600" value="${r.stickerCooldownSec.effectiveValue}" style="width:78px;" onchange="setOverride('${s.sessionId}','stickerCooldownSec',Math.max(0, Number(this.value)||0))" /><span class="muted">秒</span>`
            })}
            ${renderSettingRow(s, {
              title: '本人请求生图',
              desc: '仅本人能发起，完成后投递到本会话。群内作品全群可见。在账号默认设置登记已授权工作流。',
              key: 'imageGenEnabled',
              controlHtml: selectBool(s.sessionId, 'imageGenEnabled', r.imageGenEnabled.value)
            })}
            ${renderSettingRow(s, {
              title: '本人请求视频',
              desc: '仅本人能发起，须有已授权的视频工作流且接入端支持发视频。',
              key: 'videoGenEnabled',
              controlHtml: selectBool(s.sessionId, 'videoGenEnabled', r.videoGenEnabled.value)
            })}
            ${renderSettingRow(s, {
              title: '将创作交给后台子代理',
              desc: '宿主支持后台派发时，桥先登记任务再交给原会话。可在实时流停止投递，已生成的作品留在本机。',
              key: 'offloadCreativeToSubagent',
              controlHtml: selectBool(s.sessionId, 'offloadCreativeToSubagent', r.offloadCreativeToSubagent.effectiveValue)
            })}
            ${renderSettingRow(s, {
              title: '语音回复',
              desc: '只按本会话的语音使用权限发送语音条。',
              key: 'voiceReply',
              controlHtml: `<select onchange="setOverride('${s.sessionId}','voiceReply',this.value)">
                ${[
                  ['off', '关闭'],
                  ['explicit', '明确要求时'],
                  ['short-auto', '明确要求或适合的短句']
                ]
                  .map(([k, label]) => `<option value="${k}" ${r.voiceReply.value === k ? 'selected' : ''}>${label}</option>`)
                  .join('')}
              </select>`
            })}
            ${renderSettingRow(s, {
              title: '发语音时是否附带文字',
              desc: '「智能去重」在发出 QQ 语音条后自动隐藏重复的短句文案（长文、列表、代码或链接仍会保留文字），更像真人发语音。',
              key: 'voiceWithText',
              controlHtml: `<select onchange="setOverride('${s.sessionId}','voiceWithText',this.value)">
                <option value="auto" ${r.voiceWithText.effectiveValue === 'auto' ? 'selected' : ''}>智能去重（推荐：短句只发语音，长文保留文字）</option>
                <option value="voice-only" ${r.voiceWithText.effectiveValue === 'voice-only' ? 'selected' : ''}>仅发语音条（发语音后一律不发文字）</option>
                <option value="both" ${r.voiceWithText.effectiveValue === 'both' ? 'selected' : ''}>语音 + 文字同时发送</option>
              </select>`
            })}
            ${renderSettingRow(s, {
              title: '长文字回复策略',
              desc: '「按语义分段」会在保留代码块与链接的前提下，每约 220 字错峰发一条，更像真人打字。',
              key: 'longText',
              controlHtml: `<select onchange="setOverride('${s.sessionId}','longText',this.value)">
                <option value="single" ${r.longText.effectiveValue === 'single' ? 'selected' : ''}>整条优先</option>
                <option value="segmented" ${r.longText.effectiveValue === 'segmented' ? 'selected' : ''}>按语义分段</option>
              </select>`
            })}
            ${renderSettingRow(s, {
              title: '回复时引用原消息',
              desc: '群聊建议开启，私聊建议关闭；多段回复仅第一段引用，避免刷屏。',
              key: 'quoteOriginal',
              controlHtml: selectBool(s.sessionId, 'quoteOriginal', r.quoteOriginal.effectiveValue)
            })}
            ${renderSettingRow(s, {
              title: '回复时 @ 发言人',
              desc: '仅群聊生效，只 @ 本轮实际发言人，绝不 @ 全体。',
              key: 'atSender',
              controlHtml: selectBool(s.sessionId, 'atSender', r.atSender.effectiveValue)
            })}
            ${renderSettingRow(s, {
              title: '自动转写来信语音',
              desc: '优先走 OneBot 网关自带转写，不支持时自动走「QQ 工具与表情」页配置的 ASR 兜底。',
              key: 'asrAutoTranscribe',
              controlHtml: selectBool(s.sessionId, 'asrAutoTranscribe', r.asrAutoTranscribe.effectiveValue)
            })}
            ${renderSettingRow(s, {
              title: '入站图片多模态直喂',
              desc: '开启后自动把收到的 QQ 图片与被引用纯图缓存落盘（上限 16 MiB），直接送入 DSH 多模态理解。',
              key: 'visionAutoUnderstand',
              controlHtml: selectBool(s.sessionId, 'visionAutoUnderstand', r.visionAutoUnderstand.effectiveValue)
            })}
            ${renderSettingRow(s, {
              title: '平台原生 Markdown',
              desc: '仅官方 QQ 机器人获准后可用，不支持时自动降级为纯文本。',
              key: 'nativeMarkdown',
              controlHtml: selectBool(s.sessionId, 'nativeMarkdown', r.nativeMarkdown.effectiveValue)
            })}
            ${renderSettingRow(s, {
              title: '允许戳一戳互动',
              desc: '通道支持时允许 Agent 使用 qq_send_poke 主动回戳。',
              key: 'pokeBack',
              controlHtml: selectBool(s.sessionId, 'pokeBack', r.pokeBack.effectiveValue)
            })}
          </div>
        `
  } else if (ACTIVE_SESS_SUBTAB === 'perms') {
    box.innerHTML = `
          <div class="col" style="gap:14px;">
            <div class="subpanel col">
              <strong style="font-size:13.5px;">允许接话的群成员</strong>
              <select aria-label="允许接话的群成员" onchange="setMemberScope('${s.sessionId}', this)">
                <option value="all" ${s.memberScope === 'all' ? 'selected' : ''}>全群成员</option>
                <option value="selected" ${s.memberScope === 'selected' ? 'selected' : ''}>仅选定成员</option>
              </select>
              <div class="muted">${s.memberScope === 'selected' ? '名单为空时暂停所有普通接话。名单非空时仅本人及名单内成员可以接话。' : '全群可接话，屏蔽名单仍然生效。添加成员将切换为仅选定。'}</div>
              <div class="row">
                <input type="text" id="allow-member-in" placeholder="输入允许的 QQ 号" style="width:200px;" />
                <button class="btn sm" onclick="addListMember('${s.sessionId}','allowedMembers','allow-member-in')">+ 添加</button>
              </div>
              <div class="chip-wrap">${(s.allowedMembers || []).map((id) => `<span class="badge ok">${escapeHtml(id)} <button type="button" class="dss-icon-btn" aria-label="从允许名单移除${escapeHtml(id)}" value="${escapeHtml(id)}" data-session="${escapeHtml(s.sessionId)}" onclick="removeListMember(this.dataset.session,'allowedMembers',this.value)">×</button></span>`).join('') || '<span class="muted">名单为空</span>'}</div>
            </div>

            <div class="grid-2">
              <div class="subpanel col">
                <strong style="font-size:13.5px;">群内机器人降权名单（is_bot）</strong>
                <div class="muted">防机器人互刷。本人也可在 QQ 群直接发 <code>/isbot QQ号</code>。</div>
                <div class="row">
                  <input type="text" id="bot-member-in" placeholder="其他机器人 QQ 号" style="flex:1;" />
                  <button class="btn sm" onclick="addListMember('${s.sessionId}','botMembers','bot-member-in')">+ 标记</button>
                </div>
                <div class="chip-wrap">${s.botMembers.map((id) => `<span class="badge warn">${escapeHtml(id)} <button type="button" class="dss-icon-btn" aria-label="从机器人名单移除${escapeHtml(id)}" value="${escapeHtml(id)}" data-session="${escapeHtml(s.sessionId)}" onclick="removeListMember(this.dataset.session,'botMembers',this.value)">×</button></span>`).join('') || '<span class="muted">暂无</span>'}</div>
              </div>

              <div class="subpanel col">
                <strong style="font-size:13.5px;">屏蔽名单（黑名单）</strong>
                <div class="muted">屏蔽优先于所有规则，绝不接话。</div>
                <div class="row">
                  <input type="text" id="block-member-in" placeholder="要屏蔽的 QQ 号" style="flex:1;" />
                  <button class="btn danger sm" onclick="addListMember('${s.sessionId}','blockedMembers','block-member-in')">+ 屏蔽</button>
                </div>
                <div class="chip-wrap">${s.blockedMembers.map((id) => `<span class="badge danger">${escapeHtml(id)} <button type="button" class="dss-icon-btn" aria-label="从屏蔽名单移除${escapeHtml(id)}" value="${escapeHtml(id)}" data-session="${escapeHtml(s.sessionId)}" onclick="removeListMember(this.dataset.session,'blockedMembers',this.value)">×</button></span>`).join('') || '<span class="muted">暂无</span>'}</div>
              </div>
            </div>
          </div>
        `
  } else {
    box.innerHTML = `
          <div class="subpanel col simulator">
            <div class="muted">按当前规则在本地试算，不调用宿主，也不会向 QQ 发送消息。</div>
            <div class="sim-message">
              <select id="sim-role" aria-label="发言身份"><option value="friend">群友发言</option><option value="blocked">屏蔽成员</option><option value="owner">本人发言</option><option value="bot">其他机器人</option></select>
              <input type="text" id="sim-text" aria-label="模拟消息" value="今天晚上去看星星吗" />
            </div>
            <div class="sim-options">
              <label class="muted row-nowrap"><input type="checkbox" id="sim-at" checked> @机器人</label>
              <label class="muted row-nowrap"><input type="checkbox" id="sim-followup"> 跟聊窗口内</label>
              <label class="muted row-nowrap"><input type="checkbox" id="sim-quote"> 附同群引用</label>
            </div>
            <div class="sim-params">
              <label>虚构成员 <input type="text" id="sim-sender" value="甲"></label>
              <label>间隔秒数 <input type="number" id="sim-elapsed" value="10" min="0" max="86400"></label>
              <label>引用轮次 <input type="number" min="1" max="40" id="sim-ref"></label>
            </div>
            <div class="sim-options">
              <label><input type="checkbox" id="sim-multi" checked> 同群机器人对照</label>
              <label><input type="checkbox" id="sim-only-at"> 模拟仅收 @</label>
            </div>
            <div class="row">
              <button class="btn primary sm" onclick="runRuleSimulation('${s.sessionId}',true)">单轮试算</button>
              <button class="btn sm" onclick="runRuleSimulation('${s.sessionId}',false)">追加一轮</button>
              <button class="ghost" onclick="resetRehearsal()">清空预演</button>
            </div>
            <div class="muted">最多预演 40 轮。用 #话题# 区分内容，勾选 @ 只点名当前机器人。</div>
            <div class="grid-2" id="sim-result-grid"></div>
          </div>
        `
  }
  for (const input of box.querySelectorAll('.dss-setting-control > :is(select,input):not([aria-label])')) {
    input.setAttribute('aria-label', input.parentElement.getAttribute('aria-label'))
  }
}

// ==================== 4. QQ 工具与表情（含分页表情库画廊） ====================
let STK_PAGE = 1
let STK_PAGE_SIZE = 24
let STK_BATCH_MODE = false
const STK_SELECTED = new Set()

window.switchToolTab = function (id) {
  markChoice('tooltab', id)
  document.getElementById('tool-pane-stickers').style.display = id === 'stickers' ? 'flex' : 'none'
  document.getElementById('tool-pane-mcp').style.display = id === 'mcp' ? 'flex' : 'none'
  document.getElementById('tool-pane-asr').style.display = id === 'asr' ? 'flex' : 'none'
  if (id === 'mcp') renderMcpPanel()
}

function getFilteredStickers() {
  const q = (document.getElementById('stk-search')?.value || '').trim().toLowerCase()
  const emo = document.getElementById('stk-emotion-filter')?.value || ''
  return (STATE?.stickers || []).filter((s) => {
    if (emo && s.emotion !== emo) return false
    if (!q) return true
    return `${s.name} ${s.emotion} ${s.character} ${(s.tags || []).join(' ')}`.toLowerCase().includes(q)
  })
}

function renderTools() {
  if (STATE.asrFallbackConfig) {
    const aEn = document.getElementById('asr-enabled')
    const aUrl = document.getElementById('asr-url')
    const aMod = document.getElementById('asr-model')
    if (aEn) aEn.checked = Boolean(STATE.asrFallbackConfig.enabled)
    if (aUrl && document.activeElement !== aUrl) aUrl.value = STATE.asrFallbackConfig.endpointUrl || ''
    if (aMod && document.activeElement !== aMod) aMod.value = STATE.asrFallbackConfig.model || 'FunAudioLLM/SenseVoiceSmall'
  }
  if (STATE.stickerSearchConfig) {
    const sDir = document.getElementById('stk-folder-path')
    if (sDir && document.activeElement !== sDir) sDir.value = STATE.stickerSearchConfig.localFolderPath || ''
  }

  const cntBadge = document.getElementById('tool-sticker-count')
  if (cntBadge) cntBadge.textContent = String((STATE.stickers || []).length)

  // 更新情绪下拉与快捷分组胶囊条
  const emoSel = document.getElementById('stk-emotion-filter')
  const pillsEl = document.getElementById('stk-group-pills')
  const allStickers = STATE.stickers || []
  const countMap = new Map()
  for (const s of allStickers) {
    const key = (s.emotion || '日常').trim() || '日常'
    countMap.set(key, (countMap.get(key) || 0) + 1)
  }
  const emotions = Array.from(countMap.entries()).sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0], 'zh-CN'))
  const curEmo = emoSel ? emoSel.value : ''
  if (emoSel) {
    emoSel.innerHTML = `<option value="">全部情绪分类</option>${emotions.map(([e, n]) => `<option value="${escapeHtml(e)}">${escapeHtml(e)} (${n})</option>`).join('')}`
    if (countMap.has(curEmo)) emoSel.value = curEmo
  }
  if (pillsEl) {
    const activeEmo = emoSel ? emoSel.value : ''
    pillsEl.innerHTML = allStickers.length
      ? `<button type="button" class="stk-pill ${!activeEmo ? 'active' : ''}" aria-pressed="${!activeEmo}" onclick="selectStickerGroup('')">全部 <span class="cnt">${allStickers.length}</span></button>${emotions
          .map(
            ([e, n]) =>
              `<button type="button" class="stk-pill ${activeEmo === e ? 'active' : ''}" aria-pressed="${activeEmo === e}" value="${escapeHtml(e)}" onclick="selectStickerGroup(this.value)">${escapeHtml(e)} <span class="cnt">${n}</span></button>`
          )
          .join('')}`
      : ''
  }

  renderStickerGallery()
}

window.selectStickerGroup = function (emo) {
  const emoSel = document.getElementById('stk-emotion-filter')
  if (emoSel) emoSel.value = emo
  STK_PAGE = 1
  renderTools()
  document.querySelector('.stk-pill.active')?.focus({ preventScroll: true })
}

window.runAutoGroupStickers = async function () {
  const msg = document.getElementById('stk-import-msg')
  const hasDefault = (STATE?.stickers || []).some((s) => !s.emotion || s.emotion === '日常' || s.emotion === '未分类')
  let scope = 'default-only'
  if (!hasDefault) {
    if (!(await ask('当前没有标为「日常/未分类」的表情，是否按文件名语义对全部表情重新自动分组？'))) return
    scope = 'all'
  }
  if (msg) {
    msg.style.display = 'block'
    msg.style.color = 'var(--muted)'
    msg.textContent = '正在按文件名语义自动分组...'
  }
  const res = await api('/api/stickers/auto-group', { scope })
  if (msg) {
    msg.style.display = 'block'
    msg.style.color = res.ok ? 'var(--ok)' : 'var(--danger)'
    msg.textContent = `${res.detail || '自动分组完成'}`
  }
  await refreshState()
}

window.openStickersFolder = async function () {
  const msg = document.getElementById('stk-import-msg')
  const res = await api('/api/stickers/open-folder', {})
  if (msg) {
    msg.style.display = 'block'
    msg.style.color = res.ok ? 'var(--ok)' : 'var(--danger)'
    msg.textContent = `${res.ok ? '▤' : '失败：'} ${res.detail || ''}`
  }
}

function renderStickerGallery() {
  const all = getFilteredStickers()
  const total = all.length
  const totalPages = Math.max(1, Math.ceil(total / STK_PAGE_SIZE))
  if (STK_PAGE > totalPages) STK_PAGE = totalPages
  if (STK_PAGE < 1) STK_PAGE = 1

  const startIdx = (STK_PAGE - 1) * STK_PAGE_SIZE
  const pageItems = all.slice(startIdx, startIdx + STK_PAGE_SIZE)

  const sumEl = document.getElementById('stk-filter-summary')
  if (sumEl) {
    sumEl.textContent = total === (STATE?.stickers?.length || 0) ? `共 ${total} 张` : `筛选出 ${total} / ${STATE?.stickers?.length || 0} 张`
  }
  const batchCnt = document.getElementById('stk-batch-count')
  if (batchCnt) batchCnt.textContent = `已选 ${STK_SELECTED.size} 张`

  const listEl = document.getElementById('stickers-list')
  const card = STK_BATCH_MODE ? 'label' : 'div'
  listEl.innerHTML = pageItems.length
    ? pageItems
        .map((s) => {
          const picked = STK_SELECTED.has(s.id)
          return `
          <${card} class="sticker-card ${picked ? 'picked' : ''}">
            ${STK_BATCH_MODE ? `<input type="checkbox" class="sticker-check" ${picked ? 'checked' : ''} aria-label="勾选${escapeHtml(s.name)}" value="${escapeHtml(s.id)}" onchange="toggleStickerSelect(this)" />` : ''}
            <div class="sticker-thumb">
              ${
                !STK_BATCH_MODE
                  ? `
                <div class="sticker-actions">
                  <button class="sticker-act-btn" value="${escapeHtml(s.id)}" data-name="${escapeHtml(s.name)}" onclick="renameSticker(this.value,this.dataset.name)" aria-label="改名${escapeHtml(s.name)}" title="改名">✎</button>
                  <button class="sticker-act-btn del" value="${escapeHtml(s.id)}" onclick="deleteSticker(this.value)" aria-label="删除${escapeHtml(s.name)}" title="删除">✕</button>
                </div>
              `
                  : ''
              }
              ${s.filePath ? `<img src="/api/stickers/file/${encodeURIComponent(s.id)}" alt="${escapeHtml(s.name)}" loading="lazy" />` : escapeHtml(s.emojiPreview || '🖼️')}
            </div>
            <div class="sticker-meta">
              <div class="sticker-name" title="${escapeHtml(s.name)}">${escapeHtml(s.name)}</div>
              <div class="sticker-sub">
                <span class="badge" title="${escapeHtml(s.emotion)}">${escapeHtml(s.emotion)}</span>
              </div>
            </div>
          </${card}>
        `
        })
        .join('')
    : '<div class="muted" style="grid-column:1/-1;text-align:center;padding:40px;">暂无匹配的表情包。点击右上角「批量选图」或「选文件夹导入」快速入库。</div>'

  // 分页控制条
  const pagerEl = document.getElementById('stk-pager')
  if (total <= STK_PAGE_SIZE) {
    pagerEl.innerHTML = total ? `<span class="muted">已显示全部 ${total} 张表情</span>` : ''
  } else {
    const endNum = Math.min(startIdx + STK_PAGE_SIZE, total)
    pagerEl.innerHTML = `
          <span class="muted">显示第 ${startIdx + 1}–${endNum} 张，共 ${total} 张</span>
          <div class="row" style="gap:6px;">
            <button class="btn xs" ${STK_PAGE <= 1 ? 'disabled' : ''} onclick="goStickerPage(1)">« 首页</button>
            <button class="btn xs" ${STK_PAGE <= 1 ? 'disabled' : ''} onclick="goStickerPage(${STK_PAGE - 1})">‹ 上一页</button>
            <span class="badge accent">第 ${STK_PAGE} / ${totalPages} 页</span>
            <button class="btn xs" ${STK_PAGE >= totalPages ? 'disabled' : ''} onclick="goStickerPage(${STK_PAGE + 1})">下一页 ›</button>
            <button class="btn xs" ${STK_PAGE >= totalPages ? 'disabled' : ''} onclick="goStickerPage(${totalPages})">末页 »</button>
          </div>
        `
  }
}

window.goStickerPage = function (p) {
  STK_PAGE = p
  renderStickerGallery()
  document.getElementById('tool-pane-stickers')?.scrollIntoView({ behavior: 'smooth', block: 'start' })
}
window.toggleStickerBatchMode = function () {
  STK_BATCH_MODE = !STK_BATCH_MODE
  if (!STK_BATCH_MODE) STK_SELECTED.clear()
  document.getElementById('stk-batch-bar').style.display = STK_BATCH_MODE ? 'flex' : 'none'
  document.getElementById('btn-stk-batch').textContent = STK_BATCH_MODE ? '完成批量' : '批量管理'
  renderStickerGallery()
}
window.toggleStickerSelect = function (input) {
  if (input.checked) STK_SELECTED.add(input.value)
  else STK_SELECTED.delete(input.value)
  input.closest('.sticker-card').classList.toggle('picked', input.checked)
  document.getElementById('stk-batch-count').textContent = `已选 ${STK_SELECTED.size} 张`
}
window.selectCurrentPageStickers = function () {
  const all = getFilteredStickers()
  const start = (STK_PAGE - 1) * STK_PAGE_SIZE
  for (const s of all.slice(start, start + STK_PAGE_SIZE)) STK_SELECTED.add(s.id)
  renderStickerGallery()
}
window.batchRetagStickers = async function () {
  const ids = Array.from(STK_SELECTED)
  if (!ids.length) {
    await notify('请先勾选至少一张表情')
    return
  }
  const emotion = await requestText(`为选中的 ${ids.length} 张表情统一设置情绪标签（如 开心 / 委屈 / 搞怪）：`, '开心')
  if (!emotion?.trim()) return
  await api('/api/stickers/batch-manage', { action: 'emotion', ids, emotion: emotion.trim() })
  STK_SELECTED.clear()
  await refreshState()
}
window.batchDeleteStickers = async function () {
  const ids = Array.from(STK_SELECTED)
  if (!ids.length) {
    await notify('请先勾选至少一张表情')
    return
  }
  if (!(await ask(`确定删除选中的 ${ids.length} 张自定义表情吗？`))) return
  await api('/api/stickers/batch-manage', { action: 'delete', ids })
  STK_SELECTED.clear()
  await refreshState()
}

// ==================== 5. 实时流与日志 ====================
function renderStreamFilterOptions() {
  const sel = document.getElementById('stream-sess-filter')
  if (!sel) return
  const cur = sel.value
  sel.innerHTML = `<option value="">全部会话</option>${STATE.sessions
    .map(
      (s) =>
        `<option value="${escapeHtml(s.sessionId)}">${escapeHtml(STATE.accounts.find((a) => a.accountId === s.accountId)?.remark || s.accountId)} · ${escapeHtml(s.remark || s.name)}</option>`
    )
    .join('')}`
  sel.value = STATE.sessions.some((s) => s.sessionId === cur) ? cur : ''
}

function tagBadgeClass(tag) {
  if (tag === '发送失败') return 'danger'
  if (tag === '回执未知') return 'warn'
  if (tag === '已接话' || tag === '回复已发' || tag === '过渡句已发' || tag === '本人绑定核验') return 'ok'
  if (tag === '等待连发' || tag === '机器人降权' || tag === '群放行申请') return 'warn'
  if (tag === '已急停拦截' || tag === '限频拦截' || tag === '本人叫停投递') return 'danger'
  return ''
}

function renderTasks() {
  const panel = document.getElementById('delivery-tasks')
  const flt = document.getElementById('stream-sess-filter')?.value || ''
  const tasks = (STATE.tasks || []).filter((t) => !flt || t.sessionId === flt)
  const labels = {
    pending: '等待作品',
    'paused-ambiguous': '已暂停，待确认',
    sending: '已交出，等待回执',
    accepted: '接口已接受',
    failed: '发送失败',
    unknown: '回执未知，不重发',
    cancelled: '已停止投递',
    simulated: '模拟已完成'
  }
  panel.hidden = !tasks.length
  panel.style.display = tasks.length ? '' : 'none'
  const waiting = (t) => ['pending', 'paused-ambiguous'].includes(t.deliveryStatus)
  const visible = [...tasks.filter(waiting), ...tasks.filter((t) => !waiting(t)).slice(0, 12)]
  const progress = {
    queued: '尚未派发',
    submitted: '已交宿主',
    running: '生成中',
    completed: '完成',
    failed: '未生成',
    cancelled: '已取消',
    'cancel-requested': '已请求中断，待核实'
  }
  const actionButton = (t, action, name) => `<button class="btn sm" data-task="${escapeHtml(t.taskId)}" data-action="${action}">${name}</button>`
  panel.innerHTML = `<strong>作品投递</strong>${visible
    .map(
      (t) => `
        <div class="row">
          <span>${t.origin === 'simulation' ? '模拟 · ' : ''}${t.type === 'image-gen' ? '图片' : '视频'} · ${escapeHtml(t.sessionId)} · ${escapeHtml(t.taskId.slice(-8))}</span>
          <span class="muted">${escapeHtml(progress[t.progress] || t.progress)} · ${escapeHtml(labels[t.deliveryStatus] || t.deliveryStatus)}
            ${escapeHtml(t.cancelGenerationDetail || t.cancelReason || t.messageId || '')}</span>
          ${waiting(t) && t.progress === 'queued' ? actionButton(t, 'edit', '修改请求') : ''}
          ${t.deliveryStatus === 'paused-ambiguous' ? actionButton(t, 'resume', '继续所选') : ''}
          ${waiting(t) ? actionButton(t, 'stop', t.progress === 'queued' ? '移出队列' : '只停投') : ''}
          ${(waiting(t) || t.deliveryStatus === 'cancelled') && ['running', 'submitted'].includes(t.progress) ? actionButton(t, 'cancel', '取消生成并停投') : ''}
        </div>`
    )
    .join('')}`
  panel.querySelectorAll('[data-task]').forEach(
    (btn) =>
      (btn.onclick = async () => {
        btn.disabled = true
        const action = btn.dataset.action
        const task = tasks.find((t) => t.taskId === btn.dataset.task)
        try {
          const text = action === 'edit' ? await requestText('输入完整的新创作请求，作品类型与目标保持不变') : undefined
          if (action === 'edit' && !text) return
          const res = await api('/api/tasks/operate', { taskId: task.taskId, sessionId: task.sessionId, action, text })
          if (!res.ok || action === 'cancel') await notify(res.detail)
        } finally {
          btn.disabled = false
          await refreshState()
        }
      })
  )
}

function renderLiveStream(forceScroll) {
  renderTasks()
  const box = document.getElementById('stream-list')
  if (!box) return
  const flt = document.getElementById('stream-sess-filter')?.value || ''
  const autoScroll = document.getElementById('autoscroll-toggle')?.checked ?? true
  const nearBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 90

  const items = (STATE.liveStream || []).filter((m) => !flt || m.sessionId === flt).slice(-120)
  box.innerHTML = items.length
    ? items
        .map(
          (m) => `
        <div class="stream-row ${m.direction}">
          <span class="muted mono" style="background:none;padding:0;">${new Date(m.timestamp).toLocaleTimeString()}</span>
          <div style="min-width:0;">
            <strong style="font-size:12.5px;display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${escapeHtml(m.senderName)}</strong>
            <span class="muted" style="font-size:11px;">${escapeHtml(m.sessionId)}</span>
          </div>
          <div style="min-width:0;word-break:break-word;">
            <div>${escapeHtml(m.text)}</div>
            ${m.detail ? `<div class="muted" style="font-size:11.5px;margin-top:2px;">${escapeHtml(m.detail)}</div>` : ''}
          </div>
          <span class="badge ${tagBadgeClass(m.tag)}">${escapeHtml(m.tag)}</span>
        </div>
      `
        )
        .join('')
    : '<div class="muted" style="text-align:center;padding:48px;">暂无实时收发记录。当 QQ 收到或发出消息时，会实时滚入这里。</div>'

  if (forceScroll || (autoScroll && nearBottom)) box.scrollTop = box.scrollHeight
}

function renderLogs() {
  const flt = document.getElementById('log-filter')?.value || 'all'
  const rows = (STATE.diagnostics || []).filter((d) => flt === 'all' || d.outcome === flt)
  document.getElementById('logs-tbody').innerHTML = rows.length
    ? rows
        .map(
          (d) => `
        <tr>
          <td class="muted">${new Date(d.timestamp).toLocaleTimeString()}</td>
          <td><code>${escapeHtml(d.sessionId)}</code></td>
          <td>${escapeHtml(d.stage)}</td>
          <td><span class="badge ${d.outcome === 'delivered' || d.outcome === 'passed' ? 'ok' : d.outcome === 'failed' || d.outcome === 'blocked' ? 'danger' : 'warn'}">${escapeHtml(d.outcome)}</span></td>
          <td><code>${escapeHtml(d.reasonCode)}</code></td>
          <td>${escapeHtml(d.summary)}</td>
          <td class="muted">${d.latencyMs ? `${d.latencyMs}ms` : '-'}</td>
        </tr>
      `
        )
        .join('')
    : '<tr><td colspan="7" class="muted" style="text-align:center;padding:28px;">暂无运行记录</td></tr>'
}

// ==================== 交互操作 ====================
window.toggleGlobalSwitch = async function () {
  await api('/api/global-switch', { enabled: !STATE.globalEnabled })
  await refreshState()
}
window.syncBrowserTimezone = async function () {
  const tz = Intl.DateTimeFormat().resolvedOptions().timeZone || 'Asia/Shanghai'
  await api('/api/timezone', { timezone: tz })
  await refreshState()
}
window.toggleLiveStream = async function () {
  await api('/api/live-stream-toggle', { enabled: document.getElementById('stream-toggle').checked })
  await refreshState()
}
window.decideApproval = async function (requestId, approve, templateId) {
  await api('/api/approvals/decide', { requestId, approve, templateId })
  await refreshState()
}

function toggleAddAccountForm() {
  const el = document.getElementById('add-account-card')
  el.style.display = el.style.display === 'none' ? 'flex' : 'none'
}
window.submitNewAccount = async function () {
  const res = await api('/api/accounts/add', {
    remark: document.getElementById('new-acc-remark').value.trim() || '新 QQ 账号',
    botDisplayName: document.getElementById('new-acc-name').value.trim() || 'QQ 机器人',
    botSelfId: document.getElementById('new-acc-botid').value.trim(),
    adapterKind: document.getElementById('new-acc-adapter').value,
    driverId: document.getElementById('new-acc-driver').value,
    agentName: 'Default-Agent',
    soulId: null
  })
  if (res.ok && res.account) SELECTED_ACCOUNT_ID = res.account.accountId
  toggleAddAccountForm()
  await refreshState()
}
window.toggleAccountPause = async function () {
  const a = getSelectedAccount()
  await api('/api/accounts/update', { accountId: a.accountId, paused: !a.paused })
  await refreshState()
}
window.saveAutoReconnect = async function () {
  const a = getSelectedAccount()
  if (!a) return
  await api('/api/accounts/update', { accountId: a.accountId, autoReconnect: document.getElementById('acc-autoreconnect').checked })
}
window.removeCurrentAccount = async function () {
  const a = getSelectedAccount()
  if (!a || !(await ask(`确定删除账号「${a.remark}」及其所有会话规则吗？`))) return
  await api('/api/accounts/remove', { accountId: a.accountId })
  SELECTED_ACCOUNT_ID = ''
  await refreshState()
}

window.loadRemoteHostWorkspaces = async function () {
  const acc = getSelectedAccount()
  if (!acc) return
  const st = document.getElementById('ws-fetch-status')
  st.style.color = 'var(--muted)'
  st.textContent = '拉取中...'
  const res = await api('/api/drivers/workspaces', { accountId: acc.accountId })
  if (!res.ok) {
    st.style.color = 'var(--warn)'
    st.textContent = `注意：${res.detail}`
    return
  }
  CACHED_WORKSPACES = res.items || []
  const sel = document.getElementById('host-ws-select')
  sel.innerHTML = CACHED_WORKSPACES.length
    ? CACHED_WORKSPACES.map(
        (w) => `<option value="${escapeHtml(w.workspaceId)}">${escapeHtml(w.title)}${w.path ? ` · ${escapeHtml(w.path)}` : ''}</option>`
      ).join('')
    : '<option value="">宿主暂无工作区，可在下方手动填路径</option>'
  if (acc.workspaceId && CACHED_WORKSPACES.some((w) => w.workspaceId === acc.workspaceId)) sel.value = acc.workspaceId
  st.style.color = 'var(--ok)'
  st.textContent = `✓ 已拉取 ${CACHED_WORKSPACES.length} 个工作区`
}
window.pickHostWorkspace = function () {
  const id = document.getElementById('host-ws-select').value
  const ws = CACHED_WORKSPACES.find((w) => w.workspaceId === id)
  if (ws?.path) document.getElementById('acc-workspace-input').value = ws.path
}
window.saveSelectedHostWorkspace = async function () {
  const acc = getSelectedAccount()
  if (!acc) return
  const id = document.getElementById('host-ws-select').value
  const ws = CACHED_WORKSPACES.find((w) => w.workspaceId === id)
  if (!ws) {
    await notify('请先点右上角「拉取工作区」')
    return
  }
  await api('/api/accounts/update', {
    accountId: acc.accountId,
    workspaceId: ws.workspaceId,
    workspaceName: ws.title,
    workspaceDir: ws.path || acc.workspaceDir
  })
  document.getElementById('ws-fetch-status').textContent = `✓ 已绑定工作区「${ws.title}」`
  await refreshState()
}
window.saveAccountResponder = async function () {
  const acc = getSelectedAccount()
  if (!acc) return
  await api('/api/accounts/update', { accountId: acc.accountId, workspaceDir: document.getElementById('acc-workspace-input').value.trim() })
  await refreshState()
}
window.saveRealDriver = async function (target) {
  const acc = getSelectedAccount()
  if (target === 'dshConnector') {
    await api('/api/drivers/config', {
      target,
      endpointUrl: document.getElementById('real-dshc-url').value.trim(),
      token: document.getElementById('real-dshc-token').value.trim() || undefined
    })
    await probeDriver('dsh-desktop-connector')
  } else if (target === 'codex') {
    await api('/api/drivers/config', {
      target,
      command: document.getElementById('real-codex-cmd').value.trim() || 'auto',
      cwd: acc?.workspaceDir || undefined
    })
    await probeDriver('codex-real-app-server')
  }
}
window.probeActiveHost = async function () {
  const acc = getSelectedAccount()
  await probeDriver(acc?.driverId || 'dsh-desktop-connector')
}
async function probeDriver(driverId) {
  const res = await api('/api/drivers/probe', { driverId })
  const st = document.getElementById('ws-fetch-status')
  if (st && res.result) {
    st.style.color = res.result.online ? 'var(--ok)' : 'var(--warn)'
    const label = driverId === 'codex-real-app-server' ? 'Codex Desktop' : 'DSH Desktop'
    st.textContent = res.result.online ? `✓ ${label} 在线` : `注意：${res.result.reason}`
  }
  await refreshState()
}
window.previewMigration = async function (toDriverId) {
  PENDING_MIGRATE_TO = toDriverId
  const res = await api('/api/account/migrate-preview', { accountId: getSelectedAccount().accountId, toDriverId })
  if (!res.ok) return
  const d = res.diff
  const box = document.getElementById('migration-preview-box')
  box.style.display = 'block'
  box.innerHTML = `
        <div><strong>切换到：${escapeHtml(d.toDriver.displayName)}</strong>（保留 ${d.preservedSessionsCount} 条群规则）</div>
        <div class="row" style="margin-top:8px;">
          <button class="btn primary sm" onclick="confirmMigration()">确认切换</button>
          <button class="btn sm" onclick="document.getElementById('migration-preview-box').style.display='none'">取消</button>
        </div>
      `
}
window.confirmMigration = async function () {
  if (!PENDING_MIGRATE_TO) return
  await api('/api/account/migrate-confirm', { accountId: getSelectedAccount().accountId, toDriverId: PENDING_MIGRATE_TO })
  PENDING_MIGRATE_TO = null
  document.getElementById('migration-preview-box').style.display = 'none'
  await refreshState()
}

window.connectOneBot = async function () {
  const acc = getSelectedAccount()
  const res = await api('/api/account/connect-onebot', {
    accountId: acc.accountId,
    wsUrl: document.getElementById('ob-url').value.trim(),
    accessToken: document.getElementById('ob-token').value.trim() || undefined,
    expectedBotId: document.getElementById('ob-botid').value.trim(),
    mediaDeliveryMode: document.getElementById('ob-media').value,
    autoReconnect: document.getElementById('acc-autoreconnect').checked
  })
  const box = document.getElementById('ob-result')
  box.style.color = res.ok ? 'var(--ok)' : 'var(--danger)'
  box.textContent = res.ok ? `✓ 已连接：${res.botNickname} · ${res.detail || ''}` : `失败：${res.detail}`
  await refreshState()
}
window.connectOfficialQQ = async function () {
  const acc = getSelectedAccount()
  const res = await api('/api/account/connect-official', {
    accountId: acc.accountId,
    appId: document.getElementById('oq-appid').value.trim(),
    appSecret: document.getElementById('oq-secret').value.trim() || undefined,
    sandboxMode: document.getElementById('oq-sandbox').checked,
    autoReconnect: document.getElementById('acc-autoreconnect').checked
  })
  const box = document.getElementById('oq-result')
  box.style.color = res.ok ? 'var(--ok)' : 'var(--danger)'
  box.textContent = res.ok ? `✓ 已连接：${res.botNickname}` : `失败：${res.detail}`
  await refreshState()
}
window.reconnectSaved = async function () {
  const res = await api('/api/account/reconnect', { accountId: getSelectedAccount().accountId })
  await notify(res.ok ? `✓ 已重新连接：${res.botNickname || ''}` : `失败：${res.detail}`)
  await refreshState()
}
window.disconnectAdapter = async function () {
  await api('/api/account/disconnect', { accountId: getSelectedAccount().accountId })
  await refreshState()
}
window.syncAccountRoster = async function () {
  const res = await api('/api/account/sync-roster', { accountId: getSelectedAccount().accountId })
  await notify(res.ok ? `✓ ${res.detail}` : `失败：${res.detail}`)
  await refreshState()
}

window.bindOwnerDirect = async function () {
  const acc = getSelectedAccount()
  const qq = document.getElementById('owner-qq-input').value.trim()
  if (!acc || !qq) return
  const ownerDisplayName = document.getElementById('owner-name-input')?.value.trim()
  await api('/api/account/owner-bind', { accountId: acc.accountId, scope: 'private', userId: qq, ownerDisplayName })
  document.getElementById('owner-qq-input').value = ''
  await refreshState()
}
window.saveOwnerDisplayName = async function () {
  const acc = getSelectedAccount()
  if (!acc) return
  await api('/api/accounts/update', { accountId: acc.accountId, ownerDisplayName: document.getElementById('owner-name-input')?.value.trim() || '' })
  await refreshState()
}
window.unbindOwner = async function (accountId, scope) {
  await api('/api/account/owner-unbind', { accountId, scope })
  await refreshState()
}
window.generateBindCode = async function () {
  await api('/api/account/bind-code', { accountId: getSelectedAccount().accountId })
  await refreshState()
}

// 会话批量 & 收藏 & 备注
window.toggleBatchMode = function () {
  BATCH_MODE = !BATCH_MODE
  if (!BATCH_MODE) BATCH_SELECTED.clear()
  document.getElementById('batch-bar').style.display = BATCH_MODE ? 'flex' : 'none'
  document.getElementById('btn-batch-mode').textContent = BATCH_MODE ? '退出批量' : '批量勾选'
  renderSessionList()
}
window.toggleBatchItem = function (sid) {
  if (BATCH_SELECTED.has(sid)) BATCH_SELECTED.delete(sid)
  else BATCH_SELECTED.add(sid)
  document.getElementById('batch-count-label').textContent = `已选 ${BATCH_SELECTED.size} 个会话`
}
window.selectAllVisibleSessions = function () {
  for (const s of getFilteredSessions()) BATCH_SELECTED.add(s.sessionId)
  renderSessionList()
}
window.applyBatchAction = async function (openVal) {
  const ids = Array.from(BATCH_SELECTED)
  if (!ids.length) {
    await notify('请先勾选至少一个会话')
    return
  }
  const tpl = document.getElementById('batch-tpl-select').value
  await api('/api/session/batch-update', {
    sessionIds: ids,
    ...(typeof openVal === 'boolean' ? { open: openVal } : {}),
    ...(tpl ? { templateId: tpl } : {})
  })
  await refreshState()
}
window.batchDeleteSessions = async function () {
  const ids = Array.from(BATCH_SELECTED)
  if (!ids.length) {
    await notify('请先勾选至少一个要删除的会话')
    return
  }
  const ok = await ask(`确定删除所选 ${ids.length} 个会话的本地规则与绑定吗？（不会删除 DSH 历史对话记录）`, 'confirm')
  if (!ok) return
  await api('/api/session/batch-delete', { sessionIds: ids })
  BATCH_SELECTED.clear()
  await refreshState()
}
window.deleteCurrentSession = async function () {
  const s = getSelectedSession()
  if (!s) return
  const ok = await ask(`确定从本地列表删除「${s.remark || s.name}」吗？（不会删除 DSH 历史对话记录）`, 'confirm')
  if (!ok) return
  await api('/api/session/batch-delete', { sessionIds: [s.sessionId] })
  BATCH_SELECTED.delete(s.sessionId)
  if (SELECTED_SESSION_ID === s.sessionId) SELECTED_SESSION_ID = ''
  await refreshState()
}

// 弹窗添加好友与群
window.openAddContactDialog = async function () {
  const acc = getSelectedSessionAccount()
  if (!acc) {
    await notify('请先在「账号与工作区」添加一个机器人账号')
    return
  }
  ADD_CONTACTS_PICKED.clear()
  document.getElementById('dlg-add-acc-label').textContent = `当前账号：${acc.botDisplayName || acc.remark || acc.botSelfId} (${acc.connected ? '在线' : '离线'})`
  const dlg = document.getElementById('dlg-add-contacts')
  if (dlg && typeof dlg.showModal === 'function') dlg.showModal()
  await loadRemoteContactsForDialog(false)
}
window.closeAddContactDialog = function () {
  const dlg = document.getElementById('dlg-add-contacts')
  if (dlg && typeof dlg.close === 'function') dlg.close()
}
window.loadRemoteContactsForDialog = async function (force) {
  const acc = getSelectedSessionAccount()
  if (!acc) return
  const listEl = document.getElementById('dlg-add-list')
  if (!force && REMOTE_CONTACTS_CACHE.accountId === acc.accountId && REMOTE_CONTACTS_CACHE.ok) {
    renderAddContactsList()
    return
  }
  listEl.innerHTML = '<div class="muted" style="padding:18px;text-align:center;">正在从当前账号拉取好友与群列表...</div>'
  const res = await api('/api/account/remote-contacts', { accountId: acc.accountId }).catch(() => ({
    ok: false,
    friends: [],
    groups: [],
    detail: '拉取失败',
  }))
  REMOTE_CONTACTS_CACHE = {
    accountId: acc.accountId,
    friends: res.friends || [],
    groups: res.groups || [],
    ok: Boolean(res.ok),
    detail: res.detail || '',
  }
  renderAddContactsList()
}
function getAddDialogEntries() {
  const q = (document.getElementById('dlg-add-search')?.value || '').trim().toLowerCase()
  const typeFlt = document.getElementById('dlg-add-type')?.value || 'all'
  const all = [
    ...REMOTE_CONTACTS_CACHE.groups.map((g) => ({ ...g, channelType: 'group' })),
    ...REMOTE_CONTACTS_CACHE.friends.map((f) => ({ ...f, channelType: 'private' })),
  ]
  return all.filter((e) => {
    if (typeFlt !== 'all' && e.channelType !== typeFlt) return false
    if (q && !`${e.name} ${e.channelId}`.toLowerCase().includes(q)) return false
    return true
  })
}
window.renderAddContactsList = function () {
  const listEl = document.getElementById('dlg-add-list')
  if (!REMOTE_CONTACTS_CACHE.ok) {
    listEl.innerHTML = `<div class="muted" style="padding:18px;text-align:center;">${escapeHtml(REMOTE_CONTACTS_CACHE.detail || '当前账号未连接，可使用下方手动输入添加')}</div>`
    document.getElementById('dlg-add-count').textContent = '已选 0 项'
    return
  }
  const entries = getAddDialogEntries()
  listEl.innerHTML = entries.length
    ? entries
        .map((e) => {
          const key = `${e.channelType}:${e.channelId}`
          const checked = ADD_CONTACTS_PICKED.has(key) ? 'checked' : ''
          return `
            <label class="add-contact-row ${e.alreadyAdded ? 'is-added' : ''}">
              <input type="checkbox" class="sticker-check add-contact-check" ${e.alreadyAdded ? 'disabled' : checked} onchange="toggleAddContactPick('${escapeHtml(key)}', this.checked)" />
              <span class="badge ${e.channelType === 'group' ? 'accent' : ''}">${e.channelType === 'group' ? '群聊' : '好友'}</span>
              <span style="flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${escapeHtml(e.name)}</span>
              <span class="muted mono">${escapeHtml(e.channelId)}</span>
              ${e.alreadyAdded ? '<span class="badge ok">已添加</span>' : ''}
            </label>
          `
        })
        .join('')
    : '<div class="muted" style="padding:18px;text-align:center;">没有匹配的好友或群</div>'
  document.getElementById('dlg-add-count').textContent = `已选 ${ADD_CONTACTS_PICKED.size} 项`
}
window.toggleAddContactPick = function (key, checked) {
  if (checked) ADD_CONTACTS_PICKED.add(key)
  else ADD_CONTACTS_PICKED.delete(key)
  document.getElementById('dlg-add-count').textContent = `已选 ${ADD_CONTACTS_PICKED.size} 项`
}
window.selectAllAvailableContacts = function () {
  for (const e of getAddDialogEntries()) {
    if (!e.alreadyAdded) ADD_CONTACTS_PICKED.add(`${e.channelType}:${e.channelId}`)
  }
  renderAddContactsList()
}
window.confirmImportSelectedContacts = async function () {
  const acc = getSelectedSessionAccount()
  if (!acc) return
  const keys = Array.from(ADD_CONTACTS_PICKED)
  if (!keys.length) {
    await notify('请先勾选至少一个好友或群')
    return
  }
  const byKey = new Map(
    [
      ...REMOTE_CONTACTS_CACHE.groups.map((g) => [`group:${g.channelId}`, { ...g, channelType: 'group' }]),
      ...REMOTE_CONTACTS_CACHE.friends.map((f) => [`private:${f.channelId}`, { ...f, channelType: 'private' }]),
    ],
  )
  let lastSid = ''
  for (const k of keys) {
    const item = byKey.get(k)
    if (!item) continue
    const res = await api('/api/session/create', {
      accountId: acc.accountId,
      channelType: item.channelType,
      channelId: item.channelId,
      name: item.name,
    })
    if (res?.session?.sessionId) lastSid = res.session.sessionId
  }
  ADD_CONTACTS_PICKED.clear()
  REMOTE_CONTACTS_CACHE.ok = false
  closeAddContactDialog()
  if (lastSid) SELECTED_SESSION_ID = lastSid
  await refreshState()
}
window.manualAddContactFromDialog = async function () {
  const acc = getSelectedSessionAccount()
  if (!acc) return
  const channelType = document.getElementById('dlg-manual-type').value
  const channelId = document.getElementById('dlg-manual-id').value.trim()
  const name = document.getElementById('dlg-manual-name').value.trim() || channelId
  if (!channelId) {
    await notify('请输入群号或 QQ 号')
    return
  }
  const res = await api('/api/session/create', { accountId: acc.accountId, channelType, channelId, name })
  document.getElementById('dlg-manual-id').value = ''
  document.getElementById('dlg-manual-name').value = ''
  REMOTE_CONTACTS_CACHE.ok = false
  closeAddContactDialog()
  if (res?.session?.sessionId) SELECTED_SESSION_ID = res.session.sessionId
  await refreshState()
}
window.toggleSessionFavorite = async function () {
  const s = getSelectedSession()
  if (!s) return
  await api('/api/session/update', { sessionId: s.sessionId, favorite: !s.favorite })
  await refreshState()
}
window.saveSessionMeta = async function () {
  const s = getSelectedSession()
  if (!s) return
  await api('/api/session/update', {
    sessionId: s.sessionId,
    remark: document.getElementById('sess-remark-in').value,
    groupTag: document.getElementById('sess-grouptag-in').value
  })
  await refreshState()
}

// 宿主会话拉取与绑定
window.loadRemoteHostSessions = async function (accountId) {
  const box = document.getElementById('remote-host-sessions-box')
  box.textContent = '正在拉取桌面端会话...'
  const curSess = getSelectedSession()
  const res = await api('/api/drivers/sessions', { accountId, driverId: curSess?.driverId || undefined })
  if (!res.ok) {
    box.style.color = 'var(--warn)'
    box.textContent = `注意：${res.detail}`
    return
  }
  CACHED_REMOTE_SESSIONS = res.items || []
  renderRemoteSessionDropdown(getSelectedSession().sessionId)
}
function renderRemoteSessionDropdown(sessionId) {
  const box = document.getElementById('remote-host-sessions-box')
  if (!box) return
  if (!CACHED_REMOTE_SESSIONS.length) {
    box.innerHTML = '<span class="muted">宿主暂无已有会话，可直接点「在工作区新建」。</span>'
    return
  }
  box.style.color = 'var(--text)'
  const acc = getSelectedAccount()
  const sorted = [...CACHED_REMOTE_SESSIONS].sort((a, b) => {
    const aMatch = acc && ((acc.workspaceId && a.workspaceId === acc.workspaceId) || (acc.workspaceName && a.workspaceTitle === acc.workspaceName)) ? 1 : 0
    const bMatch = acc && ((acc.workspaceId && b.workspaceId === acc.workspaceId) || (acc.workspaceName && b.workspaceTitle === acc.workspaceName)) ? 1 : 0
    if (aMatch !== bMatch) return bMatch - aMatch
    return (b.updatedAt || 0) - (a.updatedAt || 0)
  })
  box.innerHTML = `
        <div class="row" style="margin-top:4px;">
          <select id="picked-remote-sid" aria-label="宿主会话" style="flex:1;">
            ${sorted
              .map((it) => {
                const isCurWs =
                  acc && ((acc.workspaceId && it.workspaceId === acc.workspaceId) || (acc.workspaceName && it.workspaceTitle === acc.workspaceName))
                const prefix = isCurWs ? '★' : ''
                const label = it.workspaceTitle ? `${prefix}${it.workspaceTitle} · ${it.title}` : it.title
                return `<option value="${escapeHtml(it.hostSessionId)}">${escapeHtml(label)}</option>`
              })
              .join('')}
          </select>
          <button class="btn primary sm" onclick="bindPickedRemoteSession('${sessionId}')">绑定所选会话</button>
        </div>
      `
}
window.bindPickedRemoteSession = async function (sessionId) {
  const pickedId = document.getElementById('picked-remote-sid')?.value
  if (!pickedId) return
  const item = CACHED_REMOTE_SESSIONS.find((x) => x.hostSessionId === pickedId)
  const title = item ? (item.workspaceTitle ? `${item.workspaceTitle} · ${item.title}` : item.title) : pickedId
  const res = await api('/api/session/bind-host', { sessionId, hostSessionId: pickedId, hostSessionTitle: title, note: '从宿主会话列表选定' })
  const fb = document.getElementById('bind-host-feedback')
  if (fb) {
    fb.style.color = res.ok ? 'var(--ok)' : 'var(--danger)'
    fb.textContent = res.ok ? `✓ 已绑定至「${title}」` : `失败：${res.error}`
  }
  await refreshState()
}
window.bindHostSession = async function (sessionId, createNew) {
  const customId = createNew ? '' : document.getElementById('bind-host-sid-input')?.value.trim() || ''
  const res = await api('/api/session/bind-host', { sessionId, hostSessionId: customId || undefined })
  const fb = document.getElementById('bind-host-feedback')
  if (fb) {
    fb.style.color = res.ok ? 'var(--ok)' : 'var(--danger)'
    fb.textContent = res.ok ? `✓ 已绑定：${res.binding.hostSessionTitle || res.binding.hostSessionId}` : `失败：${res.error}`
  }
  await refreshState()
}
window.resetHostSession = async function (sessionId) {
  await api('/api/session/reset-host', { sessionId })
  await refreshState()
}
window.applySessionTemplate = async function () {
  await api('/api/session/update', { sessionId: getSelectedSession().sessionId, templateId: document.getElementById('cfg-template-select').value || null })
  await refreshState()
}
window.toggleSessionOpen = async function () {
  const s = getSelectedSession()
  await api('/api/session/update', { sessionId: s.sessionId, open: !s.open })
  await refreshState()
}
window.clearAllOverrides = async function () {
  await api('/api/session/update', { sessionId: getSelectedSession().sessionId, clearAllOverrides: true })
  await refreshState()
}
window.setOverride = async function (sessionId, key, value) {
  await api('/api/session/update', { sessionId, overrides: { [key]: value } })
  await refreshState()
}
window.clearOverride = async function (sessionId, key) {
  await api('/api/session/update', { sessionId, clearOverrideKeys: [key] })
  await refreshState()
}
window.toggleTrigger = async function (sessionId, field, checked) {
  const next = { ...getSelectedSession().resolved.triggers.effectiveValue, [field]: checked }
  await api('/api/session/update', { sessionId, overrides: { triggers: next } })
  await refreshState()
}
window.saveAccountDefaults = async function () {
  const acc = getSelectedAccount()
  if (!acc) return
  const capabilities = {
    approvedImageWorkflow: document.getElementById('def-image-workflow').value.trim() || null,
    approvedVideoWorkflow: document.getElementById('def-video-workflow').value.trim() || null
  }
  const changed = Object.keys(capabilities).some((k) => capabilities[k] !== acc.capabilities[k])
  if (changed && !(await ask('确认更改此账号获准的工作流？此账号所有会话将重新核验权限，旧的待发作品会停止投递。'))) return
  await api('/api/accounts/update', {
    accountId: acc.accountId,
    ...(changed ? { capabilities } : {}),
    groupDefaults: {
      participationMode: document.getElementById('def-grp-mode').value,
      reactionOnMention: document.getElementById('def-grp-react').value === 'true',
      longText: document.getElementById('def-grp-long').value,
      visionAutoUnderstand: document.getElementById('def-grp-vision').value === 'true',
      rateLimitPerMinute: Number(document.getElementById('def-grp-rate').value || 0)
    },
    privateDefaults: {
      reactionOnMention: document.getElementById('def-pri-react').value === 'true',
      longText: document.getElementById('def-pri-long').value,
      multiStepReply: document.getElementById('def-pri-multi').value === 'true',
      visionAutoUnderstand: document.getElementById('def-pri-vision').value === 'true',
      baseWaitSec: Number(document.getElementById('def-pri-wait').value || 3)
    }
  })
  document.getElementById('acc-defaults-msg').textContent = '✓ 已保存账号默认设置'
  await refreshState()
}
window.setMemberScope = async function (sessionId, select) {
  if (select.value === 'all' && !(await ask('此群将允许所有未屏蔽的成员接话。确认扩大范围吗？'))) {
    select.value = 'selected'
    return
  }
  await api('/api/session/update', { sessionId, memberScope: select.value })
  await refreshState()
}
window.addListMember = async function (sessionId, listKey, inputId) {
  const val = document.getElementById(inputId).value.trim()
  if (!val) return
  await api('/api/session/update', {
    sessionId,
    [listKey]: [...(getSelectedSession()[listKey] || []), val],
    ...(listKey === 'allowedMembers' ? { memberScope: 'selected' } : {})
  })
  await refreshState()
}
window.removeListMember = async function (sessionId, listKey, val) {
  await api('/api/session/update', {
    sessionId,
    [listKey]: (getSelectedSession()[listKey] || []).filter((x) => x !== val),
    ...(listKey === 'allowedMembers' ? { memberScope: getSelectedSession().memberScope } : {})
  })
  await refreshState()
}
let rehearsal = { sessionId: '', steps: [] }
window.resetRehearsal = function () {
  rehearsal = { sessionId: '', steps: [] }
  document.getElementById('sim-result-grid').replaceChildren()
}
window.runRuleSimulation = async function (sessionId, reset) {
  const field = (id) => document.getElementById(`sim-${id}`)
  if (reset || rehearsal.sessionId !== sessionId) rehearsal = { sessionId, steps: [] }
  if (rehearsal.steps.length >= 40) return notify('已达 40 轮，请清空后再试。')
  const item = {
    senderRole: field('role').value,
    senderKey: field('sender').value,
    text: field('text').value,
    mentionsBot: field('at').checked,
    targetSessionId: field('at').checked ? sessionId : undefined,
    repliesToBot: false,
    inFollowUpWindow: field('followup').checked,
    hasSameGroupQuote: field('quote').checked,
    quoteStep: Number(field('ref').value) || undefined,
    elapsedSec: Number(field('elapsed').value),
    onlyAtEvents: field('only-at').checked || undefined
  }
  rehearsal.steps.push(item)
  const res = await api('/api/session/simulate', { ...rehearsal, compareBots: field('multi').checked })
  if (getSelectedSession()?.sessionId !== sessionId || rehearsal.sessionId !== sessionId) return
  if (!res.ok) {
    rehearsal.steps.pop()
    return notify('请检查消息和当前会话后重试。')
  }
  const grid = field('result-grid')
  grid.innerHTML = res.rounds
    .map((round) => {
      const from = rehearsal.steps[round.step - 1]
      return `<strong style="grid-column:1/-1">第 ${round.step} 轮 · ${escapeHtml(
        from.senderKey
      )} · ${escapeHtml(from.text)} ${escapeHtml(round.conflict)}</strong>${round.results
        .map(
          (r) =>
            `<div class="subpanel">${escapeHtml(r.botName)} · ${escapeHtml(
              r.bridgeDecision.tag
            )}<div class="muted">${escapeHtml(r.bridgeDecision.reason)}</div></div>` +
            `<div class="subpanel">${escapeHtml(r.hostPayloadPreview)}</div>` +
            `<div class="subpanel">${escapeHtml(r.taskAndDeliveryPreview)}<div class="muted">${escapeHtml(r.sessionId)}</div></div>`
        )
        .join('')}`
    })
    .join('')
}

let MCP_CONFIG_DATA = null
let MCP_FORMAT = 'json'
const MCP_TOOL_CATALOG = [
  { name: 'qq_list_open_sessions', desc: '查询当前已开放收发的 QQ 私聊与群聊会话列表及合法 sessionId。' },
  { name: 'qq_send_text', desc: '向指定已开放 QQ 会话发送文字消息（适合后台创作子代理完工后主动回报）。' },
  { name: 'qq_send_voice', desc: '将本机已生成的音频文件（如语音室生成的 WAV/MP3）作为 QQ 语音条发回原会话。' },
  { name: 'qq_send_image', desc: '将本机图片（如艺术工坊成图）发回指定已开放的 QQ 会话。' },
  { name: 'qq_send_video', desc: '将本机 MP4 视频作品单独发送至指定已开放的 QQ 会话。' },
  { name: 'qq_send_poke', desc: '在指定 QQ 群或私聊里主动戳一戳对方。' },
  { name: 'qq_react_emoji', desc: '给指定 QQ 会话中的某条消息贴 QQ 表情回应（set_msg_emoji_like）。' },
  { name: 'qq_collect_sticker', desc: '自主收藏喜欢的 QQ 表情包（支持聊天收到的图、本机表情目录或自画图，自动按内容去重）。' },
  { name: 'qq_discover_stickers', desc: '从机器人 QQ 收藏夹（fetch_custom_face）或本机表情包文件夹主动挑选新表情入库。' },
  { name: 'qq_search_stickers', desc: '按名称、角色或情绪标签检索已收藏的自定义 QQ 表情包。' },
  { name: 'qq_send_sticker', desc: '将已收藏的自定义表情包以 QQ 表情形态发到指定会话。' },
  { name: 'qq_manage_sticker', desc: '纠偏重命名或删除本地表情包库中的自定义表情。' }
]

function renderTagSettingRow({ sessionId, key, title, desc, field, placeholder }) {
  const isOverridden = field?.source === 'session-override'
  const srcBadge = isOverridden
    ? `<span class="badge purple">本会话覆盖</span>`
    : field?.source === 'template'
      ? `<span class="badge accent">${escapeHtml(field.sourceLabel)}</span>`
      : `<span class="badge">默认</span>`
  const resetBtn = isOverridden ? `<button class="btn xs ghost" aria-label="重置${title}" onclick="clearOverride('${sessionId}','${key}')">重置</button>` : ''
  const list = Array.isArray(field?.effectiveValue) ? field.effectiveValue : []
  const inputId = `tag-in-${key}`
  return `
        <div class="dss-setting-row vertical">
          <div class="setting-head">
            <div class="dss-setting-info">
              <div class="dss-setting-title">${title} ${srcBadge}</div>
              <div class="dss-setting-hint">${desc}</div>
            </div>
            ${resetBtn}
          </div>
          <div class="tag-editor" onclick="document.getElementById('${inputId}')?.focus()">
            ${list.map((w, idx) => `<span class="tag-chip">${escapeHtml(w)}<button type="button" onclick="event.stopPropagation();removeTagItem('${sessionId}','${key}',${idx})" aria-label="删除${escapeHtml(w)}" title="删除">×</button></span>`).join('')}
            <input type="text" id="${inputId}" aria-label="${escapeHtml(title)}" placeholder="${escapeHtml(placeholder)}"
              onkeydown="if(!event.isComposing && (event.key==='Enter'||event.key===','||event.key==='，')){event.preventDefault();addTagItem('${sessionId}','${key}','${inputId}');}" />
            <button type="button" class="btn xs primary" onclick="event.stopPropagation();addTagItem('${sessionId}','${key}','${inputId}')">+ 添加</button>
          </div>
        </div>
      `
}

window.addTagItem = async function (sessionId, key, inputId) {
  const el = document.getElementById(inputId)
  if (!el) return
  const parts = el.value
    .split(/[,，]/)
    .map((s) => s.trim())
    .filter(Boolean)
  if (!parts.length) return
  const cur = getSelectedSession()?.resolved?.[key]?.effectiveValue || []
  const next = Array.from(new Set([...cur, ...parts]))
  el.value = ''
  await api('/api/session/update', { sessionId, overrides: { [key]: next } })
  await refreshState()
}

window.removeTagItem = async function (sessionId, key, idx) {
  const cur = [...(getSelectedSession()?.resolved?.[key]?.effectiveValue || [])]
  cur.splice(idx, 1)
  await api('/api/session/update', { sessionId, overrides: { [key]: cur } })
  await refreshState()
}

window.setSessionDriver = async function (sessionId, driverId) {
  await api('/api/session/update', { sessionId, driverId: driverId || null })
  await refreshState()
}

async function loadMcpConfig() {
  MCP_CONFIG_DATA = await api('/api/mcp-config').catch(() => ({ ok: false }))
  renderMcpPanel()
}

window.switchMcpFormat = function (fmt) {
  MCP_FORMAT = fmt
  markChoice('mcpfmt', fmt)
  renderMcpPanel()
}

function renderMcpPanel() {
  const pill = document.getElementById('mcp-service-pill')
  const box = document.getElementById('mcp-code-display')
  const hint = document.getElementById('mcp-entry-hint')
  const grid = document.getElementById('mcp-tool-grid')
  if (grid && !grid.children.length) {
    grid.innerHTML = MCP_TOOL_CATALOG.map(
      (t) => `
          <div class="mcp-tool-card">
            <div class="mcp-tool-name notranslate" translate="no">${escapeHtml(t.name)}</div>
            <div class="muted" style="font-size:12px;">${escapeHtml(t.desc)}</div>
          </div>
        `
    ).join('')
  }
  if (!MCP_CONFIG_DATA) return
  const { ok, bridgeUrl, entryScript, codexCli, genericJson } = MCP_CONFIG_DATA
  const config = MCP_FORMAT === 'codex' ? codexCli : genericJson
  const ready = ok && config
  pill.className = ready ? 'badge ok' : 'badge warn'
  pill.textContent = ready ? `本机服务在线 · ${bridgeUrl}` : '配置读取失败'
  box.textContent = ready ? config : '请确认 QQ 桥接服务已启动，再刷新页面。'
  document.getElementById('btn-copy-mcp').disabled = !ready
  hint.hidden = !ready
  if (ready)
    hint.innerHTML = `桥接入口：<code class="notranslate" translate="no">${escapeHtml(entryScript)}</code>（在 DeepSeek Harness 等宿主中添加此配置，已有其他服务时仅合并 <code class="notranslate" translate="no">dss_qq_bridge</code>；请保持本机 QQ 桥服务运行）。`
}

window.copyMcpConfig = async function () {
  const txt = MCP_FORMAT === 'codex' ? MCP_CONFIG_DATA?.codexCli : MCP_CONFIG_DATA?.genericJson
  if (!MCP_CONFIG_DATA?.ok || !txt) return
  try {
    await navigator.clipboard.writeText(txt)
  } catch {
    return notify('无法写入剪贴板，请手动选中并复制配置。')
  }
  const btn = document.getElementById('btn-copy-mcp')
  btn.textContent = '✓ 已复制配置'
  setTimeout(() => {
    btn.textContent = '一键复制配置'
  }, 1800)
}
window.saveAsrConfig = async function () {
  const msg = document.getElementById('asr-save-msg')
  msg.textContent = '正在保存…'
  const result = await api('/api/asr-fallback/config', {
    enabled: document.getElementById('asr-enabled').checked,
    endpointUrl: document.getElementById('asr-url').value.trim(),
    model: document.getElementById('asr-model').value.trim(),
    apiKey: document.getElementById('asr-key').value.trim() || undefined
  }).catch(() => null)
  msg.textContent = result?.ok ? '✓ 已保存' : '配置未保存，请检查 QQ 桥接服务后重试。'
  if (result?.ok) await refreshState()
}
function fileToBase64(file) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader()
    reader.onload = () => resolve(String(reader.result || ''))
    reader.onerror = () => reject(reader.error || new Error('读取文件失败'))
    reader.readAsDataURL(file)
  })
}
window.handleLocalStickerUpload = async function (fileList, isDirMode) {
  const msg = document.getElementById('stk-import-msg')
  const files = Array.from(fileList || []).filter((f) => /\.(png|jpe?g|gif|webp)$/i.test(f.name))
  if (!files.length) {
    if (msg) {
      msg.style.display = 'block'
      msg.style.color = 'var(--warn)'
      msg.textContent = '注意：未选中受支持的图片文件（支持 PNG / JPG / GIF / WebP）'
    }
    return
  }
  if (msg) {
    msg.style.display = 'block'
    msg.style.color = 'var(--muted)'
    msg.textContent = `正在导入 0 / ${files.length} 张图片...`
  }

  let totalAdded = 0
  let totalDup = 0
  let totalInvalid = 0
  const chunkSize = 8
  for (let i = 0; i < files.length; i += chunkSize) {
    const slice = files.slice(i, i + chunkSize)
    const payload = []
    for (const f of slice) {
      try {
        const rel = (f.webkitRelativePath || '').split('/')
        const subfolder = isDirMode && rel.length >= 3 ? rel[rel.length - 2] : ''
        const dataBase64 = await fileToBase64(f)
        payload.push({ filename: f.name, dataBase64, subfolder })
      } catch {
        totalInvalid++
      }
    }
    const res = await api('/api/stickers/import-files', { files: payload })
    totalAdded += res.added || 0
    totalDup += res.skippedDup || 0
    totalInvalid += res.skippedInvalid || 0
    if (msg) msg.textContent = `正在导入 ${Math.min(i + chunkSize, files.length)} / ${files.length} 张图片...`
  }
  document.getElementById('stk-files-picker').value = ''
  document.getElementById('stk-dir-picker').value = ''
  if (msg) {
    msg.style.color = totalAdded > 0 ? 'var(--ok)' : 'var(--muted)'
    msg.textContent = `✓ 批量导入完成：新增 ${totalAdded} 张${totalDup ? `，去重跳过 ${totalDup} 张` : ''}${totalInvalid ? `，忽略无效/超限 ${totalInvalid} 个` : ''}`
  }
  await refreshState()
}
window.importStickerFolder = async function () {
  const folderPath = document.getElementById('stk-folder-path').value.trim()
  const defaultEmotion = document.getElementById('stk-default-emotion').value.trim()
  const recursive = document.getElementById('stk-recursive').checked
  const msg = document.getElementById('stk-folder-msg')
  if (!folderPath) {
    msg.style.color = 'var(--warn)'
    msg.textContent = '注意：请先输入本机文件夹绝对路径，或直接点右上角「选文件夹导入」'
    return
  }
  msg.style.color = 'var(--muted)'
  msg.textContent = '正在扫描导入...'
  const res = await api('/api/stickers/import-folder', {
    folderPath,
    defaultEmotion: defaultEmotion || undefined,
    recursive,
    saveAsLocalFolder: true
  })
  msg.style.color = res.ok ? 'var(--ok)' : 'var(--danger)'
  msg.textContent = `${res.ok ? '✓' : '失败：'} ${res.detail}`
  await refreshState()
}
window.applyAsrPreset = function (kind) {
  const urlEl = document.getElementById('asr-url')
  const modEl = document.getElementById('asr-model')
  const enEl = document.getElementById('asr-enabled')
  if (kind === 'siliconflow') {
    urlEl.value = 'https://api.siliconflow.cn/v1/audio/transcriptions'
    modEl.value = 'FunAudioLLM/SenseVoiceSmall'
  } else if (kind === 'openai') {
    urlEl.value = 'https://api.openai.com/v1/audio/transcriptions'
    modEl.value = 'whisper-1'
  } else if (kind === 'local') {
    urlEl.value = 'http://127.0.0.1:8000/v1/audio/transcriptions'
    modEl.value = 'whisper-1'
  }
  if (enEl) enEl.checked = true
  const msg = document.getElementById('asr-save-msg')
  if (msg) {
    msg.style.color = 'var(--accent)'
    msg.textContent = '已填好预设，填上 API Key 后点「保存 ASR 配置」即可'
  }
}
window.renameSticker = async function (id, oldName) {
  const next = await requestText('修改名称：', oldName)
  if (!next || next === oldName) return
  await api('/api/stickers/update', { id, name: next })
  await refreshState()
}
window.deleteSticker = async function (id) {
  await api('/api/stickers/delete', { id })
  await refreshState()
}
window.askDiagnosis = async function () {
  const res = await api('/api/diagnostics/ask', { question: document.getElementById('diag-q').value })
  document.getElementById('diag-answer').textContent = res.answer
}

refreshState()
loadMcpConfig()
connectWS()
