import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn, execFile, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { promisify } from 'node:util';
import type {
  HostCapabilityManifest,
  HostProbeResult,
  HostTurnInput,
  HostTurnResult,
} from '../types/protocol.js';
import type { HostDriver, HostRemoteSessionSummary, HostRemoteWorkspaceSummary } from './host-driver.js';
import { formatEmojiPolicyHint, formatNaturalAmbientPrompt } from '../adapters/qq-faces.js';

const execFileAsync = promisify(execFile);

interface PendingRpc {
  resolve: (result: Record<string, unknown>) => void;
  reject: (err: Error) => void;
  timer: NodeJS.Timeout;
}

interface ActiveTurnWaiter {
  resolve: (result: HostTurnResult) => void;
  textChunks: string[];
  streamedSteps: Set<string>;
  onIntermediateStep?: (text: string) => void;
  turnId: string;
  sessionKey: string;
}

/**
 * 真实 Codex Desktop 桌面端驱动
 * 自动定位本机安装的 OpenAI Codex 桌面端内核（无需额外安装 CLI）：
 * - Windows 自动探测 WindowsApps 中的 OpenAI.Codex 桌面端内置内核，macOS 自动探测 /Applications/Codex.app
 * - 与 Codex 桌面端共享同一份 ~/.codex 登录态、工作区、会话记录、MCP 与记忆
 * - 支持拉取 Codex 桌面端真实工作区（project/list）、真实会话列表（thread/list）、新建隔离会话（thread/start）、多模态图片与回合中断
 */
export class CodexAppServerDriver implements HostDriver {
  readonly id = 'codex-real-app-server';
  readonly capabilities: HostCapabilityManifest = {
    driverId: 'codex-real-app-server',
    hostType: 'codex',
    displayName: 'Codex Desktop (桌面端接入)',
    runtimeKind: 'persistent',
    supportsIntermediateSteps: true,
    supportsNativeCancel: true,
    supportsNativeMultimodal: true,
    toolExecutionMode: 'host-mcp',
    notes: '直连本机 OpenAI Codex 桌面端内核，共享桌面端工作区、会话列表、MCP 与记忆，支持拉取/新建桌面端会话、原生多模态图片与回合中断。',
  };

  private command: string;
  private resolvedDesktopBin: string | null = null;
  private args: string[];
  private cwd: string;
  private proc: ChildProcessWithoutNullStreams | null = null;
  private initialized = false;
  private nextRpcId = 1;
  private stdoutBuf = '';

  private readonly pendingRpc = new Map<number, PendingRpc>();
  private readonly threadMap = new Map<string, string>();
  private readonly activeTurns = new Map<string, ActiveTurnWaiter>();
  private readonly sessionActiveTurnId = new Map<string, string>();

  constructor(options: { command?: string; args?: string[]; cwd?: string } = {}) {
    this.command = options.command || 'auto';
    this.args = options.args ?? ['app-server'];
    this.cwd = options.cwd || process.cwd();
  }

  getConfig(): { command: string; cwd: string; detectedBinary?: string } {
    return {
      command: this.command,
      cwd: this.cwd,
      ...(this.resolvedDesktopBin ? { detectedBinary: this.resolvedDesktopBin } : {}),
    };
  }

  updateConfig(patch: { command?: string; cwd?: string }): void {
    if (patch.command !== undefined) {
      const nextCmd = patch.command.trim() || 'auto';
      if (nextCmd !== this.command) {
        this.command = nextCmd;
        this.resolvedDesktopBin = null;
        this.shutdown();
      }
    }
    if (patch.cwd) this.cwd = patch.cwd;
  }

  /** 自动定位本机 Codex Desktop 内置内核可执行文件（零 CLI 依赖） */
  private async resolveDesktopBinary(): Promise<string> {
    const raw = (this.command || '').trim();
    // 明确指定了自定义命令或绝对路径（如测试夹具传入 process.execPath，或用户手填路径）
    if (raw && raw !== 'auto' && raw !== 'codex') {
      return raw;
    }
    if (this.resolvedDesktopBin && fs.existsSync(this.resolvedDesktopBin)) {
      return this.resolvedDesktopBin;
    }

    if (process.platform === 'win32') {
      // 1) 查询微软商店安装的 OpenAI.Codex 桌面端安装目录
      try {
        const { stdout } = await execFileAsync(
          'powershell.exe',
          [
            '-NoProfile',
            '-Command',
            "(Get-AppxPackage -Name 'OpenAI.Codex' -ErrorAction SilentlyContinue | Select-Object -First 1).InstallLocation",
          ],
          { timeout: 6000, windowsHide: true },
        );
        const installLoc = stdout.trim();
        if (installLoc) {
          const candidate = path.join(installLoc, 'app', 'resources', 'codex.exe');
          if (fs.existsSync(candidate)) {
            this.resolvedDesktopBin = candidate;
            return candidate;
          }
        }
      } catch {
        // 继续尝试常见桌面端路径
      }

      // 2) 检查 LocalAppData 桌面端安装路径
      const localAppData = process.env.LOCALAPPDATA || '';
      const winCandidates = [
        localAppData ? path.join(localAppData, 'Programs', 'Codex', 'resources', 'codex.exe') : '',
        localAppData ? path.join(localAppData, 'Programs', 'OpenAI Codex', 'resources', 'codex.exe') : '',
      ].filter(Boolean);
      for (const c of winCandidates) {
        if (fs.existsSync(c)) {
          this.resolvedDesktopBin = c;
          return c;
        }
      }
    } else if (process.platform === 'darwin') {
      const macCandidates = [
        '/Applications/Codex.app/Contents/Resources/codex',
        path.join(os.homedir(), 'Applications', 'Codex.app', 'Contents', 'Resources', 'codex'),
      ];
      for (const c of macCandidates) {
        if (fs.existsSync(c)) {
          this.resolvedDesktopBin = c;
          return c;
        }
      }
    }

    return raw && raw !== 'auto' ? raw : 'codex';
  }

  shutdown(): void {
    if (this.proc) {
      this.proc.kill('SIGTERM');
      this.proc = null;
    }
    this.initialized = false;
    for (const [, rpc] of this.pendingRpc) {
      clearTimeout(rpc.timer);
      rpc.reject(new Error('Codex Desktop 内核连接已关闭'));
    }
    this.pendingRpc.clear();
  }

  async probe(_agentName: string, _soulId: string | null): Promise<HostProbeResult> {
    try {
      const bin = await this.resolveDesktopBinary();
      const isDirectExe = path.isAbsolute(bin) && fs.existsSync(bin);
      const { stdout } = isDirectExe
        ? await execFileAsync(bin, ['--version'], { timeout: 6000, windowsHide: true })
        : process.platform === 'win32'
          ? await execFileAsync('cmd.exe', ['/c', bin, '--version'], { timeout: 6000, windowsHide: true })
          : await execFileAsync(bin, ['--version'], { timeout: 6000 });
      return {
        online: true,
        authenticated: true,
        agentReady: true,
        soulReady: true,
        capabilities: this.capabilities,
        reason: `已探测到本机 Codex Desktop 桌面端（${stdout.trim()}），可直接拉取桌面端工作区与会话`,
      };
    } catch {
      return {
        online: false,
        authenticated: false,
        agentReady: false,
        soulReady: false,
        capabilities: this.capabilities,
        reason: '未检测到本机 OpenAI Codex 桌面端，请先安装并打开 Codex Desktop，或在下方备选路径手动指定内置内核位置',
      };
    }
  }

  async listHostWorkspaces(): Promise<HostRemoteWorkspaceSummary[]> {
    const out: HostRemoteWorkspaceSummary[] = [];
    const seenPaths = new Set<string>();
    const addWs = (workspaceId: string, title: string, dirPath: string) => {
      const cleanPath = dirPath.trim();
      if (!cleanPath) return;
      const key = cleanPath.toLowerCase();
      if (seenPaths.has(key)) return;
      seenPaths.add(key);
      out.push({
        workspaceId,
        title: title.trim() || path.basename(cleanPath) || cleanPath,
        path: cleanPath,
        sessionIds: [],
      });
    };

    try {
      await this.ensureServerRunning();
      const res = await this.rpcCall('project/list', {});
      const list = (res.data ?? res.projects ?? res.items ?? []) as Array<{
        id?: string;
        name?: string;
        roots?: Array<{ path?: string } | string>;
      }>;
      for (const proj of list) {
        const firstRoot = proj.roots?.[0];
        const rootPath = typeof firstRoot === 'string' ? firstRoot : firstRoot?.path || '';
        if (rootPath) {
          addWs(String(proj.id || rootPath), String(proj.name || path.basename(rootPath)), rootPath);
        }
      }
    } catch {
      // 回退到读取 Codex 桌面端本地全局状态里的项目列表
    }

    if (out.length === 0) {
      try {
        const stateFile = path.join(os.homedir(), '.codex', '.codex-global-state.json');
        if (fs.existsSync(stateFile)) {
          const parsed = JSON.parse(fs.readFileSync(stateFile, 'utf8')) as Record<string, unknown>;
          const localProjects = parsed['local-projects'];
          const entries = Array.isArray(localProjects)
            ? localProjects
            : localProjects && typeof localProjects === 'object'
              ? Object.values(localProjects)
              : [];
          for (const item of entries) {
            const p = item as { id?: string; name?: string; rootPaths?: string[] };
            const firstPath = Array.isArray(p.rootPaths) ? p.rootPaths[0] : '';
            if (firstPath) {
              addWs(String(p.id || firstPath), String(p.name || path.basename(firstPath)), firstPath);
            }
          }
        }
      } catch {
        // ignore fallback read error
      }
    }

    return out;
  }

  async listHostSessions(): Promise<HostRemoteSessionSummary[]> {
    await this.ensureServerRunning();
    const res = await this.rpcCall('thread/list', { limit: 60 });
    const rawList = (res.data ?? res.threads ?? res.items ?? []) as Array<{
      id?: string;
      name?: string;
      preview?: string;
      cwd?: string;
      ephemeral?: boolean;
      parentThreadId?: string | null;
      updatedAt?: number | string;
      createdAt?: number | string;
    }>;

    const items: HostRemoteSessionSummary[] = [];
    for (const t of rawList) {
      if (!t.id || t.ephemeral || t.parentThreadId) continue;
      const rawTitle = (t.name || t.preview || '').replace(/\s+/g, ' ').trim();
      const title = rawTitle ? rawTitle.slice(0, 48) : `Codex 会话 (${t.id.slice(0, 8)})`;
      items.push({
        hostSessionId: String(t.id),
        title,
        cwd: t.cwd ? String(t.cwd) : undefined,
        updatedAt: typeof t.updatedAt === 'number' ? t.updatedAt : undefined,
      });
    }
    return items;
  }

  async createHostSession(title?: string, cwd?: string): Promise<{ hostSessionId: string; title?: string }> {
    await this.ensureServerRunning();
    const res = await this.rpcCall('thread/start', { cwd: cwd || this.cwd });
    const thread = (res.thread ?? res) as { id?: string };
    const threadId = String(thread.id ?? `thread_${crypto.randomBytes(4).toString('hex')}`);
    if (title?.trim()) {
      try {
        await this.rpcCall('thread/name/set', { threadId, name: title.trim() });
      } catch {
        // 部分版本不支持独立命名接口时忽略
      }
    }
    return { hostSessionId: threadId, title: title?.trim() || threadId };
  }

  private async ensureServerRunning(): Promise<void> {
    if (this.proc && this.initialized) return;

    const bin = await this.resolveDesktopBinary();
    const isWin = process.platform === 'win32';
    const isDirectExecutable =
      bin === process.execPath || bin === 'node' || (path.isAbsolute(bin) && fs.existsSync(bin));
    const child =
      isWin && !isDirectExecutable
        ? spawn('cmd.exe', ['/c', bin, ...this.args], {
            cwd: this.cwd,
            stdio: ['pipe', 'pipe', 'pipe'],
            windowsHide: true,
          })
        : spawn(bin, this.args, {
            cwd: this.cwd,
            stdio: ['pipe', 'pipe', 'pipe'],
            windowsHide: true,
          });

    this.proc = child;
    child.stdout.on('data', (chunk: Buffer) => this.handleStdout(chunk.toString('utf8')));
    child.on('exit', () => {
      this.proc = null;
      this.initialized = false;
    });

    await this.rpcCall('initialize', {
      clientInfo: { name: 'dss_qq_bridge', version: '0.2.5' },
      capabilities: { experimentalApi: true },
    });
    this.sendRaw({ method: 'initialized' });
    this.initialized = true;
  }

  private sendRaw(payload: Record<string, unknown>): void {
    if (!this.proc) throw new Error('Codex App Server 未运行');
    this.proc.stdin.write(`${JSON.stringify(payload)}\n`, 'utf8');
  }

  private rpcCall(method: string, params: Record<string, unknown>): Promise<Record<string, unknown>> {
    const id = this.nextRpcId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingRpc.delete(id);
        reject(new Error(`Codex RPC ${method} 超时`));
      }, 20_000);
      this.pendingRpc.set(id, { resolve, reject, timer });
      try {
        this.sendRaw({ id, method, params });
      } catch (err) {
        clearTimeout(timer);
        this.pendingRpc.delete(id);
        reject(err instanceof Error ? err : new Error(String(err)));
      }
    });
  }

  private handleStdout(chunk: string): void {
    this.stdoutBuf += chunk;
    const lines = this.stdoutBuf.split(/\r?\n/);
    this.stdoutBuf = lines.pop() ?? '';

    for (const raw of lines) {
      const line = raw.trim();
      if (!line.startsWith('{')) continue;
      try {
        const msg = JSON.parse(line) as Record<string, unknown>;
        if (typeof msg.id === 'number' && this.pendingRpc.has(msg.id)) {
          const waiter = this.pendingRpc.get(msg.id)!;
          this.pendingRpc.delete(msg.id);
          clearTimeout(waiter.timer);
          if (msg.error) {
            waiter.reject(new Error(JSON.stringify(msg.error)));
          } else {
            waiter.resolve((msg.result ?? {}) as Record<string, unknown>);
          }
          continue;
        }
        // 处理流式事件（item/agentMessage/delta & turn/completed）
        this.handleNotification(msg);
      } catch {
        // 忽略非 JSON 输出
      }
    }
  }

  private handleNotification(msg: Record<string, unknown>): void {
    const method = String(msg.method ?? '');
    const params = (msg.params ?? {}) as Record<string, unknown>;
    const turnId = String(params.turnId ?? params.turn_id ?? '');

    if (method === 'item/agentMessage/delta' && typeof params.delta === 'string') {
      const waiter = turnId ? this.activeTurns.get(turnId) : Array.from(this.activeTurns.values())[0];
      waiter?.textChunks.push(params.delta);
    } else if (method === 'item/completed') {
      const waiter = turnId ? this.activeTurns.get(turnId) : Array.from(this.activeTurns.values())[0];
      const item = (params.item ?? {}) as { type?: string; text?: string };
      if (waiter && item.type === 'agentMessage' && typeof item.text === 'string' && item.text.trim()) {
        const clean = item.text.trim();
        if (waiter.onIntermediateStep && !waiter.streamedSteps.has(clean)) {
          waiter.streamedSteps.add(clean);
          waiter.onIntermediateStep(clean);
        }
      }
    } else if (method === 'turn/completed') {
      const waiter = turnId ? this.activeTurns.get(turnId) : Array.from(this.activeTurns.values())[0];
      if (!waiter) return;
      this.activeTurns.delete(waiter.turnId);
      if (this.sessionActiveTurnId.get(waiter.sessionKey) === waiter.turnId) {
        this.sessionActiveTurnId.delete(waiter.sessionKey);
      }
      const status = String((params.turn as { status?: string } | undefined)?.status ?? params.status ?? 'completed');
      const fullText = waiter.textChunks.join('').trim();
      const replyText = fullText && !waiter.streamedSteps.has(fullText) ? fullText : undefined;
      waiter.resolve({
        turnId: waiter.turnId,
        status: status === 'completed' ? 'completed' : status === 'interrupted' ? 'cancelled' : 'failed',
        replyText,
      });
    }
  }

  async ensureSession(
    sessionKey: string,
    _soulId: string | null,
    cwd?: string,
  ): Promise<{ hostSessionId: string; isolated: boolean }> {
    await this.ensureServerRunning();
    let threadId = this.threadMap.get(sessionKey);
    if (!threadId) {
      const res = await this.rpcCall('thread/start', { cwd: cwd || this.cwd });
      const thread = (res.thread ?? res) as { id?: string };
      threadId = String(thread.id ?? `thread_${crypto.randomBytes(4).toString('hex')}`);
      this.threadMap.set(sessionKey, threadId);
    } else {
      await this.rpcCall('thread/resume', { threadId });
    }
    return { hostSessionId: threadId, isolated: true };
  }

  getBoundSessionId(sessionKey: string): string | null {
    return this.threadMap.get(sessionKey) ?? null;
  }

  setBoundSessionId(sessionKey: string, hostSessionId: string | null): void {
    if (hostSessionId) {
      this.threadMap.set(sessionKey, hostSessionId);
    } else {
      this.threadMap.delete(sessionKey);
    }
  }

  buildContextHint(channelType: 'private' | 'group', soulId: string | null): string {
    return channelType === 'group'
      ? `[Codex QQ 隔离群聊 ${soulId ?? ''}] 仅基于本群公开对话回复。`
      : `[Codex QQ 隔离私聊 ${soulId ?? ''}] 陪伴优先，简洁自然。`;
  }

  describeTools(): { mode: 'host-mcp' | 'bridge-structured'; exposedTools: string[] } {
    return { mode: 'host-mcp', exposedTools: ['dss-qq-mcp-restricted'] };
  }

  async cancelTurn(turnId: string): Promise<boolean> {
    if (!this.proc || !this.initialized) return false;
    try {
      await this.rpcCall('turn/interrupt', { turnId });
      return true;
    } catch {
      return false;
    }
  }

  async cancelSessionTurn(sessionKey: string): Promise<boolean> {
    const activeTurnId = this.sessionActiveTurnId.get(sessionKey);
    if (!activeTurnId) return false;
    return this.cancelTurn(activeTurnId);
  }

  async runTurn(input: HostTurnInput): Promise<HostTurnResult> {
    const fallbackTurnId = `codex_${crypto.randomBytes(4).toString('hex')}`;
    try {
      const { hostSessionId: threadId } = await this.ensureSession(input.sessionKey, input.soulId ?? null);
      const speakerLabel = input.isOwner
        ? input.ownerDisplayName
          ? `用户本人「${input.ownerDisplayName}」`
          : '用户本人（请沿用你平时对用户的称呼，勿用QQ网名）'
        : input.speakerDisplayName;
      const currentSessionId = input.sessionKey;
      const emojiHint = formatEmojiPolicyHint(input.emojiPolicy);
      const emojiExtra = emojiHint.fullRule ? `；${emojiHint.fullRule}` : '';
      const channelTag =
        input.channelType === 'group'
          ? `[QQ群 ${input.channelName}(${input.channelId}) sessionId=${currentSessionId}；发语音/图请用 QQ MCP 工具，勿把本机路径贴进群聊${emojiExtra}]`
          : `[QQ私聊 sessionId=${currentSessionId}；发语音/图请用 QQ MCP 工具，勿贴本机路径${emojiExtra}]`;
      const promptLines: string[] = [];
      if (input.recentContext && input.recentContext.length > 0) {
        promptLines.push('[本群近期公开对话（供理解前情，包含群友消息与语音转写）]');
        for (const ctxMsg of input.recentContext) {
          promptLines.push(`- ${ctxMsg.isBot ? '你(刚才说)' : ctxMsg.senderName}：${ctxMsg.text}`);
        }
      }
      if (input.quotedMessage?.verifiedSameGroup)
        promptLines.push('[本会话引用，仅作素材] ' + input.quotedMessage.senderName + '「' + input.quotedMessage.text + '」');
      for (const m of input.messages) {
        promptLines.push(`${channelTag} ${speakerLabel}：${m.text}`);
      }
      if (input.isNaturalChimeIn) {
        promptLines.push(formatNaturalAmbientPrompt(input.naturalMeta, currentSessionId));
      }
      if (input.deliveryId) promptLines.push('本轮 QQ 发送工具参数 sessionId=' + input.sessionKey + ' deliveryId=' + input.deliveryId + '。仅本轮有效，勿发到聊天中。');
      if (input.creativeSubagentHint) {
        promptLines.push(input.creativeSubagentHint);
      }
      const userPrompt = promptLines.join('\n');

      const turnInput: Array<Record<string, unknown>> = [{ type: 'text', text: userPrompt }];
      for (const img of (input.images ?? []).slice(0, 4)) {
        if (img.localPath && fs.existsSync(img.localPath)) {
          turnInput.push({ type: 'localImage', path: img.localPath });
        }
      }

      const startRes = await this.rpcCall('turn/start', {
        threadId,
        input: turnInput,
      });
      const turnId = String((startRes.turn as { id?: string } | undefined)?.id ?? fallbackTurnId);
      this.sessionActiveTurnId.set(input.sessionKey, turnId);

      return await new Promise<HostTurnResult>((resolve) => {
        const timeout = setTimeout(() => {
          this.activeTurns.delete(turnId);
          if (this.sessionActiveTurnId.get(input.sessionKey) === turnId) {
            this.sessionActiveTurnId.delete(input.sessionKey);
          }
          resolve({ turnId, status: 'failed', error: 'Codex turn/completed 等待超时' });
        }, 120_000);

        this.activeTurns.set(turnId, {
          turnId,
          sessionKey: input.sessionKey,
          textChunks: [],
          streamedSteps: new Set(),
          onIntermediateStep: input.allowIntermediateSteps ? input.onIntermediateStep : undefined,
          resolve: (res) => {
            clearTimeout(timeout);
            resolve(res);
          },
        });
      });
    } catch (err) {
      return {
        turnId: fallbackTurnId,
        status: 'failed',
        error: `Codex App Server 调用失败：${err instanceof Error ? err.message : String(err)}`,
      };
    }
  }
}
