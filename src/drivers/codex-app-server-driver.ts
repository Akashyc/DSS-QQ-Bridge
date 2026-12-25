import crypto from 'node:crypto';
import { spawn, execFile, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { promisify } from 'node:util';
import type {
  HostCapabilityManifest,
  HostProbeResult,
  HostTurnInput,
  HostTurnResult,
} from '../types/protocol.js';
import type { HostDriver } from './host-driver.js';

const execFileAsync = promisify(execFile);

interface PendingRpc {
  resolve: (result: Record<string, unknown>) => void;
  reject: (err: Error) => void;
  timer: NodeJS.Timeout;
}

interface ActiveTurnWaiter {
  resolve: (result: HostTurnResult) => void;
  textChunks: string[];
  turnId: string;
}

/**
 * 真实 Codex App Server 驱动
 * 严格按架构设计文档实现常驻 stdio JSON-RPC 2.0 连接：
 * - 启动专用 `codex app-server` 子进程并完成 `initialize` / `initialized` 握手
 * - 每个 QQ 会话独立调用 `thread/start` 并持久化 `threadId`，后续通过 `thread/resume` 续聊
 * - 通过 `turn/start` 执行单轮并监听 `turn/completed` 才交付最终回答，支持 `turn/interrupt` 在途取消
 */
export class CodexAppServerDriver implements HostDriver {
  readonly id = 'codex-real-app-server';
  readonly capabilities: HostCapabilityManifest = {
    driverId: 'codex-real-app-server',
    hostType: 'codex',
    displayName: '真实 Codex (App Server 驱动)',
    runtimeKind: 'persistent',
    supportsIntermediateSteps: true,
    supportsNativeCancel: true,
    supportsNativeMultimodal: false,
    toolExecutionMode: 'host-mcp',
    notes: '常驻 stdio JSON-RPC 连接本机 codex app-server，按 QQ 通道独立 thread/start 与 thread/resume，支持原生 turn/interrupt。',
  };

  private command: string;
  private cwd: string;
  private proc: ChildProcessWithoutNullStreams | null = null;
  private initialized = false;
  private nextRpcId = 1;
  private stdoutBuf = '';

  private readonly pendingRpc = new Map<number, PendingRpc>();
  private readonly threadMap = new Map<string, string>();
  private readonly activeTurns = new Map<string, ActiveTurnWaiter>();

  constructor(options: { command?: string; cwd?: string } = {}) {
    this.command = options.command || 'codex';
    this.cwd = options.cwd || process.cwd();
  }

  getConfig(): { command: string; cwd: string } {
    return { command: this.command, cwd: this.cwd };
  }

  updateConfig(patch: { command?: string; cwd?: string }): void {
    if (patch.command && patch.command !== this.command) {
      this.command = patch.command;
      this.shutdown();
    }
    if (patch.cwd) this.cwd = patch.cwd;
  }

  shutdown(): void {
    if (this.proc) {
      this.proc.kill('SIGTERM');
      this.proc = null;
    }
    this.initialized = false;
    for (const [, rpc] of this.pendingRpc) {
      clearTimeout(rpc.timer);
      rpc.reject(new Error('Codex App Server 已关闭'));
    }
    this.pendingRpc.clear();
  }

  async probe(_agentName: string, _soulId: string | null): Promise<HostProbeResult> {
    try {
      const isWin = process.platform === 'win32';
      const { stdout } = isWin
        ? await execFileAsync('cmd.exe', ['/c', this.command, '--version'], { timeout: 6000 })
        : await execFileAsync(this.command, ['--version'], { timeout: 6000 });
      return {
        online: true,
        authenticated: true,
        agentReady: true,
        soulReady: true,
        capabilities: this.capabilities,
        reason: `已探测到本机 Codex CLI：${stdout.trim()}`,
      };
    } catch {
      return {
        online: false,
        authenticated: false,
        agentReady: false,
        soulReady: false,
        capabilities: this.capabilities,
        reason: `未在 PATH 中找到 "${this.command}"，请在「账号与多宿主驱动」填写本机 codex.exe 绝对路径后再探测`,
      };
    }
  }

  private async ensureServerRunning(): Promise<void> {
    if (this.proc && this.initialized) return;

    const isWin = process.platform === 'win32';
    const child = isWin
      ? spawn('cmd.exe', ['/c', this.command, 'app-server'], {
          cwd: this.cwd,
          stdio: ['pipe', 'pipe', 'pipe'],
          windowsHide: true,
        })
      : spawn(this.command, ['app-server'], {
          cwd: this.cwd,
          stdio: ['pipe', 'pipe', 'pipe'],
        });

    this.proc = child;
    child.stdout.on('data', (chunk: Buffer) => this.handleStdout(chunk.toString('utf8')));
    child.on('exit', () => {
      this.proc = null;
      this.initialized = false;
    });

    await this.rpcCall('initialize', {
      clientInfo: { name: 'dss_qq_bridge_demo', version: '0.1.0' },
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
    } else if (method === 'turn/completed') {
      const waiter = turnId ? this.activeTurns.get(turnId) : Array.from(this.activeTurns.values())[0];
      if (!waiter) return;
      this.activeTurns.delete(waiter.turnId);
      const status = String((params.turn as { status?: string } | undefined)?.status ?? params.status ?? 'completed');
      waiter.resolve({
        turnId: waiter.turnId,
        status: status === 'completed' ? 'completed' : status === 'interrupted' ? 'cancelled' : 'failed',
        replyText: waiter.textChunks.join('').trim() || undefined,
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

  async runTurn(input: HostTurnInput): Promise<HostTurnResult> {
    const fallbackTurnId = `codex_${crypto.randomBytes(4).toString('hex')}`;
    try {
      const { hostSessionId: threadId } = await this.ensureSession(input.sessionKey, input.soulId ?? null);
      const speakerLabel = input.isOwner
        ? input.ownerDisplayName
          ? `用户本人「${input.ownerDisplayName}」`
          : '用户本人（请沿用你平时对用户的称呼，勿用QQ网名）'
        : input.speakerDisplayName;
      const userPrompt = input.messages.map((m) => `${speakerLabel}：${m.text}`).join('\n');

      const startRes = await this.rpcCall('turn/start', {
        threadId,
        input: [{ type: 'text', text: userPrompt }],
      });
      const turnId = String((startRes.turn as { id?: string } | undefined)?.id ?? fallbackTurnId);

      return await new Promise<HostTurnResult>((resolve) => {
        const timeout = setTimeout(() => {
          this.activeTurns.delete(turnId);
          resolve({ turnId, status: 'failed', error: 'Codex turn/completed 等待超时' });
        }, 60_000);

        this.activeTurns.set(turnId, {
          turnId,
          textChunks: [],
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
