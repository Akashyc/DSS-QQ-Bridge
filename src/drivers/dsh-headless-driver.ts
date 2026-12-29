import crypto from 'node:crypto';
import { spawn, execFile, type ChildProcess } from 'node:child_process';
import { promisify } from 'node:util';
import type {
  HostCapabilityManifest,
  HostProbeResult,
  HostTurnInput,
  HostTurnResult,
} from '../types/protocol.js';
import type { HostDriver } from './host-driver.js';
import { formatEmojiPolicyHint, formatNaturalAmbientPrompt } from '../adapters/qq-faces.js';

const execFileAsync = promisify(execFile);

export interface DshHeadlessDriverOptions {
  /** DSH CLI 可执行命令或绝对路径，默认 'dsh' */
  command?: string;
  /** 使用的 DSH profile，默认 'headless' */
  profile?: string;
  /** 隔离工作目录（避免默认读写日常项目目录） */
  cwd?: string;
  /** 单轮超时（毫秒），默认 90s */
  timeoutMs?: number;
}

/**
 * 真实 DeepSeek Harness (DSH) 驱动
 * 通过本机已安装的 `dsh --profile <profile> --json [--session-id <id>] -` 执行真实对话：
 * - 每个 QQ 会话独立维护自己的 DSH `sessionId`，首次自动创建，后续 `--session-id` 续聊
 * - 解析 NDJSON 事件流（session / status / delta / final），支持在途 kill 中断
 * - 自动透传真实错误（如余额不足 QUOTA、鉴权失败等）到诊断面板
 */
export class DshHeadlessDriver implements HostDriver {
  readonly id = 'dsh-real-headless';
  readonly capabilities: HostCapabilityManifest = {
    driverId: 'dsh-real-headless',
    hostType: 'dsh',
    displayName: '真实 DSH (Headless 驱动)',
    runtimeKind: 'ephemeral-cli',
    supportsIntermediateSteps: true,
    supportsNativeCancel: true,
    supportsNativeMultimodal: false,
    toolExecutionMode: 'bridge-structured',
    notes: '直连本机真实 DeepSeek Harness CLI（dsh --profile headless --json），按 QQ 通道独立维护 DSH sessionId 续聊。',
  };

  private command: string;
  private profile: string;
  private cwd: string;
  private timeoutMs: number;

  /** QQ sessionKey -> 真实 DSH persisted sessionId */
  private readonly dshSessions = new Map<string, string>();
  /** turnId -> 正在运行的子进程，用于原生在途取消 */
  private readonly runningProcs = new Map<string, ChildProcess>();

  constructor(options: DshHeadlessDriverOptions = {}) {
    this.command = options.command || 'dsh';
    this.profile = options.profile || 'headless';
    this.cwd = options.cwd || process.cwd();
    this.timeoutMs = options.timeoutMs ?? 90_000;
  }

  getConfig(): { command: string; profile: string; cwd: string } {
    return { command: this.command, profile: this.profile, cwd: this.cwd };
  }

  updateConfig(patch: Partial<DshHeadlessDriverOptions>): void {
    if (patch.command) this.command = patch.command;
    if (patch.profile) {
      if (patch.profile !== this.profile) {
        this.dshSessions.clear(); // 切换 profile 后旧 sessionId 不跨 profile 复用
      }
      this.profile = patch.profile;
    }
    if (patch.cwd) this.cwd = patch.cwd;
  }

  async probe(_agentName: string, _soulId: string | null): Promise<HostProbeResult> {
    try {
      const isWin = process.platform === 'win32';
      const { stdout } = isWin
        ? await execFileAsync('cmd.exe', ['/c', this.command, '--version'], { timeout: 8000 })
        : await execFileAsync(this.command, ['--version'], { timeout: 8000 });
      const version = stdout.trim();
      return {
        online: true,
        authenticated: true,
        agentReady: true,
        soulReady: true,
        capabilities: this.capabilities,
        reason: `已探测到本机真实 DSH ${version}（profile=${this.profile}）`,
      };
    } catch (err) {
      return {
        online: false,
        authenticated: false,
        agentReady: false,
        soulReady: false,
        capabilities: this.capabilities,
        reason: `无法调用本机 DSH CLI (${this.command})：${err instanceof Error ? err.message : String(err)}`,
      };
    }
  }

  async ensureSession(sessionKey: string, _soulId: string | null): Promise<{ hostSessionId: string; isolated: boolean }> {
    const existing = this.dshSessions.get(sessionKey);
    return {
      hostSessionId: existing ?? 'pending-first-turn',
      isolated: true,
    };
  }

  getBoundSessionId(sessionKey: string): string | null {
    return this.dshSessions.get(sessionKey) ?? null;
  }

  setBoundSessionId(sessionKey: string, hostSessionId: string | null): void {
    if (hostSessionId) {
      this.dshSessions.set(sessionKey, hostSessionId);
    } else {
      this.dshSessions.delete(sessionKey);
    }
  }

  buildContextHint(channelType: 'private' | 'group', soulId: string | null): string {
    const roleLine = soulId ? `你当前以「${soulId === 'estrella' ? '艾斯特拉' : soulId}」的身份在 QQ 中交流。` : '';
    const scopeLine =
      channelType === 'group'
        ? '当前为 QQ 群聊公开场合：只围绕本群消息自然回复，保持简洁口语化，不要泄露私聊内容或本机路径。'
        : '当前为本人私聊场合：语气自然温暖，陪伴优先。';
    return `${roleLine}${scopeLine}`;
  }

  describeTools(): { mode: 'host-mcp' | 'bridge-structured'; exposedTools: string[] } {
    return {
      mode: 'bridge-structured',
      exposedTools: ['dsh-profile-tools'],
    };
  }

  async cancelTurn(turnId: string): Promise<boolean> {
    const child = this.runningProcs.get(turnId);
    if (!child) return false;
    child.kill('SIGTERM');
    this.runningProcs.delete(turnId);
    return true;
  }

  async runTurn(input: HostTurnInput): Promise<HostTurnResult> {
    const turnId = `dsh_${crypto.randomBytes(4).toString('hex')}`;
    const existingSessionId = this.dshSessions.get(input.sessionKey);

    const args = ['--profile', this.profile, '--json', '--approval-policy', 'never'];
    if (existingSessionId) {
      args.push('--session-id', existingSessionId);
    }
    args.push('-');

    const promptText = this.formatPrompt(input, !existingSessionId);

    return new Promise((resolve) => {
      const isWin = process.platform === 'win32';
      const child = isWin
        ? spawn('cmd.exe', ['/c', this.command, ...args], {
            cwd: this.cwd,
            stdio: ['pipe', 'pipe', 'pipe'],
            windowsHide: true,
          })
        : spawn(this.command, args, {
            cwd: this.cwd,
            stdio: ['pipe', 'pipe', 'pipe'],
          });

      this.runningProcs.set(turnId, child);

      let stdoutBuf = '';
      let stderrBuf = '';
      let finalText = '';
      let parsedError: string | undefined;
      let sentStepNotice = false;
      let settled = false;

      const finish = (result: HostTurnResult) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        this.runningProcs.delete(turnId);
        resolve(result);
      };

      const timer = setTimeout(() => {
        child.kill('SIGTERM');
        finish({ turnId, status: 'failed', error: `DSH 响应超时（>${Math.round(this.timeoutMs / 1000)}s）` });
      }, this.timeoutMs);

      child.stdout.on('data', (chunk: Buffer) => {
        stdoutBuf += chunk.toString('utf8');
        const lines = stdoutBuf.split(/\r?\n/);
        stdoutBuf = lines.pop() ?? '';

        for (const rawLine of lines) {
          const line = rawLine.trim();
          if (!line.startsWith('{')) continue;
          try {
            const ev = JSON.parse(line) as Record<string, unknown>;
            if (ev.type === 'session' && typeof ev.sessionId === 'string') {
              this.dshSessions.set(input.sessionKey, ev.sessionId);
            } else if (
              ev.type === 'status' &&
              ev.phase === 'step_start' &&
              typeof ev.step === 'number' &&
              ev.step >= 2 &&
              input.allowIntermediateSteps &&
              input.onIntermediateStep &&
              !sentStepNotice
            ) {
              sentStepNotice = true;
              input.onIntermediateStep('稍等一下，我正在查资料整理回复~');
            } else if (ev.type === 'final') {
              if (typeof ev.sessionId === 'string') {
                this.dshSessions.set(input.sessionKey, ev.sessionId);
              }
              if (typeof ev.text === 'string') {
                finalText = ev.text.trim();
              }
              const reason = ev.reason as { kind?: string; error?: { message?: string; code?: string } } | undefined;
              if (reason?.kind === 'error') {
                parsedError = `${reason.error?.code ? `[${reason.error.code}] ` : ''}${reason.error?.message || 'DSH 执行失败'}`;
              }
            }
          } catch {
            // 忽略非 JSON 日志行
          }
        }
      });

      child.stderr.on('data', (chunk: Buffer) => {
        stderrBuf += chunk.toString('utf8');
      });

      child.on('error', (err) => {
        finish({ turnId, status: 'failed', error: `启动 DSH 进程失败：${err.message}` });
      });

      child.on('close', (code, signal) => {
        if (signal === 'SIGTERM' || signal === 'SIGKILL') {
          return finish({ turnId, status: 'cancelled' });
        }
        if (parsedError) {
          return finish({ turnId, status: 'failed', error: parsedError });
        }
        if (finalText) {
          return finish({
            turnId,
            status: 'completed',
            replyText: finalText,
          });
        }
        const errHint = stderrBuf.trim().split(/\r?\n/).slice(-2).join(' | ');
        finish({
          turnId,
          status: 'failed',
          error: `DSH 未返回正文（exit=${String(code)}）${errHint ? `：${errHint}` : ''}`,
        });
      });

      // 通过 stdin 安全传入本轮消息，避免命令行转义问题
      child.stdin.write(promptText, 'utf8');
      child.stdin.end();
    });
  }

  private formatPrompt(input: HostTurnInput, isFirstTurn: boolean): string {
    const parts: string[] = [];
    if (isFirstTurn) {
      parts.push(`[系统上下文] ${this.buildContextHint(input.channelType, input.soulId ?? null)}`);
    }
    const emojiHint = formatEmojiPolicyHint(input.emojiPolicy);
    if (emojiHint.fullRule) {
      parts.push(`[表情策略] ${emojiHint.fullRule}`);
    }
    if (input.recentContext && input.recentContext.length > 0) {
      parts.push('[本群近期公开对话]');
      for (const ctxMsg of input.recentContext) {
        parts.push(`- ${ctxMsg.isBot ? '你(刚才说)' : ctxMsg.senderName}：${ctxMsg.text}`);
      }
    }
    if (input.quotedMessage) {
      parts.push(`[引用消息] ${input.quotedMessage.senderName}：「${input.quotedMessage.text}」`);
    }
    const merged = input.messages
      .map((m) => (m.transcriptOrCaption ? `${m.text} ${m.transcriptOrCaption}`.trim() : m.text))
      .join('\n');
    const speakerLabel = input.isOwner
      ? input.ownerDisplayName
        ? `用户本人「${input.ownerDisplayName}」`
        : '用户本人（请沿用你平时对用户的称呼，勿用QQ网名）'
      : input.speakerDisplayName;
    parts.push(`${speakerLabel}：${merged}`);
    if (input.isNaturalChimeIn) {
      parts.push(formatNaturalAmbientPrompt(input.naturalMeta, input.sessionKey));
    }
    if (input.deliveryId) parts.push('本轮 QQ 发送工具参数 sessionId=' + input.sessionKey + ' deliveryId=' + input.deliveryId + '。仅本轮有效，勿发到聊天中。');
    if (input.creativeSubagentHint) {
      parts.push(input.creativeSubagentHint);
    }
    return parts.join('\n');
  }
}
