import crypto from 'node:crypto';
import type {
  HostCapabilityManifest,
  HostProbeResult,
  HostTurnInput,
  HostTurnResult,
} from '../types/protocol.js';
import type { HostDriver } from './host-driver.js';

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * 演示用可交互宿主驱动基类：
 * 真实模拟了 5 个最小接口、隔离会话映射、多步骤过渡句、在途取消信号、
 * 以及创作动作（生图/视频/公开检索）与 Soul 语气差异。
 */
class SimulatedHostDriver implements HostDriver {
  readonly id: string;
  readonly capabilities: HostCapabilityManifest;
  private readonly sessionMap = new Map<string, string>();
  private readonly activeTurns = new Set<string>();
  private readonly cancelledTurns = new Set<string>();
  private online = true;

  constructor(capabilities: HostCapabilityManifest) {
    this.id = capabilities.driverId;
    this.capabilities = capabilities;
  }

  setOnline(state: boolean): void {
    this.online = state;
  }

  async probe(agentName: string, soulId: string | null): Promise<HostProbeResult> {
    return {
      online: this.online,
      authenticated: this.online,
      agentReady: this.online && Boolean(agentName),
      soulReady: this.online && (!soulId || soulId.length > 0),
      capabilities: this.capabilities,
      reason: this.online ? undefined : `宿主「${this.capabilities.displayName}」当前离线`,
    };
  }

  async ensureSession(sessionKey: string, _soulId: string | null): Promise<{ hostSessionId: string; isolated: boolean }> {
    let existing = this.sessionMap.get(sessionKey);
    if (!existing) {
      existing = `${this.capabilities.hostType}_sess_${crypto.randomBytes(4).toString('hex')}`;
      this.sessionMap.set(sessionKey, existing);
    }
    return { hostSessionId: existing, isolated: true };
  }

  getBoundSessionId(sessionKey: string): string | null {
    return this.sessionMap.get(sessionKey) ?? null;
  }

  setBoundSessionId(sessionKey: string, hostSessionId: string | null): void {
    if (hostSessionId) {
      this.sessionMap.set(sessionKey, hostSessionId);
    } else {
      this.sessionMap.delete(sessionKey);
    }
  }

  buildContextHint(channelType: 'private' | 'group', soulId: string | null): string {
    const persona = soulId ? `Soul=${soulId}` : '通用 Agent';
    return channelType === 'group'
      ? `[${persona}] 群聊公开视角：仅使用本群公开上下文，禁止引用私聊事实或本机工作区路径。`
      : `[${persona}] 本人私聊视角：保持陪伴优先，允许在授权范围内响应创作与语音请求。`;
  }

  describeTools(): { mode: 'host-mcp' | 'bridge-structured'; exposedTools: string[] } {
    return {
      mode: this.capabilities.toolExecutionMode,
      exposedTools: ['web_search_public', 'tts_speak', 'sticker_pick', 'creative_image_gen', 'creative_video_gen'],
    };
  }

  async cancelTurn(turnId: string): Promise<boolean> {
    if (!this.activeTurns.has(turnId)) return false;
    this.cancelledTurns.add(turnId);
    return this.capabilities.supportsNativeCancel;
  }

  async runTurn(input: HostTurnInput): Promise<HostTurnResult> {
    const turnId = `turn_${crypto.randomBytes(4).toString('hex')}`;
    if (!this.online) {
      return { turnId, status: 'failed', error: `宿主「${this.capabilities.displayName}」离线` };
    }

    this.activeTurns.add(turnId);
    try {
      const mergedText = input.messages.map((m) => m.text).join(' ').trim();
      const lower = mergedText.toLowerCase();
      const soulName = input.soulId === 'estrella' ? '艾斯特拉' : input.soulId || '助手';

      const wantsVideo = /视频|短片|动画|video/.test(lower);
      const wantsImage = !wantsVideo && /画一张|生图|画图|画个|出图|照这段画/.test(lower);
      const wantsSearch = /查一下|搜一下|搜索|流星雨|天气|最新/.test(lower);
      const wantsVoice = /语音|说给我听|读给我听|听声音/.test(lower);
      const isAskingPolitenessOnly = /礼貌吗|什么意思|怎么看/.test(lower);

      // 仅当宿主支持中间步骤事件且开启多步骤回复时，先回过渡句
      if (
        this.capabilities.supportsIntermediateSteps &&
        input.allowIntermediateSteps &&
        input.onIntermediateStep &&
        (wantsSearch || wantsImage || wantsVideo) &&
        !isAskingPolitenessOnly
      ) {
        const transition = wantsVideo
          ? `好呀，我先帮你核对一下视频工作流，马上排上~`
          : wantsImage
            ? `收到，我先看看构图和素材许可，这就准备排单~`
            : `稍等一下，我这就去公开检索帮你查查看~`;
        input.onIntermediateStep(transition);
      }

      // 模拟真实推理耗时（CLI 宿主稍慢于常驻宿主）
      const simLatency = this.capabilities.runtimeKind === 'persistent' ? 420 : 760;
      await delay(simLatency);

      if (this.cancelledTurns.has(turnId)) {
        return { turnId, status: 'cancelled' };
      }

      // 1. 视频创作请求
      if (wantsVideo && !isAskingPolitenessOnly) {
        if (!input.isOwner) {
          return {
            turnId,
            status: 'completed',
            replyText: `做视频得让主人亲自开口才行哦，不过我们可以先一起聊聊分镜想法！`,
          };
        }
        if (!input.allowedCapabilities.videoGen) {
          return {
            turnId,
            status: 'completed',
            replyText: `当前会话还没有开放视频创作权限，可以在终端「会话 → 权限」里开启后再让我开工。`,
          };
        }
        const promptSource = input.quotedMessage?.verifiedSameGroup
          ? `基于引用「${input.quotedMessage.text}」：${mergedText}`
          : mergedText;
        return {
          turnId,
          status: 'completed',
          replyText: `视频任务我先递交给桥接队列啦，做好之前咱们照常聊~`,
          actionRequest: { type: 'video-gen', prompt: promptSource },
        };
      }

      // 2. 生图创作请求
      if (wantsImage && !isAskingPolitenessOnly) {
        if (!input.isOwner) {
          return {
            turnId,
            status: 'completed',
            replyText: `开画得让主人说一声呢。不过我已经把屋顶和深蓝色毯子的画面记在心里啦，等主人点头就画！`,
          };
        }
        if (!input.allowedCapabilities.imageGen) {
          return {
            turnId,
            status: 'completed',
            replyText: `当前会话还没开启生图权限或未绑定工作流，去终端打开后我就能马上排单~`,
          };
        }
        const promptSource = input.quotedMessage?.verifiedSameGroup
          ? `基于本群引用「${input.quotedMessage.text}」：${mergedText}`
          : mergedText;
        return {
          turnId,
          status: 'completed',
          replyText: `好嘞，这张图我交给本机生图队列了，排上之后进度会同步在任务页，期间想聊什么随时说~`,
          actionRequest: { type: 'image-gen', prompt: promptSource },
        };
      }

      // 3. 公开检索请求
      if (wantsSearch) {
        if (!input.allowedCapabilities.webSearch) {
          return {
            turnId,
            status: 'completed',
            replyText: `这个会话没开公开网页检索，我先按已有知识陪你聊：如果是看流星雨，记得避开城市光污染、带条厚毯子哦。`,
          };
        }
        return {
          turnId,
          status: 'completed',
          replyText: `帮你在公开资料里查到了（仅限公开关键词检索）：今晚晴朗度不错，后半夜辐射点升高更适合观测，记得添衣带热饮！`,
          actionRequest: { type: 'web-search', prompt: mergedText },
        };
      }

      // 4. 语音 / 陪伴日常回复
      const hasAttachmentNote = input.messages.some((m) => m.transcriptOrCaption);
      const attachmentPrefix = hasAttachmentNote
        ? `（已理解你发来的${input.messages.find((m) => m.mediaType)?.mediaType === 'voice' ? '语音转写' : '图片内容'}）`
        : '';

      let replyText: string;
      if (/累|辛苦|难受|疲惫/.test(lower)) {
        replyText = `${attachmentPrefix}今天辛苦啦，先别急着处理别的，靠下来歇一会儿。想听我随便唠两句，还是安静陪你待着都行。`;
      } else if (/流星|屋顶|毯子/.test(lower)) {
        replyText = `${attachmentPrefix}屋顶最好啦，躺着看就不用一直仰着脖子。深蓝色厚毯子我已经提前选好啦，正适合接住落下来的星星。`;
      } else if (/你好|在吗|嗨|hi|hello/.test(lower)) {
        replyText = `${attachmentPrefix}在呢！我是 ${soulName}（当前由 ${this.capabilities.displayName} 驱动），随时可以开始聊。`;
      } else {
        replyText = `${attachmentPrefix}收到「${mergedText.slice(0, 60)}」啦~ 我在当前独立会话里听着呢，有需要查资料、听语音或排创作随时喊我。`;
      }

      return {
        turnId,
        status: 'completed',
        replyText,
        voiceShortLine: wantsVoice || replyText.length <= 45 ? replyText.slice(0, 40) : undefined,
        stickerId: input.allowedCapabilities.imagePicker ? 'stk_happy_star' : undefined,
      };
    } finally {
      this.activeTurns.delete(turnId);
      this.cancelledTurns.delete(turnId);
    }
  }
}

/** 预置三种典型宿主驱动，直观呈现多宿主能力矩阵与自动降级 */
export function createBuiltinDrivers(): Map<string, SimulatedHostDriver> {
  const dshDriver = new SimulatedHostDriver({
    driverId: 'dsh-desktop',
    hostType: 'dsh',
    displayName: 'DeepSeek Harness (DSH)',
    runtimeKind: 'persistent',
    supportsIntermediateSteps: true,
    supportsNativeCancel: true,
    supportsNativeMultimodal: true,
    toolExecutionMode: 'host-mcp',
    notes: '全能力常驻宿主：支持多步骤先发过渡句、原生取消、原生多模态与 MCP 受限工具集。',
  });

  const codexDriver = new SimulatedHostDriver({
    driverId: 'codex-app-server',
    hostType: 'codex',
    displayName: 'Codex App Server',
    runtimeKind: 'persistent',
    supportsIntermediateSteps: true,
    supportsNativeCancel: true,
    supportsNativeMultimodal: false,
    toolExecutionMode: 'host-mcp',
    notes: '常驻 stdio JSON-RPC 宿主：独立 thread/start 与 thread/resume，图片/语音由桥侧前置理解后送入。',
  });

  const cliDriver = new SimulatedHostDriver({
    driverId: 'generic-cli',
    hostType: 'cli-generic',
    displayName: '通用 CLI 宿主（如轻量本地 Agent）',
    runtimeKind: 'ephemeral-cli',
    supportsIntermediateSteps: false,
    supportsNativeCancel: false,
    supportsNativeMultimodal: false,
    toolExecutionMode: 'bridge-structured',
    notes: '按轮拉起型宿主：不支持中间过程事件与原生中断，桥自动降级为完整后回复与桥侧结构化工具执行。',
  });

  return new Map([
    [dshDriver.id, dshDriver],
    [codexDriver.id, codexDriver],
    [cliDriver.id, cliDriver],
  ]);
}
