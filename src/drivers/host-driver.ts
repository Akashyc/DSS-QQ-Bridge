import type {
  HostCapabilityManifest,
  HostMigrationDiff,
  HostProbeResult,
  HostTurnInput,
  HostTurnResult,
} from '../types/protocol.js';

/**
 * 宿主驱动协议（Host Driver）
 * 任何宿主只需实现以下 5 个最小接口即可接入 DSS-QQ-Bridge：
 * 1. probe()            - 健康与登录核验 + 返回能力声明矩阵
 * 2. ensureSession()    - 会话绑定与隔离（创建/恢复 QQ 专用会话）
 * 3. runTurn() / cancelTurn() - 单轮对话执行与在途中断
 * 4. buildContextHint() - 人格与群隔离边界注入
 * 5. describeTools()    - 工具执行归属声明
 */
export interface HostRemoteWorkspaceSummary {
  workspaceId: string;
  title: string;
  path: string;
  sessionIds: string[];
}

export interface HostRemoteSessionSummary {
  hostSessionId: string;
  title: string;
  workspaceId?: string;
  workspaceTitle?: string;
  updatedAt?: number;
  cwd?: string;
}

export interface HostDriver {
  readonly id: string;
  readonly capabilities: HostCapabilityManifest;

  probe(agentName: string, soulId: string | null): Promise<HostProbeResult>;
  ensureSession(sessionKey: string, soulId: string | null, cwd?: string, workspaceId?: string, title?: string): Promise<{ hostSessionId: string; isolated: boolean }>;
  listHostWorkspaces?(): Promise<HostRemoteWorkspaceSummary[]>;
  listHostSessions?(): Promise<HostRemoteSessionSummary[]>;
  createHostSession?(title?: string, cwd?: string, workspaceId?: string): Promise<{ hostSessionId: string; title?: string }>;
  getBoundSessionId?(sessionKey: string): string | null;
  setBoundSessionId?(sessionKey: string, hostSessionId: string | null): void;
  runTurn(input: HostTurnInput): Promise<HostTurnResult>;
  cancelTurn(turnId: string): Promise<boolean>;
  cancelSessionTurn?(sessionKey: string): Promise<boolean>;
  buildContextHint(channelType: 'private' | 'group', soulId: string | null): string;
  describeTools(): { mode: 'host-mcp' | 'bridge-structured'; exposedTools: string[] };
}

/**
 * 换绑核对向导：自动对比新旧宿主能力声明矩阵，生成可视化迁移差异报告
 */
export function computeHostMigrationDiff(
  from: HostCapabilityManifest,
  to: HostCapabilityManifest,
  sessionCount: number,
): HostMigrationDiff {
  const degradedFeatures: Array<{ feature: string; reason: string }> = [];
  const unlockedFeatures: Array<{ feature: string; note: string }> = [];

  if (from.supportsIntermediateSteps && !to.supportsIntermediateSteps) {
    degradedFeatures.push({
      feature: '多步骤回复（先发过渡句）',
      reason: `新宿主「${to.displayName}」不支持中间过程事件，将自动降级为完整后回复`,
    });
  } else if (!from.supportsIntermediateSteps && to.supportsIntermediateSteps) {
    unlockedFeatures.push({
      feature: '多步骤回复（先发过渡句）',
      note: `新宿主「${to.displayName}」支持流式工具步骤事件，可开启先搭话再干活`,
    });
  }

  if (from.supportsNativeCancel && !to.supportsNativeCancel) {
    degradedFeatures.push({
      feature: '在途原生中断',
      reason: `新宿主「${to.displayName}」不支持原生取消，急停或叫停时由桥侧丢弃结果`,
    });
  } else if (!from.supportsNativeCancel && to.supportsNativeCancel) {
    unlockedFeatures.push({
      feature: '在途原生中断',
      note: `急停或叫停时可直接向「${to.displayName}」发送中断信号节省 Token`,
    });
  }

  if (from.supportsNativeMultimodal && !to.supportsNativeMultimodal) {
    degradedFeatures.push({
      feature: '宿主原生多模态输入',
      reason: `新宿主为纯文本输入，图片/语音将自动回退至桥侧前置转写与识图`,
    });
  } else if (!from.supportsNativeMultimodal && to.supportsNativeMultimodal) {
    unlockedFeatures.push({
      feature: '宿主原生多模态输入',
      note: `获准的群聊图片可直接送入新宿主理解`,
    });
  }

  if (from.toolExecutionMode !== to.toolExecutionMode) {
    const note =
      to.toolExecutionMode === 'host-mcp'
        ? '工具调用切换为「宿主 MCP 受限工具集」模式'
        : '工具调用切换为「宿主输出结构化意图 + 桥侧核验代执行」模式';
    unlockedFeatures.push({ feature: '工具执行归属变更', note });
  }

  return {
    fromDriver: from,
    toDriver: to,
    preservedSessionsCount: sessionCount,
    degradedFeatures,
    unlockedFeatures,
    requiresReconfirm: [
      '确认旧宿主已停止收发（原会话历史与待发任务不自动转交）',
      '核实新宿主目标 Agent 与可选 Soul 的可用性',
      '复核本人身份绑定与高权限创作工具授权（生图/视频）',
    ],
  };
}
