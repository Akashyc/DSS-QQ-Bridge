import crypto from 'node:crypto';
import type { ChannelType, CreativeTask, CreativeTaskType } from '../types/protocol.js';

export interface TaskDeliveryCallback {
  (task: CreativeTask): Promise<{ allowed: boolean; reason?: string }>;
}

/**
 * 创作任务队列与投递撤销管理器
 * - 首版重任务（生图/视频）串行排队，释放聊天会话不阻塞陪伴聊天
 * - 创作进度（queued/running/completed）与投递状态（pending/cancelled/delivered）彻底分离
 * - 支持「本人叫停」：单件直接撤销投递；多件匹配时先全部暂停为 paused-ambiguous 供确认
 */
export class CreativeTaskManager {
  private readonly tasks: CreativeTask[] = [];
  private isProcessing = false;
  private readonly taskRunDurationMs: number;
  private readonly onUpdate: (task: CreativeTask) => void;
  private readonly onReadyToDeliver: TaskDeliveryCallback;

  constructor(options: {
    taskRunDurationMs?: number;
    onUpdate: (task: CreativeTask) => void;
    onReadyToDeliver: TaskDeliveryCallback;
  }) {
    this.taskRunDurationMs = options.taskRunDurationMs ?? 3800;
    this.onUpdate = options.onUpdate;
    this.onReadyToDeliver = options.onReadyToDeliver;
  }

  listTasks(): CreativeTask[] {
    return [...this.tasks].reverse();
  }

  /** 真实任务由原会话 Agent 派发和取件，绝不进入测试计时器。 */
  registerDelegated(source: Pick<CreativeTask, 'accountId' | 'sessionId' | 'channelType' | 'channelId' |
    'initiatorId' | 'type' | 'sourceEventIds' | 'replyToEventId' | 'quoteEventId'>): CreativeTask {
    const now = Date.now();
    const task: CreativeTask = {
      ...source, taskId: 'job_' + crypto.randomUUID(), origin: 'delegated', prompt: '',
      progress: 'queued', deliveryStatus: 'pending', createdAt: now, updatedAt: now,
    };
    this.tasks.push(task);
    this.onUpdate(task);
    return task;
  }

  get(taskId: string): CreativeTask | undefined {
    return this.tasks.find(t => t.taskId === taskId);
  }

  /** 提交给宿主不代表工坊已经接单、开工或完成。 */
  submit(task: CreativeTask): boolean {
    if (task.progress !== 'queued' || task.deliveryStatus !== 'pending') return false;
    task.progress = 'submitted';
    this.changed(task);
    return true;
  }

  changed(task: CreativeTask): void {
    task.updatedAt = Date.now();
    this.onUpdate(task);
  }

  resume(task: CreativeTask): boolean {
    if (task.deliveryStatus !== 'paused-ambiguous') return false;
    task.deliveryStatus = 'pending';
    task.cancelReason = undefined;
    this.changed(task);
    if (task.origin === 'simulation') {
      if (task.progress === 'completed') void this.finishSimulation(task);
      else void this.pumpQueue();
    }
    return true;
  }

  restore(task: Omit<CreativeTask, 'prompt' | 'outputSummary'>): void {
    const restored: CreativeTask = { ...task, prompt: '' };
    if (restored.deliveryStatus === 'sending') restored.deliveryStatus = 'unknown';
    if (restored.deliveryStatus === 'pending' || restored.deliveryStatus === 'paused-ambiguous') {
      restored.deliveryStatus = 'cancelled';
      if (restored.progress === 'queued') restored.progress = 'cancelled';
      restored.cancelReason = '桥已重启，旧许可失效，未重新提交或投递';
    }
    this.tasks.push(restored);
  }

  /** 发送权与叫停共用任务状态。调用方须在第一次 await 前完成最后核验和登记。 */
  claim(task: CreativeTask, hasArtwork: boolean): boolean {
    if (task.origin !== 'delegated' || task.deliveryStatus !== 'pending' || task.progress === 'queued') return false;
    task.deliveryStatus = 'sending';
    task.progress = hasArtwork ? 'completed' : 'failed';
    task.updatedAt = Date.now();
    return true;
  }

  finish(task: CreativeTask, status: 'accepted' | 'failed' | 'unknown', messageId?: string): void {
    if (task.deliveryStatus !== 'sending' && task.deliveryStatus !== 'unknown') return;
    task.deliveryStatus = status;
    task.messageId = messageId;
    task.updatedAt = Date.now();
    this.onUpdate(task);
  }

  enqueue(params: {
    accountId: string;
    sessionId: string;
    channelType: ChannelType;
    channelId: string;
    initiatorId: string;
    type: CreativeTaskType;
    prompt: string;
    replyToEventId?: string;
  }): CreativeTask {
    const now = Date.now();
    const task: CreativeTask = {
      taskId: `job_${crypto.randomBytes(3).toString('hex')}`,
      origin: 'simulation',
      sourceEventIds: params.replyToEventId ? [params.replyToEventId] : [],
      replyToEventId: params.replyToEventId,
      accountId: params.accountId,
      sessionId: params.sessionId,
      channelType: params.channelType,
      channelId: params.channelId,
      initiatorId: params.initiatorId,
      type: params.type,
      prompt: params.prompt,
      progress: 'queued',
      deliveryStatus: 'pending',
      createdAt: now,
      updatedAt: now,
    };
    this.tasks.push(task);
    this.onUpdate(task);
    void this.pumpQueue();
    return task;
  }

  /** 本机任务页手动停止单件投递 */
  cancelTaskById(taskId: string, reason = '本机任务页手动停止投递'): CreativeTask | null {
    const task = this.tasks.find((t) => t.taskId === taskId);
    if (!task) return null;
    if (task.deliveryStatus !== 'pending' && task.deliveryStatus !== 'paused-ambiguous') return task;
    task.deliveryStatus = 'cancelled';
    if (task.progress === 'queued') task.progress = 'cancelled';
    task.cancelReason = reason;
    task.updatedAt = Date.now();
    this.onUpdate(task);
    return task;
  }

  /** 本人在原会话口头叫停（如「刚才那个别发了」） */
  stopByOwnerInSession(params: {
    accountId: string;
    sessionId: string;
    initiatorId: string;
    typeHint?: CreativeTaskType;
    quoteEventId?: string;
  }): { outcome: 'none' | 'cancelled-one' | 'paused-multiple' | 'handed-off'; affected: CreativeTask[] } {
    const matching = this.tasks.filter(
      (t) =>
        t.accountId === params.accountId &&
        t.sessionId === params.sessionId &&
        t.initiatorId === params.initiatorId &&
        (!params.typeHint || t.type === params.typeHint) &&
        (!params.quoteEventId || t.replyToEventId === params.quoteEventId || t.quoteEventId === params.quoteEventId),
    );
    const candidates = matching.filter(t => t.deliveryStatus === 'pending' || t.deliveryStatus === 'paused-ambiguous');

    if (candidates.length === 0) {
      const latest = matching.at(-1);
      if (latest && ['sending', 'accepted', 'unknown', 'failed'].includes(latest.deliveryStatus)) {
        return { outcome: 'handed-off', affected: [latest] };
      }
      return { outcome: 'none', affected: [] };
    }

    if (candidates.length === 1) {
      const target = candidates[0];
      this.cancelTaskById(target.taskId, '本人在原会话叫停投递');
      return { outcome: 'cancelled-one', affected: [target] };
    }

    // 多件候选：先暂停投递，等待本人确认具体哪一件
    for (const c of candidates) {
      c.deliveryStatus = 'paused-ambiguous';
      c.cancelReason = '同会话存在多件待发作品，已暂停投递等待确认';
      c.updatedAt = Date.now();
      this.onUpdate(c);
    }
    return { outcome: 'paused-multiple', affected: candidates };
  }

  /** 急停或撤权时作废指定范围待发任务 */
  invalidatePending(filter: (t: CreativeTask) => boolean, reason: string): number {
    let count = 0;
    for (const t of this.tasks) {
      if ((t.deliveryStatus === 'pending' || t.deliveryStatus === 'paused-ambiguous') && filter(t)) {
        this.cancelTaskById(t.taskId, reason);
        count++;
      }
    }
    return count;
  }

  private async finishSimulation(task: CreativeTask) {
    if (task.deliveryStatus !== 'pending') return;
    const check = await this.onReadyToDeliver(task);
    if (task.deliveryStatus !== 'pending') return;
    if (check.allowed) task.deliveryStatus = 'simulated';
    else {
      task.deliveryStatus = 'cancelled';
      task.cancelReason = check.reason || '投递前复核未通过';
    }
    this.changed(task);
  }

  private async pumpQueue(): Promise<void> {
    if (this.isProcessing) return;
    this.isProcessing = true;
    try {
      while (true) {
        const next = this.tasks.find((t) => t.origin === 'simulation' && t.progress === 'queued' && t.deliveryStatus === 'pending');
        if (!next) break;

        next.progress = 'running';
        next.updatedAt = Date.now();
        this.onUpdate(next);

        await new Promise((r) => setTimeout(r, this.taskRunDurationMs));

        if ((next as CreativeTask).progress === 'cancelled') continue;
        next.progress = 'completed';
        next.outputSummary =
          next.type === 'video-gen'
            ? `已生成 4s 高清短片（ComfyUI 本地输出 #${next.taskId}）`
            : `已生成 1024x1024 插画（ComfyUI 本地输出 #${next.taskId}）`;
        next.updatedAt = Date.now();
        this.onUpdate(next);

        // 投递前最后一次核验：若已被取消或暂停，作品留在本机，绝不投递到 QQ
        await this.finishSimulation(next);
      }
    } finally {
      this.isProcessing = false;
    }
  }
}
