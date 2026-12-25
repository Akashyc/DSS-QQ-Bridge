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

  enqueue(params: {
    accountId: string;
    sessionId: string;
    channelType: ChannelType;
    channelId: string;
    initiatorId: string;
    type: CreativeTaskType;
    prompt: string;
  }): CreativeTask {
    const now = Date.now();
    const task: CreativeTask = {
      taskId: `job_${crypto.randomBytes(3).toString('hex')}`,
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
    if (task.deliveryStatus === 'delivered') return task;
    task.deliveryStatus = 'cancelled';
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
  }): { outcome: 'none' | 'cancelled-one' | 'paused-multiple'; affected: CreativeTask[] } {
    const candidates = this.tasks.filter(
      (t) =>
        t.accountId === params.accountId &&
        t.sessionId === params.sessionId &&
        t.initiatorId === params.initiatorId &&
        (t.deliveryStatus === 'pending' || t.deliveryStatus === 'paused-ambiguous') &&
        (!params.typeHint || t.type === params.typeHint),
    );

    if (candidates.length === 0) {
      return { outcome: 'none', affected: [] };
    }

    if (candidates.length === 1) {
      const target = candidates[0];
      target.deliveryStatus = 'cancelled';
      target.cancelReason = '本人在原会话叫停投递';
      target.updatedAt = Date.now();
      this.onUpdate(target);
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
        t.deliveryStatus = 'cancelled';
        t.cancelReason = reason;
        t.updatedAt = Date.now();
        this.onUpdate(t);
        count++;
      }
    }
    return count;
  }

  private async pumpQueue(): Promise<void> {
    if (this.isProcessing) return;
    this.isProcessing = true;
    try {
      while (true) {
        const next = this.tasks.find((t) => t.progress === 'queued');
        if (!next) break;

        // 若排队阶段已被取消，直接标记完成/移出执行
        if (next.deliveryStatus === 'cancelled') {
          next.progress = 'completed';
          next.outputSummary = '排队阶段已撤销，未提交工作流';
          next.updatedAt = Date.now();
          this.onUpdate(next);
          continue;
        }

        next.progress = 'running';
        next.updatedAt = Date.now();
        this.onUpdate(next);

        await new Promise((r) => setTimeout(r, this.taskRunDurationMs));

        next.progress = 'completed';
        next.outputSummary =
          next.type === 'video-gen'
            ? `已生成 4s 高清短片（ComfyUI 本地输出 #${next.taskId}）`
            : `已生成 1024x1024 插画（ComfyUI 本地输出 #${next.taskId}）`;
        next.updatedAt = Date.now();
        this.onUpdate(next);

        // 投递前最后一次核验：若已被取消或暂停，作品留在本机，绝不投递到 QQ
        if (next.deliveryStatus === 'pending') {
          const check = await this.onReadyToDeliver(next);
          if (check.allowed && next.deliveryStatus === 'pending') {
            next.deliveryStatus = 'delivered';
          } else if (next.deliveryStatus === 'pending') {
            next.deliveryStatus = 'cancelled';
            next.cancelReason = check.reason || '投递前复核未通过';
          }
          next.updatedAt = Date.now();
          this.onUpdate(next);
        }
      }
    } finally {
      this.isProcessing = false;
    }
  }
}
