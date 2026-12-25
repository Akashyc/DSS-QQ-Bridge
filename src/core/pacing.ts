import type { IncomingMessageEvent, WaitMode } from '../types/protocol.js';

interface SpeakerIntervalState {
  lastTimestamp: number;
  intervalsMs: number[];
}

export interface PacingDecision {
  waitMs: number;
  reason: string;
  isIncompleteHint: boolean;
}

/**
 * 自适应语速与连发合并计算器
 * - 跟随语速（adaptive）：记录同一会话同一发言人最近 12 次连发间隔，超过 30 分钟无输入自动重置
 * - 未说完延长：检测到半截话、引子、逗号/省略号结尾或无说明转发时，延长等待但不超过整轮上限
 * - 固定等待 / 立即提交：按配置直接计算
 */
export class AdaptivePacingEngine {
  private readonly speakerStats = new Map<string, SpeakerIntervalState>();
  private readonly resetAfterMs = 30 * 60 * 1000;

  /** 判断消息是否像是“话没说完的引子” */
  static looksIncomplete(text: string): boolean {
    const trimmed = text.trim();
    if (!trimmed) return true;
    if (/[，,、；;：:…~～—-]$/.test(trimmed)) return true;
    if (/^(等等|等一下|那个|对了|顺便|还有|我想问|帮我看看)$/.test(trimmed)) return true;
    if (trimmed.length <= 4 && !/[？?！!。]$/.test(trimmed)) return true;
    return false;
  }

  recordMessage(sessionId: string, senderId: string, timestamp: number): void {
    const key = `${sessionId}::${senderId}`;
    const prev = this.speakerStats.get(key);
    if (!prev || timestamp - prev.lastTimestamp > this.resetAfterMs) {
      this.speakerStats.set(key, { lastTimestamp: timestamp, intervalsMs: [] });
      return;
    }

    const gap = timestamp - prev.lastTimestamp;
    prev.lastTimestamp = timestamp;
    // 只收集合理范围内的连发间隔（0.3s ~ 20s）
    if (gap >= 300 && gap <= 20_000) {
      prev.intervalsMs.push(gap);
      if (prev.intervalsMs.length > 12) {
        prev.intervalsMs.shift();
      }
    }
  }

  computeWait(params: {
    sessionId: string;
    event: IncomingMessageEvent;
    waitMode: WaitMode;
    baseWaitSec: number;
    incompleteExtraWaitSec: number;
    maxMergeWaitSec: number;
    firstMessageTimestamp: number;
    scaleForDemo?: number; // Demo 加速系数（默认 1，测试可缩小）
  }): PacingDecision {
    const scale = params.scaleForDemo ?? 1;
    if (params.waitMode === 'immediate') {
      return { waitMs: 0, reason: '立即提交模式', isIncompleteHint: false };
    }

    // 语音/图片消息本身就是完整表达，不当作“话未说完的空文本”额外延长等待
    const incomplete = params.event.mediaType ? false : AdaptivePacingEngine.looksIncomplete(params.event.text);
    const baseMs = Math.max(500, params.baseWaitSec * 1000);
    const extraMs = Math.max(baseMs, params.incompleteExtraWaitSec * 1000);
    const maxMs = Math.max(baseMs, params.maxMergeWaitSec * 1000);

    let targetMs = baseMs;
    let reason = `固定等待 ${params.baseWaitSec}s`;

    if (params.waitMode === 'adaptive') {
      const key = `${params.sessionId}::${params.event.senderId}`;
      const stat = this.speakerStats.get(key);
      if (stat && stat.intervalsMs.length >= 3) {
        const avg = stat.intervalsMs.reduce((a, b) => a + b, 0) / stat.intervalsMs.length;
        // 在基础停顿与平均连发间隔*1.8 之间平滑融合
        targetMs = Math.round(Math.min(extraMs, Math.max(1200, avg * 1.8 * 0.6 + baseMs * 0.4)));
        reason = `跟随语速（已学习 ${stat.intervalsMs.length} 次连发，均值 ${(avg / 1000).toFixed(1)}s → 等待 ${(targetMs / 1000).toFixed(1)}s）`;
      } else {
        reason = `跟随语速（样本不足，采用基础停顿 ${params.baseWaitSec}s）`;
      }
    }

    if (incomplete && targetMs < extraMs) {
      targetMs = extraMs;
      reason = `${reason}；识别到话未说完，延长至 ${(extraMs / 1000).toFixed(1)}s`;
    }

    const elapsed = Math.max(0, Date.now() - params.firstMessageTimestamp);
    const remainingBudget = Math.max(0, maxMs - elapsed);
    const finalMs = Math.min(targetMs, remainingBudget);

    return {
      waitMs: Math.round(finalMs * scale),
      reason: finalMs < targetMs ? `${reason}（触及整轮合并上限 ${params.maxMergeWaitSec}s）` : reason,
      isIncompleteHint: incomplete,
    };
  }
}
