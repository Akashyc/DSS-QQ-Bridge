import type { RuleSimulationInput, RuleSimulationResult, RuleSimulationRound, SessionConfig, ResolvedSessionPreferences } from '../types/protocol.js';
import { detectCreativeDelegationIntent } from '../adapters/qq-faces.js';

export const stopPosting = /别发了|停停停|不要发了|取消投递|别发这个|停止投递/;
export const cancelGeneration = /^(?:请|帮我)?(?:停止生成|取消生成|别画了|别做了)(?:[，。！! ]|$)/;
export const videoRequest = /视频|短片/;

/** 只采信明确的话题标识或本人配置的关注词。不用昵称推断成员身份。 */
export function topicKey(text: string, prefs: ResolvedSessionPreferences): string {
  const tag = text.match(/#([^#\r\n]{1,48})#/u)?.[1]?.trim();
  const plain = text.toLowerCase();
  return tag?.toLowerCase() ||
    prefs.naturalTopics.effectiveValue.map(t => t.trim().toLowerCase()).find(t => t && plain.includes(t)) || '';
}

interface Target {
  session: SessionConfig;
  name: string;
  prefs: ResolvedSessionPreferences;
  plainMessages: boolean;
}

/** 虚构预演。仅接收会话配置和单轮试算函数，绝不读取真实消息、任务和在途回合。 */
export function rehearseConversation(
  targets: Target[], steps: RuleSimulationInput[], evaluate: (input: RuleSimulationInput) => RuleSimulationResult,
): RuleSimulationRound[] {
  const state = targets.map(() => ({
    follows: new Map<string, { until: number; left: number }>(),
    received: new Set<number>(),
    waiting: new Map<number, { author: string; video: boolean; paused: boolean }>(),
    rate: new Map<string, number[]>(),
  }));
  let now = 0;
  return steps.slice(0, 40).map((step, i) => {
    now += Math.max(0, Math.min(86400, Number(step.elapsedSec) || 0));
    const results = targets.map(({ session, name, prefs, plainMessages }, index) => {
      const local = state[index];
      const id = session.sessionId;
      const actor = step.senderRole + ':' + (step.senderKey || '1');
      const key = JSON.stringify([actor, topicKey(step.text, prefs)]);
      const follow = local.follows.get(key);
      const inWindow = !!follow && follow.until > now && follow.left > 0;
      const quoted = step.quoteStep ? local.received.has(step.quoteStep) : step.hasSameGroupQuote;
      const addressed = !step.targetSessionId || step.targetSessionId === id;
      const input = {
        ...step, sessionId: id, hasSameGroupQuote: quoted, onlyAtEvents: step.onlyAtEvents ?? !plainMessages,
        mentionsBot: addressed && step.mentionsBot, repliesToBot: addressed && step.repliesToBot,
        mentionsOtherUser: !!step.mentionsOtherUser || !addressed,
        inFollowUpWindow: addressed && !step.quoteStep && (inWindow || (i === 0 && step.inFollowUpWindow)),
      };
      const result = evaluate(input);
      const decision = result.bridgeDecision;
      if (decision.tag !== '接入端不上报') local.received.add(i + 1);
      if (step.quoteStep && !quoted && decision.tag !== '接入端不上报') {
        result.bridgeDecision = { allowed: false, tag: '引用未核实', reason: '此账号未收到指定行，无法确认原会话' };
        result.hostPayloadPreview = '不调用宿主';
        result.taskAndDeliveryPreview = '保留原任务，未发起或撤销作品';
      } else if (decision.allowed && decision.tag === '本人叫停投递') {
        const matches = [...local.waiting].filter(([n, job]) => job.author === actor &&
          (!step.quoteStep || n === step.quoteStep) &&
          (videoRequest.test(step.text) ? job.video : !/画|图/.test(step.text) || !job.video));
        if (matches.length > 1) {
          for (const [, job] of matches) job.paused = true;
          result.taskAndDeliveryPreview = '暂停 ' + matches.length + ' 件候选，请引用具体请求。';
        } else if (matches.length) {
          local.waiting.delete(matches[0][0]);
          result.taskAndDeliveryPreview = '已撤销第 ' + matches[0][0] + ' 轮的投递。' +
            (cancelGeneration.test(step.text) ? '提交后仅可请求取消，须等生成端确认。' : '保留作品。');
        } else result.taskAndDeliveryPreview = '未找到本人的匹配任务，无变化';
      } else if (decision.allowed) {
        const recent = (local.rate.get(actor) ?? []).filter(t => now - t < 60);
        const limit = prefs.rateLimitPerMinute.effectiveValue;
        if (limit > 0 && recent.length >= limit) {
          result.bridgeDecision = { allowed: false, tag: '限频拦截', reason: '已达到本成员每分钟轮次上限' };
          result.hostPayloadPreview = '不调用宿主';
          result.taskAndDeliveryPreview = '无变化';
        } else {
          local.rate.set(actor, [...recent, now]);
          if (decision.reason.includes('跟聊窗口') && follow) follow.left--;
          else local.follows.set(key, { until: now + prefs.followUpWindowSec.effectiveValue, left: prefs.followUpMaxTurns.effectiveValue });
          if (step.senderRole === 'owner' && detectCreativeDelegationIntent(step.text) &&
              (videoRequest.test(step.text) ? prefs.videoGenEnabled : prefs.imageGenEnabled).effectiveValue) {
            local.waiting.set(i + 1, { author: actor, video: videoRequest.test(step.text), paused: false });
          }
        }
      }
      return { sessionId: id, botName: name, ...result };
    });
    const replies = results.filter(r => r.bridgeDecision.allowed && r.bridgeDecision.tag !== '本人叫停投递');
    return { step: i + 1, results, conflict: replies.length > 1 ?
      replies.map(r => r.botName).join('、') + ' 都可能接话，请区分唤醒词或只 @ 目标机器人。' : '' };
  });
}
