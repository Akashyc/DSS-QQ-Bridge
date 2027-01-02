import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const source = fs.readFileSync(fileURLToPath(new URL('./index.js', import.meta.url)), 'utf8');

test('connector advertises prose deltas and keeps progress separate', () => {
  assert.match(source, /supportsProseDelta:\s*true/);
  assert.match(source, /writeSse\(\{ type: 'delta', delta \}/);
  assert.match(source, /writeSse\(\{ type: 'reset' \}/);
  assert.match(source, /writeSse\(\{ type: 'step', seq: ev\?\.seq, text: stepText \}/);
  assert.match(source, /const hasToolCall = .*part\?\.type === 'tool-call'/);
  assert.match(source, /replies\.add\(ev\.seq\);\s*\/\/[^\n]*\n\s*sendStep\(ev\);/);
  assert.match(source, /replyText: remaining/);
});

test('connector uses current DSH model/workspace services and stops on failed selection', () => {
  assert.ok(source.includes("getService(ctx, 'modelController')"));
  assert.ok(source.includes('await modelController.catalog()'));
  assert.ok(source.includes("getService(ctx, 'workspaceController')"));
  assert.ok(source.includes('await wsCtrl.create({ path: targetPath })'));
  assert.ok(source.includes('await controller.selectModel({ sessionId, provider:'));
  assert.equal((source.match(/await controller\.selectModel/g) ?? []).length, 3);
  assert.ok(source.includes('已停止创建会话'));
});

test('connector supports Jinglan-style qq-bridge followup cards and silent context inject', () => {
  assert.match(source, /supportsNoticePush:\s*true/);
  assert.match(source, /supportsContextInject:\s*true/);
  assert.ok(source.includes("source: { kind: 'qq-bridge', rpcId:"));
  assert.ok(source.includes("source: { kind: 'qq-bridge-context' }"));
  assert.ok(source.includes('agent.followup('));
  assert.ok(source.includes('agent.inject('));
  assert.ok(source.includes("data.source?.kind === 'qq-bridge'"));
});

test('connector resolves workspaceId from cwd when creating sessions', () => {
  assert.ok(source.includes('let resolvedWorkspaceId = workspaceId;'));
  assert.ok(source.includes('readWorkspaces(ctx).find((w) => normPath(w.path) === targetCwd)'));
  assert.ok(source.includes('resolvedWorkspaceId ? { workspaceId: resolvedWorkspaceId } : { cwd: body.cwd || process.cwd() }'));
});

test('connector provides zero-dep buildUserMessage fallback and agentsReady health status', () => {
  assert.ok(source.includes('function buildUserMessage(input)'));
  assert.ok(source.includes('let createUserMessage = buildUserMessage;'));
  assert.ok(source.includes("agentsReady: Boolean(getService(ctx, 'agents'))"));
  assert.ok(source.includes('lastPushStatus,'));
});

test('connector saves followup images via attachments service rather than raw base64 source blocks', () => {
  assert.ok(source.includes('async function buildFollowupContent(ctx, text, images)'));
  assert.ok(source.includes("getService(ctx, 'attachments')"));
  assert.ok(source.includes('await store.saveImage('));
  assert.ok(source.includes("blocks.push({ type: 'image', attachment: ref })"));
});
