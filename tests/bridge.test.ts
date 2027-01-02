import test from 'node:test';
import { crc32, deflateSync } from 'node:zlib';
import { createHash } from 'node:crypto';
import { join, dirname } from 'node:path';
import { prepareMedia } from '../src/core/media-delivery.js';
import assert from 'node:assert/strict';
import { DSSQQBridgeEngine } from '../src/core/bridge-engine.js';
import { formatIncomingQQFace, parseTextWithQQFaces } from '../src/adapters/qq-faces.js';
import { splitTextSemantically } from '../src/core/text-splitter.js';

function samplePicture() {
  const chunk = (id: string, bytes: Buffer) => {
    const out = Buffer.alloc(12 + bytes.length);
    out.writeUInt32BE(bytes.length);
    out.write(id, 4);
    bytes.copy(out, 8);
    out.writeUInt32BE(crc32(out.subarray(4, -4)), out.length - 4);
    return out;
  };
  return Buffer.concat([Buffer.from('89504e470d0a1a0a', 'hex'), chunk('IHDR', Buffer.from('00000001000000010802000000', 'hex')),
    chunk('tEXt', Buffer.from('parameters\0private display C:/private/chosen.png')),
    chunk('IDAT', deflateSync(Buffer.from([0, 70, 80, 90]))), chunk('IEND', Buffer.alloc(0))]);
}

function sampleVoice() {
  const header = Buffer.from('524946460000000057415645666d74201000000001000100803e0000007d000002001000', 'hex');
  const source = Buffer.concat([header, Buffer.from('LIST\x08\x00\x00\x00private!data\x40\x01\x00\x00', 'binary'), Buffer.alloc(320)]);
  source.writeUInt32LE(source.length - 8, 4);
  return source;
}

function delay(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/** 仅监听回环地址，用实际 OneBot 编解码和 echo 关联验证交付。 */
async function loopbackGateway() {
  const { WebSocketServer } = await import('ws');
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  await new Promise<void>(resolve => server.once('listening', resolve));
  const port = (server.address() as { port: number }).port;
  const sent: Record<string, unknown>[] = [];
  const queries: string[] = [];
  const responses: Array<'failed' | 'missing' | 'partial' | 'wait' | 'lost'> = [];
  let release: (() => void) | undefined;
  server.on('connection', ws => {
    ws.on('message', raw => {
      const { action, params, echo } = JSON.parse(raw.toString());
      const reply = (data: unknown) => ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo, data }));
      if (action === 'get_login_info') return reply({ user_id: 300000001, nickname: '回环测试' });
      if (action === 'get_msg') {
        queries.push(String(params.message_id));
        return reply({ message_type: 'group', group_id: 10001, sender: { user_id: 300000001 }, message_id: params.message_id });
      }
      if (action !== 'send_group_msg' && action !== 'send_private_msg') return reply([]);
      sent.push(params);
      const next = responses.shift();
      const data = { message_id: sent.length + 500 };
      if (next === 'failed') return ws.send(JSON.stringify({ status: 'failed', retcode: 100, echo }));
      if (next === 'missing') return reply({});
      if (next === 'partial') return ws.send(JSON.stringify({ retcode: 0, echo, data }));
      if (next === 'wait') { release = () => reply(data); return; }
      if (next === 'lost') { ws.terminate(); return; }
      reply(data);
    });
  });
  return {
    sent, queries, responses, release: () => release?.(),
    async connect(engine: DSSQQBridgeEngine, accountId: string) {
      const result = await engine.connectExternalOneBot({ accountId, wsUrl: 'ws://127.0.0.1:' + port,
        expectedBotId: '300000001', mediaDeliveryMode: 'upload-base64', autoReconnect: false });
      assert.equal(result.ok, true);
    },
    close() { for (const ws of server.clients) ws.terminate(); server.close(); },
  };
}

test('默认运行态为空（绝不预置假账号、假会话、假表情或模拟驱动）', () => {
  const cleanEngine = new DSSQQBridgeEngine();
  const snap = cleanEngine.getSnapshot();
  assert.equal(snap.accounts.length, 0);
  assert.equal(snap.sessions.length, 0);
  assert.equal(snap.stickers.length, 0);
  assert.ok(snap.drivers.every((d) => !d.displayName.includes('模拟')));
});

test('三层配置继承 + 多宿主能力矩阵自动降级', () => {
  const engine = new DSSQQBridgeEngine({ pacingTimeScale: 0.01, enableTestFixtures: true });

  // 初始宿主为 DSH，支持多步骤回复
  let snap = engine.getSnapshot();
  let group = snap.sessions.find((s) => s.sessionId === 'bot_estrella_main:group:10001')!;
  assert.equal(group.resolved.multiStepReply.value, true);
  assert.equal(group.resolved.multiStepReply.source, 'template');
  assert.equal(group.resolved.multiStepReply.effectiveValue, true);

  // 换绑核对向导预览：DSH -> 通用 CLI
  const diff = engine.previewHostMigration('bot_estrella_main', 'generic-cli');
  assert.ok(diff);
  assert.ok(diff.degradedFeatures.some((f) => f.feature.includes('多步骤回复')));

  // 确认切换到通用 CLI 宿主后，多步骤回复保留原选择但自动降级为 false
  const switched = engine.switchAccountHostDriver('bot_estrella_main', 'generic-cli');
  assert.equal(switched.ok, true);

  snap = engine.getSnapshot();
  group = snap.sessions.find((s) => s.sessionId === 'bot_estrella_main:group:10001')!;
  assert.equal(group.resolved.multiStepReply.value, true);
  assert.equal(group.resolved.multiStepReply.effectiveValue, false);
  assert.ok(group.resolved.multiStepReply.degradedReason?.includes('不支持中间过程事件'));

  // 单会话例外覆盖与恢复跟随
  engine.updateSession('group:10001', { overrides: { waitMode: 'immediate' } });
  group = engine.getSnapshot().sessions.find((s) => s.sessionId === 'bot_estrella_main:group:10001')!;
  assert.equal(group.resolved.waitMode.source, 'session-override');
  assert.equal(group.resolved.waitMode.effectiveValue, 'immediate');

  engine.updateSession('group:10001', { clearOverrideKeys: ['waitMode'] });
  group = engine.getSnapshot().sessions.find((s) => s.sessionId === 'bot_estrella_main:group:10001')!;
  assert.equal(group.resolved.waitMode.source, 'account-default');
  assert.equal(group.resolved.waitMode.effectiveValue, 'adaptive');
});

test('5分钟一次性私聊绑定码 + 群内快捷申请与桌面批复', async () => {
  const engine = new DSSQQBridgeEngine({ pacingTimeScale: 0.01, enableTestFixtures: true });

  // 1. 生成一次性绑定码并用新账号私聊核验
  const challenge = engine.createOwnerBindChallenge('bot_estrella_main');
  const bindRes = await engine.ingestMessage({
    eventId: 'ev_bind_1',
    accountId: 'bot_estrella_main',
    adapterKind: 'sandbox',
    channelType: 'private',
    channelId: '777888',
    channelName: '新本人号',
    senderId: '777888',
    senderName: '新本人号',
    text: challenge.code,
    mentionsBot: false,
    repliesToBot: false,
    timestamp: Date.now(),
  });
  assert.equal(bindRes.tag, '本人绑定核验');
  assert.equal(engine.getSnapshot().accounts[0].ownerBindings.private, '777888');

  // 2. 已核实本人在未开放群发申请指令 -> 生成待批复卡片（不直接开放）
  const applyRes = await engine.ingestMessage({
    eventId: 'ev_apply_1',
    accountId: 'bot_estrella_main',
    adapterKind: 'sandbox',
    channelType: 'group',
    channelId: '20002',
    channelName: '未开放的新群',
    senderId: '777888',
    senderName: '新本人号',
    text: '/申请开放本群',
    mentionsBot: true,
    repliesToBot: false,
    timestamp: Date.now(),
  });
  assert.equal(applyRes.tag, '群放行申请');
  let snap = engine.getSnapshot();
  assert.equal(snap.sessions.find((s) => s.sessionId === 'bot_estrella_main:group:20002')!.open, false);
  assert.equal(snap.pendingApprovals.length, 1);

  // 3. 桌面一键批复后群正式开放
  const approved = engine.approveGroupRequest(snap.pendingApprovals[0].requestId, 'close-group');
  assert.equal(approved, true);
  snap = engine.getSnapshot();
  assert.equal(snap.sessions.find((s) => s.sessionId === 'bot_estrella_main:group:20002')!.open, true);
});

test('机器人降权 + 群友求画不排队 + 本人画图后叫停投递 + 全局急停', async () => {
  const engine = new DSSQQBridgeEngine({ pacingTimeScale: 0.01, taskRunDurationMs: 600, enableTestFixtures: true });

  // 1. 机器人账号非 @ 发言自动降权跳过
  const botRes = await engine.ingestMessage({
    eventId: 'ev_bot_1',
    accountId: 'bot_estrella_main',
    adapterKind: 'sandbox',
    channelType: 'group',
    channelId: '10001',
    channelName: '星空观测社',
    senderId: '999001',
    senderName: '报时机器人',
    senderIsBotHint: true,
    text: '整点报时',
    mentionsBot: false,
    repliesToBot: false,
    timestamp: Date.now(),
  });
  assert.equal(botRes.tag, '机器人降权');

  // 2. 群友要求画图：不排创作任务
  await engine.ingestMessage({
    eventId: 'ev_friend_draw',
    accountId: 'bot_estrella_main',
    adapterKind: 'sandbox',
    channelType: 'group',
    channelId: '10001',
    channelName: '星空观测社',
    senderId: '88001',
    senderName: '群友小林',
    text: '画一张星空图吧',
    mentionsBot: true,
    repliesToBot: false,
    timestamp: Date.now(),
  });
  assert.equal(engine.getSnapshot().tasks.length, 0);

  // 3. 本人引用同群文字画图 -> 排单，随后说「别发了」-> 立即撤销投递
  await engine.ingestMessage({
    eventId: 'ev_owner_draw',
    accountId: 'bot_estrella_main',
    adapterKind: 'sandbox',
    channelType: 'group',
    channelId: '10001',
    channelName: '星空观测社',
    senderId: '100000001',
    senderName: '阿尼姆斯',
    text: '照这段画一张星空图',
    mentionsBot: true,
    repliesToBot: false,
    quotedMessage: {
      messageId: 'q_1',
      senderId: '88001',
      senderName: '群友小林',
      text: '两个人坐在屋顶看流星',
      channelId: '10001',
    },
    timestamp: Date.now(),
  });
  assert.equal(engine.getSnapshot().tasks.length, 1);
  assert.equal(engine.getSnapshot().tasks[0].progress, 'running');

  const stopRes = await engine.ingestMessage({
    eventId: 'ev_owner_stop',
    accountId: 'bot_estrella_main',
    adapterKind: 'sandbox',
    channelType: 'group',
    channelId: '10001',
    channelName: '星空观测社',
    senderId: '100000001',
    senderName: '阿尼姆斯',
    text: '刚才那张别发了',
    mentionsBot: false,
    repliesToBot: false,
    timestamp: Date.now(),
  });
  assert.equal(stopRes.tag, '本人叫停投递');
  assert.equal(engine.getSnapshot().tasks[0].deliveryStatus, 'cancelled');

  // 4. 全局总开关（急停）立即拦截新消息
  engine.setGlobalEnabled(false);
  const blocked = await engine.ingestMessage({
    eventId: 'ev_after_stop',
    accountId: 'bot_estrella_main',
    adapterKind: 'sandbox',
    channelType: 'private',
    channelId: '100000001',
    channelName: '本人私聊',
    senderId: '100000001',
    senderName: '阿尼姆斯',
    text: '你好',
    mentionsBot: false,
    repliesToBot: false,
    timestamp: Date.now(),
  });
  assert.equal(blocked.tag, '已急停拦截');
});

test('宿主会话绑定/重置、多账号管理与三栏规则预览模拟器', async () => {
  const engine = new DSSQQBridgeEngine({ pacingTimeScale: 0.01, enableTestFixtures: true });

  // 1. 手动绑定指定宿主 Session ID 并验证状态
  const bound = await engine.bindHostSession('group:10001', 'session-custom-9988');
  assert.equal(bound.ok, true);
  assert.equal(bound.binding?.hostSessionId, 'session-custom-9988');
  assert.equal(bound.binding?.status, 'bound');

  // 2. 重置解绑
  const reset = engine.resetHostSession('group:10001');
  assert.ok(reset);
  assert.equal(reset.hostSessionId, null);
  assert.equal(reset.status, 'unbound');

  // 3. 多账号新增与删除
  const added = engine.addAccount({
    remark: '官方测试号',
    adapterKind: 'official-sdk',
    botSelfId: '102000123',
    botDisplayName: '星见',
    driverId: 'dsh-desktop-connector',
    agentName: 'Star-Agent',
    soulId: 'estrella',
  });
  assert.equal(engine.getSnapshot().accounts.length, 2);
  assert.equal(engine.removeAccount(added.accountId), true);
  assert.equal(engine.getSnapshot().accounts.length, 1);

  // 4. 三栏规则预览（群友求画 vs 本人求画 vs 仅上报 @ 时的不带 @ 叫停）
  const simFriend = engine.simulateRule({
    sessionId: 'group:10001',
    senderRole: 'friend',
    text: '照这段画一张星空图',
    mentionsBot: true,
    repliesToBot: false,
    inFollowUpWindow: false,
    hasSameGroupQuote: true,
  });
  assert.equal(simFriend.bridgeDecision.allowed, true);
  assert.ok(simFriend.taskAndDeliveryPreview.includes('仅本人'));

  const simOnlyAtStop = engine.simulateRule({
    sessionId: 'group:10001',
    senderRole: 'owner',
    text: '刚才那张别发了',
    mentionsBot: false,
    repliesToBot: false,
    inFollowUpWindow: false,
    hasSameGroupQuote: false,
    onlyAtEvents: true,
  });
  assert.equal(simOnlyAtStop.bridgeDecision.allowed, false);
  assert.ok(simOnlyAtStop.taskAndDeliveryPreview.includes('不会改变'));
});

test('本地回环协议验证：OneBot v11 同步好友群列表 + DSH Connector 拉取/创建/对话', async () => {
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  // 1. 临时本地模拟 DSH Connector HTTP 服务（零外部依赖）
  const dshServer = http.createServer(async (req, res) => {
    const url = req.url || '/';
    res.writeHead(200, { 'Content-Type': 'application/json' });
    if (url === '/health') return res.end(JSON.stringify({ ok: true, sessionControllerReady: true }));
    if (url === '/sessions' && req.method === 'GET') {
      return res.end(JSON.stringify({ ok: true, items: [{ hostSessionId: 'session-real-101', title: '日常聊天会话' }] }));
    }
    if (url === '/sessions' && req.method === 'POST') {
      return res.end(JSON.stringify({ ok: true, hostSessionId: 'session-real-new-202', title: 'QQ隔离会话' }));
    }
    if (url.endsWith('/turn')) {
      return res.end(JSON.stringify({ ok: true, replyText: '来自 DSH 原生会话的真实回复' }));
    }
    res.end(JSON.stringify({ ok: true }));
  });
  await new Promise<void>((r) => dshServer.listen(0, '127.0.0.1', r));
  const dshPort = (dshServer.address() as { port: number }).port;

  // 2. 临时本地模拟 OneBot v11 WS 服务（验证 get_login_info + get_friend_list + get_group_list）
  const obServer = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  await new Promise<void>((r) => obServer.once('listening', () => r()));
  const obPort = (obServer.address() as { port: number }).port;
  obServer.on('connection', (ws) => {
    ws.on('message', (raw) => {
      const msg = JSON.parse(raw.toString()) as { action: string; echo: string };
      if (msg.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { user_id: 300001, nickname: '真实测试机' } }));
      } else if (msg.action === 'get_friend_list') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: [{ user_id: 556677, nickname: '好友甲' }] }));
      } else if (msg.action === 'get_group_list') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: [{ group_id: 889900, group_name: '真实测试群' }] }));
      }
    });
  });

  try {
    const engine = new DSSQQBridgeEngine({ pacingTimeScale: 0.01, enableTestFixtures: true });

    // 切换至 DSH Desktop Connector 并验证真实拉取与创建会话
    engine.updateRealDriverConfig('dshConnector', { endpointUrl: `http://127.0.0.1:${dshPort}` });
    engine.switchAccountHostDriver('bot_estrella_main', 'dsh-desktop-connector');
    const probe = await engine.probeDriver('dsh-desktop-connector');
    assert.equal(probe.online, true);

    const listRes = await engine.listRemoteHostSessions('bot_estrella_main');
    assert.equal(listRes.ok, true);
    assert.equal(listRes.items[0].hostSessionId, 'session-real-101');

    const createdBind = await engine.bindHostSession('group:10001');
    assert.equal(createdBind.ok, true);
    assert.equal(createdBind.binding?.hostSessionId, 'session-real-new-202');

    // 验证 OneBot v11 连接并自动拉取真实好友与群（默认未开放）
    const obConn = await engine.connectExternalOneBot({
      accountId: 'bot_estrella_main',
      wsUrl: `ws://127.0.0.1:${obPort}`,
      expectedBotId: '300001',
      mediaDeliveryMode: 'upload-base64',
    });
    assert.equal(obConn.ok, true);
    assert.equal(obConn.syncedSessions, 2);
    const snap = engine.getSnapshot();
    const realGroup = snap.sessions.find((s) => s.sessionId === 'bot_estrella_main:group:889900');
    assert.ok(realGroup);
    assert.equal(realGroup.name, '真实测试群');
    assert.equal(realGroup.open, false);

    await engine.disconnectAccountAdapter('bot_estrella_main');
  } finally {
    obServer.close();
    dshServer.closeAllConnections?.();
    dshServer.close();
  }
});

test('QQ 系统表情双向转换（face 消息段）与私聊空昵称自动补全', async () => {
  // 1. QQ 表情文本 -> OneBot v11 face 消息段
  const segs = parseTextWithQQFaces('给你发个[表情: 狗头]和[表情：微笑]还有[face:264]！');
  assert.deepEqual(segs, [
    { type: 'text', data: { text: '给你发个' } },
    { type: 'face', data: { id: '179' } },
    { type: 'text', data: { text: '和' } },
    { type: 'face', data: { id: '14' } },
    { type: 'text', data: { text: '还有' } },
    { type: 'face', data: { id: '264' } },
    { type: 'text', data: { text: '！' } },
  ]);
  assert.equal(formatIncomingQQFace(179), '[QQ表情:狗头]');

  // 2. 私聊消息 sender.nickname 为空时自动通过 get_stranger_info 补全昵称并解析入站 face
  const { WebSocketServer } = await import('ws');
  const { OneBotV11Adapter } = await import('../src/adapters/onebot-v11.js');
  const obServer = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  await new Promise<void>((r) => obServer.once('listening', () => r()));
  const obPort = (obServer.address() as { port: number }).port;

  let clientWs: import('ws').WebSocket | null = null;
  const sentActions: Array<{ action: string; params: Record<string, unknown> }> = [];
  obServer.on('connection', (ws) => {
    clientWs = ws;
    ws.on('message', (raw) => {
      const msg = JSON.parse(raw.toString()) as { action: string; params: Record<string, unknown>; echo: string };
      sentActions.push({ action: msg.action, params: msg.params });
      if (msg.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { user_id: 300001, nickname: '机器人' } }));
      } else if (msg.action === 'get_stranger_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { user_id: 100000001, nickname: 'Yuu•Akashyc' } }));
      } else if (msg.action === 'send_private_msg') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { message_id: 9001 } }));
      }
    });
  });

  try {
    const adapter = new OneBotV11Adapter({
      accountId: 'acc_test',
      wsUrl: `ws://127.0.0.1:${obPort}`,
      expectedBotId: '300001',
      mediaDeliveryMode: 'upload-base64',
    });
    const received: Array<{ senderName: string; text: string }> = [];
    adapter.onIncoming((ev) => received.push({ senderName: ev.senderName, text: ev.text }));

    const conn = await adapter.connect();
    assert.equal(conn.ok, true);

    // 模拟 OneBot 发来一条 sender.nickname 为空的私聊 + face 表情
    clientWs!.send(
      JSON.stringify({
        post_type: 'message',
        message_type: 'private',
        user_id: 100000001,
        sender: {},
        message: [
          { type: 'text', data: { text: '看表情' } },
          { type: 'face', data: { id: '179' } },
        ],
        message_id: 7001,
        time: Math.floor(Date.now() / 1000),
      }),
    );
    await delay(80);
    assert.equal(received.length, 1);
    assert.equal(received[0].senderName, 'Yuu•Akashyc');
    assert.equal(received[0].text, '看表情[QQ表情:狗头]');

    // 发送包含 [表情:狗头] 的回复，核实发往 OneBot 的是真实 face 消息段
    const receipt = await adapter.sendMessage({
      accountId: 'acc_test',
      channelType: 'private',
      channelId: '100000001',
      text: '收到了[表情:狗头]',
    });
    assert.equal(receipt.accepted, true);
    const sendCall = sentActions.find((a) => a.action === 'send_private_msg');
    assert.ok(sendCall);
    assert.deepEqual(sendCall.params.message, [
      { type: 'text', data: { text: '收到了' } },
      { type: 'face', data: { id: '179' } },
    ]);

    await adapter.disconnect();
  } finally {
    obServer.close();
  }
});

test('入站 QQ 语音条不再为空消息（支持 fetch_ptt_text/get_record）+ Agent MCP 发语音条工具', async () => {
  const { WebSocketServer } = await import('ws');
  const obServer = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  await new Promise<void>((r) => obServer.once('listening', () => r()));
  const obPort = (obServer.address() as { port: number }).port;

  let clientWs: import('ws').WebSocket | null = null;
  const sentOutbound: Array<{ action: string; params: Record<string, unknown> }> = [];

  obServer.on('connection', (ws) => {
    clientWs = ws;
    ws.on('message', (raw) => {
      const msg = JSON.parse(raw.toString()) as { action: string; params: Record<string, unknown>; echo: string };
      if (msg.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { user_id: 300001, nickname: '测试机' } }));
      } else if (msg.action === 'get_friend_list') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: [{ user_id: 100000001, nickname: 'Yuu' }] }));
      } else if (msg.action === 'get_group_list') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: [] }));
      } else if (msg.action === 'fetch_ptt_text') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { text: '帮我发一条语音吧' } }));
      } else if (msg.action === 'get_record') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { file: 'C:/tmp/in.wav' } }));
      } else if (msg.action === 'send_private_msg') {
        sentOutbound.push({ action: msg.action, params: msg.params });
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { message_id: 9527 } }));
      }
    });
  });

  try {
    const engine = new DSSQQBridgeEngine({ pacingTimeScale: 0.01, enableTestFixtures: true });
    await engine.connectExternalOneBot({
      accountId: 'bot_estrella_main',
      wsUrl: `ws://127.0.0.1:${obPort}`,
      expectedBotId: '300001',
      mediaDeliveryMode: 'upload-base64',
    });
    engine.updateSession('private:100000001', { open: true, overrides: { waitMode: 'immediate' } });

    // 1. 模拟用户在 QQ 发送纯语音条（无 text 段）
    clientWs!.send(
      JSON.stringify({
        post_type: 'message',
        message_type: 'private',
        user_id: 100000001,
        sender: { nickname: 'Yuu' },
        message: [{ type: 'record', data: { file: 'voice_01.amr' } }],
        message_id: 8001,
        time: Math.floor(Date.now() / 1000),
      }),
    );
    await delay(650);

    const streamIn = engine.getSnapshot().liveStream.find((m) => m.direction === 'in' && m.sessionId === 'bot_estrella_main:private:100000001');
    assert.ok(streamIn);
    assert.ok(streamIn.text.includes('帮我发一条语音吧'), `应包含语音转写而不是空消息，实际：${streamIn.text}`);

    // 2. 未关联本轮的裸数据不得外发，完整原回合语音见下方回环用例。
    const sendRes = await engine.sendToolMediaToSession({
      sessionId: 'private:100000001',
      kind: 'voice',
      base64: 'UklGRg==',
    });
    assert.equal(sendRes.status, 'blocked');
    const voiceCall = sentOutbound.find((c) => Array.isArray(c.params.message) && (c.params.message as Array<{ type: string }>)[0]?.type === 'record');
    assert.equal(voiceCall, undefined);

    await engine.disconnectAccountAdapter('bot_estrella_main');
  } finally {
    for (const c of obServer.clients) c.terminate();
    obServer.close();
  }
});

test('自定义表情包采集/检索/发送 + 绑定工作区 + 仅本人可用的 /new 等斜杠命令', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  // 1. 临时本地 DSH Connector 校验创建会话时收到绑定的 workspaceDir (cwd)
  let receivedCwd = '';
  let createdSeq = 0;
  const dshServer = http.createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(Buffer.from(c));
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : {};
    res.writeHead(200, { 'Content-Type': 'application/json' });
    if (req.url === '/sessions' && req.method === 'POST') {
      receivedCwd = String(body.cwd || '');
      createdSeq++;
      return res.end(JSON.stringify({ ok: true, hostSessionId: `session-ws-${createdSeq}` }));
    }
    res.end(JSON.stringify({ ok: true }));
  });
  await new Promise<void>((r) => dshServer.listen(0, '127.0.0.1', r));
  const dshPort = (dshServer.address() as { port: number }).port;

  // 2. 临时本地 OneBot v11 校验自定义表情包以 sub_type=1 发送
  const obServer = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  await new Promise<void>((r) => obServer.once('listening', () => r()));
  const obPort = (obServer.address() as { port: number }).port;
  const sentMessages: Array<Array<{ type: string; data: Record<string, string> }>> = [];
  obServer.on('connection', (ws) => {
    ws.on('message', (raw) => {
      const msg = JSON.parse(raw.toString()) as { action: string; params: Record<string, unknown>; echo: string };
      if (msg.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { user_id: 300001, nickname: '测试机' } }));
      } else if (msg.action === 'get_friend_list' || msg.action === 'get_group_list') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: [] }));
      } else if (msg.action === 'send_group_msg' || msg.action === 'send_private_msg') {
        sentMessages.push(msg.params.message as Array<{ type: string; data: Record<string, string> }>);
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { message_id: 9901 } }));
      }
    });
  });

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-qq-stk-'));
  const samplePng = path.join(tmpDir, 'cat.png');
  fs.writeFileSync(samplePng, samplePicture());

  try {
    const engine = new DSSQQBridgeEngine({
      pacingTimeScale: 0.01,
      enableTestFixtures: true,
      stateFilePath: path.join(tmpDir, 'state.json'),
    });
    engine.updateRealDriverConfig('dshConnector', { endpointUrl: `http://127.0.0.1:${dshPort}` });
    engine.switchAccountHostDriver('bot_estrella_main', 'dsh-desktop-connector');
    engine.updateAccount('bot_estrella_main', { workspaceDir: 'C:/Workspace/MyBoundRepo' });
    await engine.connectExternalOneBot({
      accountId: 'bot_estrella_main',
      wsUrl: `ws://127.0.0.1:${obPort}`,
      expectedBotId: '300001',
      mediaDeliveryMode: 'upload-base64',
    });

    // A. 非本人发送 /new 必须被拦截，不得重置或创建会话
    const denyRes = await engine.ingestMessage({
      eventId: 'cmd_deny_1',
      accountId: 'bot_estrella_main',
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '10001',
      channelName: '星空观测社',
      senderId: '88001',
      senderName: '群友小林',
      text: '/new',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    assert.equal(denyRes.tag, '非本人命令拦截');
    assert.equal(createdSeq, 0);

    // B. 已核实本人发送 /new：在绑定工作区下新开隔离会话
    const okRes = await engine.ingestMessage({
      eventId: 'cmd_ok_1',
      accountId: 'bot_estrella_main',
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '10001',
      channelName: '星空观测社',
      senderId: '100000001',
      senderName: '阿尼姆斯',
      text: '/new',
      mentionsBot: false,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    assert.equal(okRes.tag, '本人命令执行');
    assert.equal(receivedCwd, 'C:/Workspace/MyBoundRepo');
    const sessAfterNew = engine.getSnapshot().sessions.find((s) => s.sessionId === 'bot_estrella_main:group:10001')!;
    assert.equal(sessAfterNew.hostBinding.hostSessionId, 'session-ws-1');

    // C. 自定义表情包收藏 -> 检索 -> 作为 QQ 表情(sub_type=1)发送 -> 删除清理
    const collected = await engine.collectSticker({
      sessionId: 'group:10001',
      name: '委屈猫猫',
      emotion: '委屈',
      tags: ['猫猫', '卖萌'],
      imageUrlOrPath: samplePng,
    });
    assert.equal(collected.ok, true);
    assert.ok(collected.sticker?.filePath && fs.existsSync(collected.sticker.filePath));

    const found = engine.searchStickers('猫猫', '委屈');
    assert.equal(found.length, 1);
    assert.equal(found[0].name, '委屈猫猫');

    const sentStk = await engine.sendStickerToSession('group:10001', '委屈猫猫');
    assert.equal(sentStk.ok, true);
    const stkSeg = sentMessages.find((segs) => segs.some((s) => s.type === 'image' && s.data.sub_type === '1'));
    assert.ok(stkSeg, '自定义表情应作为 image + sub_type=1 发送给 OneBot');

    assert.equal(engine.deleteSticker(collected.sticker!.id), true);
    await engine.disconnectAccountAdapter('bot_estrella_main');
  } finally {
    obServer.close();
    dshServer.closeAllConnections?.();
    dshServer.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('长文语义分段 + 撤回更正 + 空@等待 + OneBot 重启持久化重连 + 宿主工作区拉取 + 贴表情', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  // 1. 长文语义分段（保护围栏代码块不被切碎）
  const longText = `${'第一段是很长很长的内容。'.repeat(18)}\n\n\`\`\`ts\nconst a = 1;\nconst b = 2;\n\`\`\`\n\n${'结尾总结也很长。'.repeat(20)}`;
  const segs = splitTextSemantically(longText, 120);
  assert.ok(segs.length >= 3);
  assert.ok(segs.some((s) => s.includes('```ts') && s.includes('const b = 2;')));

  // 2. 临时 DSH Connector 提供 /workspaces + 临时 OneBot 校验 Token 持久化与 set_msg_emoji_like
  const dshServer = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    if (req.url === '/workspaces') {
      return res.end(
        JSON.stringify({
          ok: true,
          items: [{ workspaceId: 'ws_qq', title: 'QQ', path: 'C:/Workspace/QQ', sessionIds: ['sess_1'] }],
        }),
      );
    }
    res.end(JSON.stringify({ ok: true }));
  });
  await new Promise<void>((r) => dshServer.listen(0, '127.0.0.1', r));
  const dshPort = (dshServer.address() as { port: number }).port;

  const obServer = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  await new Promise<void>((r) => obServer.once('listening', () => r()));
  const obPort = (obServer.address() as { port: number }).port;
  const authHeaders: string[] = [];
  let emojiLiked = false;

  obServer.on('connection', (ws, req) => {
    authHeaders.push(String(req.headers.authorization || ''));
    ws.on('message', (raw) => {
      const msg = JSON.parse(raw.toString()) as { action: string; echo: string };
      if (msg.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: { user_id: 300001, nickname: '持久机' } }));
      } else if (msg.action === 'get_friend_list' || msg.action === 'get_group_list') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: [] }));
      } else if (msg.action === 'set_msg_emoji_like') {
        emojiLiked = true;
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, echo: msg.echo, data: {} }));
      }
    });
  });

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-qq-persist-'));
  const statePath = path.join(tmpDir, 'bridge-state.json');

  try {
    // 第一次启动：连接 OneBot 并保存 Token
    const engine1 = new DSSQQBridgeEngine({ pacingTimeScale: 0.05, enableTestFixtures: true, stateFilePath: statePath });
    engine1.updateRealDriverConfig('dshConnector', { endpointUrl: `http://127.0.0.1:${dshPort}` });
    engine1.switchAccountHostDriver('bot_estrella_main', 'dsh-desktop-connector');
    const wsList = await engine1.listRemoteHostWorkspaces('bot_estrella_main');
    assert.equal(wsList.ok, true);
    assert.equal(wsList.items[0].title, 'QQ');

    const c1 = await engine1.connectExternalOneBot({
      accountId: 'bot_estrella_main',
      wsUrl: `ws://127.0.0.1:${obPort}`,
      accessToken: 'secret-token-xyz',
      expectedBotId: '300001',
      mediaDeliveryMode: 'upload-base64',
      autoReconnect: true,
    });
    assert.equal(c1.ok, true);

    // 验证贴表情工具
    const react = await engine1.reactEmojiToMessage('group:10001', '7788', '76');
    assert.equal(react.ok, true);
    assert.equal(emojiLiked, true);

    // 验证空 @ 等待 -> 同一人补句命中
    const emptyAt = await engine1.ingestMessage({
      eventId: 'ev_empty_at',
      accountId: 'bot_estrella_main',
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '10001',
      channelName: '星空观测社',
      senderId: '88001',
      senderName: '群友小林',
      text: '',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    assert.equal(emptyAt.tag, '等待连发');

    const followSentence = await engine1.ingestMessage({
      eventId: 'ev_follow_after_empty',
      accountId: 'bot_estrella_main',
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '10001',
      channelName: '星空观测社',
      senderId: '88001',
      senderName: '群友小林',
      text: '刚才想问今晚天气怎么样',
      mentionsBot: false,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    assert.equal(followSentence.accepted, true);
    // 撤回刚发的缓冲消息，验证能从队列剔除
    assert.equal(engine1.handleMessageRecall('group:10001', 'ev_follow_after_empty'), true);
    await engine1.disconnectAccountAdapter('bot_estrella_main');

    // 第二次启动（模拟重启）：从磁盘加载配置与独立凭据文件并自动恢复 OneBot 连接
    const engine2 = new DSSQQBridgeEngine({ stateFilePath: statePath });
    await engine2.restoreSavedConnections();
    const acc2 = engine2.getSnapshot().accounts.find((a) => a.accountId === 'bot_estrella_main')!;
    assert.equal(acc2.connected, true);
    assert.equal(authHeaders[authHeaders.length - 1], 'Bearer secret-token-xyz');
    await engine2.disconnectAccountAdapter('bot_estrella_main');
  } finally {
    obServer.close();
    dshServer.closeAllConnections?.();
    dshServer.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('流式多步骤过渡句实时推送（SSE /turn-stream）+ 同群并发轮次串行防串台', async () => {
  const http = await import('node:http');
  const gateway = await loopbackGateway();
  let activeTurns = 0;
  let maxConcurrentTurns = 0;
  const dshServer = http.createServer(async (req, res) => {
    const url = req.url || '/';
    if (req.method === 'GET' && url === '/health') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, sessionControllerReady: true, supportsTurnStream: true }));
      return;
    }
    if (req.method === 'POST' && url === '/sessions') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, hostSessionId: 'dsh_stream_sess_1', title: 'QQ群流式测试' }));
      return;
    }
    if (req.method === 'POST' && url.includes('/turn-stream')) {
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c as Buffer);
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { text?: string };
      activeTurns++;
      maxConcurrentTurns = Math.max(maxConcurrentTurns, activeTurns);

      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache',
      });

      const speakerLine = (body.text || '').split('\n').find((l) => l.includes('画一张全身图')) || '';
      if (speakerLine.includes('画一张全身图')) {
        res.write(`data: ${JSON.stringify({ type: 'step', seq: 11, text: '阿尼姆斯，我先看看那套衣服。' })}\n\n`);
        await new Promise((r) => setTimeout(r, 80));
        res.write(`data: ${JSON.stringify({ type: 'step', seq: 12, text: '看清啦，是红玫瑰配黑蕾丝。' })}\n\n`);
        await new Promise((r) => setTimeout(r, 80));
        res.write(`data: ${JSON.stringify({ type: 'done', replyText: '画好啦！', streamedCount: 2 })}\n\n`);
      } else {
        await new Promise((r) => setTimeout(r, 30));
        res.write(`data: ${JSON.stringify({ type: 'done', replyText: 'Endorphin 你好，我在的！', streamedCount: 0 })}\n\n`);
      }
      activeTurns--;
      res.end();
      return;
    }
    res.writeHead(404);
    res.end();
  });

  await new Promise<void>((resolve) => dshServer.listen(0, '127.0.0.1', () => resolve()));
  const dshPort = (dshServer.address() as { port: number }).port;

  try {
    const engine = new DSSQQBridgeEngine({ pacingTimeScale: 0 });
    engine.updateRealDriverConfig('dshConnector', { endpointUrl: `http://127.0.0.1:${dshPort}` });
    const acc = engine.addAccount({
      remark: '流式测试号',
      adapterKind: 'onebot-v11',
      botSelfId: '300000001',
      botDisplayName: '星见',
      driverId: 'dsh-desktop-connector',
      workspaceDir: 'C:\\Workspace\\QQ',
      agentName: 'Default-Agent',
      soulId: null,
    });
    engine.setOwnerBinding(acc.accountId, 'private', '100000001', '阿尼姆斯');
    const sess = engine.createManualSession({
      accountId: acc.accountId,
      channelType: 'group',
      channelId: '200000001',
      name: '轮匠协会',
    })!;
    engine.updateSession(sess.sessionId, {
      open: true,
      overrides: { multiStepReply: true },
    });

    await gateway.connect(engine, acc.accountId);
    // 同时发起两轮：本人画图（耗时160ms且含2句过渡句）+ 群友 Endorphin 紧接着发消息
    const p1 = engine.ingestMessage({
      eventId: 'ev_owner_draw',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000001',
      channelName: '轮匠协会',
      senderId: '100000001',
      senderName: '测试用户',
      text: '参考这张图画一张全身图',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    await new Promise((r) => setTimeout(r, 25));
    const p2 = engine.ingestMessage({
      eventId: 'ev_endorphin',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000001',
      channelName: '轮匠协会',
      senderId: '974165433',
      senderName: 'Endorphin',
      text: '星见在吗？',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });

    await Promise.all([p1, p2]);
    // 严格串行：同群绝不允许两轮并发重叠
    assert.equal(maxConcurrentTurns, 1);

    const outMsgs = engine.getSnapshot().liveStream.filter((m) => m.direction === 'out').map((m) => ({
      tag: m.tag,
      text: m.text,
    }));
    // 验证两句过渡句均实时发出、无重复，且最终回复和 Endorphin 的回复顺序正确、不串台
    assert.deepEqual(
      outMsgs.map((m) => m.text),
      [
        '阿尼姆斯，我先看看那套衣服。',
        '看清啦，是红玫瑰配黑蕾丝。',
        '画好啦！',
        'Endorphin 你好，我在的！',
      ],
    );
    assert.equal(outMsgs[0].tag, '过渡句已发');
    assert.equal(outMsgs[1].tag, '过渡句已发');
    assert.equal(outMsgs[2].tag, '回复已发');
    assert.equal(outMsgs[3].tag, '回复已发');
    assert.equal(gateway.sent.length, 4);
    assert.equal(engine.getSnapshot().receipts.filter(r => r.status === 'accepted').length, 4);
    await engine.disconnectAccountAdapter(acc.accountId);
  } finally {
    gateway.close();
    dshServer.closeAllConnections?.();
    dshServer.close();
  }
});

test('入站多模态图片直喂 + 急停/叫停原生中断 DSH 回合 + 24h 跨重启去重 + 白名单与备注分组收藏', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const http = await import('node:http');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-qq-v4-'));
  const statePath = path.join(tmpDir, 'bridge-state.json');
  const sampleImg = path.join(tmpDir, 'dress.png');
  fs.writeFileSync(sampleImg, Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]));

  let receivedImagesCount = 0;
  let cancelCalls = 0;
  const dshServer = http.createServer(async (req, res) => {
    const url = req.url || '/';
    if (req.method === 'POST' && url === '/sessions') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, hostSessionId: 'dsh_mm_sess_1', title: '多模态测试' }));
      return;
    }
    if (req.method === 'POST' && url.includes('/cancel')) {
      cancelCalls++;
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
      return;
    }
    if (req.method === 'POST' && url.includes('/turn')) {
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c as Buffer);
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { images?: unknown[] };
      receivedImagesCount += body.images?.length ?? 0;
      if (url.includes('/turn-stream')) {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.write(`data: ${JSON.stringify({ type: 'done', replyText: '我看见这张裙子啦！' })}\n\n`);
        res.end();
      } else {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, replyText: '我看见这张裙子啦！' }));
      }
      return;
    }
    res.writeHead(404);
    res.end();
  });

  await new Promise<void>((resolve) => dshServer.listen(0, '127.0.0.1', () => resolve()));
  const dshPort = (dshServer.address() as { port: number }).port;

  try {
    const engine1 = new DSSQQBridgeEngine({ stateFilePath: statePath, pacingTimeScale: 0 });
    engine1.updateRealDriverConfig('dshConnector', { endpointUrl: `http://127.0.0.1:${dshPort}` });
    const acc = engine1.addAccount({
      remark: '多模态测试号',
      adapterKind: 'sandbox',
      botSelfId: '300000001',
      botDisplayName: '星见',
      driverId: 'dsh-desktop-connector',
      workspaceDir: tmpDir,
      agentName: 'Default-Agent',
      soulId: null,
    });
    engine1.setOwnerBinding(acc.accountId, 'private', '100000001', '阿尼姆斯');
    const sess = engine1.createManualSession({
      accountId: acc.accountId,
      channelType: 'group',
      channelId: '200000001',
      name: '测试群',
    })!;
    engine1.updateSession(sess.sessionId, {
      open: true,
      remark: '轮匠核心群',
      groupTag: '常用群',
      favorite: true,
      allowedMembers: ['88001'],
      overrides: { visionAutoUnderstand: true },
    });

    // 1) 白名单门禁：非白名单成员被拒，本人与白名单成员放行
    const blocked = await engine1.ingestMessage({
      eventId: 'ev_unlisted',
      accountId: acc.accountId,
      adapterKind: 'sandbox',
      channelType: 'group',
      channelId: '200000001',
      channelName: '测试群',
      senderId: '99999',
      senderName: '路人',
      text: '你好',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    assert.equal(blocked.accepted, false);

    // 2) 本人发图：多模态图片直喂给 DSH
    const imgTurn = await engine1.ingestMessage({
      eventId: 'ev_owner_img_1',
      accountId: acc.accountId,
      adapterKind: 'sandbox',
      channelType: 'group',
      channelId: '200000001',
      channelName: '测试群',
      senderId: '100000001',
      senderName: '测试用户',
      text: '看看这件衣服',
      mentionsBot: true,
      repliesToBot: false,
      mediaType: 'image',
      mediaLocalPath: sampleImg,
      mediaMimeType: 'image/png',
      mediaSizeBytes: 8,
      timestamp: Date.now(),
    });
    assert.equal(imgTurn.accepted, true);
    assert.equal(receivedImagesCount, 1);

    // 3) 没有正在运行的本人回合时不能中断其他作业。全局急停仍通知原生 /cancel。
    await engine1.ingestMessage({
      eventId: 'ev_owner_stop',
      accountId: acc.accountId,
      adapterKind: 'sandbox',
      channelType: 'group',
      channelId: '200000001',
      channelName: '测试群',
      senderId: '100000001',
      senderName: '测试用户',
      text: '别发了',
      mentionsBot: false,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    assert.equal(cancelCalls, 0);
    engine1.setGlobalEnabled(false);
    await new Promise((r) => setTimeout(r, 40));
    assert.ok(cancelCalls >= 1);
    engine1.setGlobalEnabled(true);

    // 4) 模拟重启：24h 去重文件拦截已处理过的 ev_owner_img_1，且备注/分组/收藏已持久化
    const engine2 = new DSSQQBridgeEngine({ stateFilePath: statePath, pacingTimeScale: 0 });
    const persistedSess = engine2.getSnapshot().sessions.find((s) => s.sessionId === sess.sessionId)!;
    assert.equal(persistedSess.remark, '轮匠核心群');
    assert.equal(persistedSess.groupTag, '常用群');
    assert.equal(persistedSess.favorite, true);

    const dupAfterRestart = await engine2.ingestMessage({
      eventId: 'ev_owner_img_1',
      accountId: acc.accountId,
      adapterKind: 'sandbox',
      channelType: 'group',
      channelId: '200000001',
      channelName: '测试群',
      senderId: '100000001',
      senderName: '测试用户',
      text: '重复推送测试',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    assert.equal(dupAfterRestart.accepted, false);
    assert.ok(dupAfterRestart.detail.includes('去重'));
  } finally {
    dshServer.closeAllConnections?.();
    dshServer.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('第一档增强：触发自动贴表情 + 自然参与话题词 + 自动回戳 + 跨容器 ASR URL 下载', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-qq-t1-'));
  const reactions: Array<{ message_id: unknown; emoji_id: unknown }> = [];
  const pokes: Array<Record<string, unknown>> = [];

  // 1) 临时 HTTP 服务：同时充当音频文件源和 ASR 转写接口
  const mediaAsrServer = http.createServer(async (req, res) => {
    if (req.url === '/voice.wav') {
      res.writeHead(200, { 'Content-Type': 'audio/wav' });
      res.end(Buffer.from('RIFF0000WAVEfmt ', 'utf8'));
      return;
    }
    if (req.url === '/asr') {
      for await (const _ of req) { /* consume multipart */ }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ text: '跨容器语音转写成功啦' }));
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise<void>((resolve) => mediaAsrServer.listen(0, '127.0.0.1', () => resolve()));
  const mediaPort = (mediaAsrServer.address() as { port: number }).port;

  // 2) 临时 OneBot 服务器
  const obServer = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise<void>((resolve) => obServer.once('listening', () => resolve()));
  const obPort = (obServer.address() as { port: number }).port;
  let obClient: { send(data: string): void } | undefined;

  obServer.on('connection', (ws) => {
    obClient = ws;
    ws.on('message', (raw) => {
      const req = JSON.parse(raw.toString()) as { action: string; params?: Record<string, unknown>; echo?: string };
      if (req.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { user_id: 300000001, nickname: '星见' }, echo: req.echo }));
      } else if (req.action === 'get_friend_list') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: [], echo: req.echo }));
      } else if (req.action === 'get_group_list') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: [{ group_id: 200000001, group_name: '话题测试群' }], echo: req.echo }));
      } else if (req.action === 'set_msg_emoji_like') {
        reactions.push({ message_id: req.params?.message_id, emoji_id: req.params?.emoji_id });
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: {}, echo: req.echo }));
      } else if (req.action === 'send_poke') {
        pokes.push(req.params ?? {});
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: {}, echo: req.echo }));
      } else if (req.action === 'fetch_ptt_text' || req.action === 'get_record') {
        ws.send(JSON.stringify({ status: 'failed', retcode: 100, data: {}, echo: req.echo }));
      } else {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { message_id: 9001 }, echo: req.echo }));
      }
    });
  });

  try {
    const engine = new DSSQQBridgeEngine({
      stateFilePath: path.join(tmpDir, 'state.json'),
      enableTestFixtures: true,
      pacingTimeScale: 0,
    });
    engine.updateAsrFallbackConfig({
      enabled: true,
      endpointUrl: `http://127.0.0.1:${mediaPort}/asr`,
      model: 'SenseVoiceSmall',
    });
    const conn = await engine.connectExternalOneBot({
      accountId: 'bot_estrella_main',
      wsUrl: `ws://127.0.0.1:${obPort}`,
      expectedBotId: '300000001',
      mediaDeliveryMode: 'upload-base64',
      autoReconnect: false,
    });
    assert.equal(conn.ok, true);

    engine.updateSession('group:200000001', {
      open: true,
      overrides: {
        participationMode: 'natural',
        naturalTopics: ['天文望远镜'],
        reactionOnMention: true,
        reactionEmojiId: '128064',
        pokeBack: true,
      },
    });

    // A) 自然参与：非话题词保持安静，命中「天文望远镜」触发并自动贴 👀 表情
    const m1 = await engine.ingestMessage({
      eventId: 'ev_nat_1',
      accountId: 'bot_estrella_main',
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000001',
      channelName: '话题测试群',
      senderId: '88001',
      senderName: '小林',
      text: '今天中午吃什么呀？',
      mentionsBot: false,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    assert.equal(m1.accepted, false);

    const m2 = await engine.ingestMessage({
      eventId: 'ev_nat_2',
      accountId: 'bot_estrella_main',
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000001',
      channelName: '话题测试群',
      senderId: '88001',
      senderName: '小林',
      text: '我刚买了一台天文望远镜',
      mentionsBot: false,
      repliesToBot: false,
      timestamp: Date.now() + 100,
    });
    assert.equal(m2.accepted, true);
    await new Promise((r) => setTimeout(r, 80));
    assert.ok(reactions.some((r) => String(r.emoji_id) === '128064'));

    // B) 收到戳一戳自动回戳
    await engine.ingestMessage({
      eventId: 'ev_poke_1',
      accountId: 'bot_estrella_main',
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000001',
      channelName: '话题测试群',
      senderId: '88001',
      senderName: '小林',
      text: '',
      mentionsBot: false,
      repliesToBot: false,
      isPoke: true,
      timestamp: Date.now() + 200,
    });
    await new Promise((r) => setTimeout(r, 80));
    assert.ok(pokes.some((p) => String(p.user_id) === '88001'));

    // C) 跨容器 OneBot 只带语音 URL 时，通过下载 + ASR 兜底转写出文字
    assert.ok(obClient);
    obClient!.send(
      JSON.stringify({
        post_type: 'message',
        message_type: 'group',
        message_id: 777123,
        group_id: 200000001,
        user_id: 88001,
        sender: { nickname: '小林' },
        message: [
          { type: 'at', data: { qq: '300000001' } },
          { type: 'record', data: { file: 'remote_only.wav', url: `http://127.0.0.1:${mediaPort}/voice.wav` } },
        ],
        time: Math.floor(Date.now() / 1000),
      }),
    );
    await new Promise((r) => setTimeout(r, 250));
    const voiceIn = engine.getSnapshot().liveStream.find((m) => m.direction === 'in' && m.text.includes('跨容器语音转写成功啦'));
    assert.ok(voiceIn, '跨容器语音 URL 应经下载并由 ASR 兜底转写成功');

    await engine.disconnectAccountAdapter('bot_estrella_main');
  } finally {
    for (const c of obServer.clients) c.terminate();
    obServer.close();
    mediaAsrServer.closeAllConnections?.();
    mediaAsrServer.close();
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
});

test('第二档增强：官方 QQ 机器人富媒体上传与附件解析 + 真实 stdio Codex App Server 多模态/中断回环', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');
  const { OfficialQQAdapter } = await import('../src/adapters/official-qq.js');
  const { CodexAppServerDriver } = await import('../src/drivers/codex-app-server-driver.js');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-qq-t2-'));
  const sampleImg = path.join(tmpDir, 'cat.png');
  fs.writeFileSync(sampleImg, Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]));

  // 1) 官方 QQ 机器人本地回环验证（/files 富媒体上传 + msg_type=7 + attachments 入站图片缓存）
  const uploadedFiles: Array<Record<string, unknown>> = [];
  const sentOfficialMsgs: Array<Record<string, unknown>> = [];
  const gwServer = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise<void>((resolve) => gwServer.once('listening', () => resolve()));
  const gwPort = (gwServer.address() as { port: number }).port;
  let gwClient: { send(data: string): void } | undefined;

  gwServer.on('connection', (ws) => {
    gwClient = ws;
    ws.send(JSON.stringify({ op: 10, d: { heartbeat_interval: 60_000 } }));
    ws.on('message', (raw) => {
      const frame = JSON.parse(raw.toString()) as { op: number };
      if (frame.op === 2) {
        ws.send(JSON.stringify({ op: 0, t: 'READY', d: { user: { id: 'off_bot_1', username: '官方星见' } } }));
      }
    });
  });

  const officialApi = http.createServer(async (req, res) => {
    const url = req.url || '/';
    if (url === '/token') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ access_token: 'mock_qq_token', expires_in: 7200 }));
      return;
    }
    if (url === '/gateway/bot') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ url: `ws://127.0.0.1:${gwPort}` }));
      return;
    }
    if (url === '/cdn/pic.png') {
      res.writeHead(200, { 'Content-Type': 'image/png' });
      res.end(fs.readFileSync(sampleImg));
      return;
    }
    if (url.endsWith('/files')) {
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c as Buffer);
      uploadedFiles.push(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ file_info: 'official_file_info_abc' }));
      return;
    }
    if (url.endsWith('/messages')) {
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c as Buffer);
      sentOfficialMsgs.push(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ id: 'off_msg_999' }));
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise<void>((resolve) => officialApi.listen(0, '127.0.0.1', () => resolve()));
  const apiPort = (officialApi.address() as { port: number }).port;

  // 2) 真实子进程 Codex App Server JSON-RPC 回环脚本
  const mockCodexScript = path.join(tmpDir, 'mock-codex.mjs');
  fs.writeFileSync(
    mockCodexScript,
    `
import readline from 'node:readline';
const rl = readline.createInterface({ input: process.stdin });
rl.on('line', (line) => {
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') {
    process.stdout.write(JSON.stringify({ id: msg.id, result: { serverInfo: { name: 'mock-codex' } } }) + '\\n');
  } else if (msg.method === 'thread/start') {
    process.stdout.write(JSON.stringify({ id: msg.id, result: { thread: { id: 'thr_real_1' } } }) + '\\n');
  } else if (msg.method === 'thread/resume') {
    process.stdout.write(JSON.stringify({ id: msg.id, result: { ok: true } }) + '\\n');
  } else if (msg.method === 'turn/start') {
    const hasImg = Array.isArray(msg.params?.input) && msg.params.input.some((x) => x.type === 'localImage');
    const turnId = 'turn_codex_1';
    process.stdout.write(JSON.stringify({ id: msg.id, result: { turn: { id: turnId } } }) + '\\n');
    setTimeout(() => {
      process.stdout.write(JSON.stringify({ method: 'item/completed', params: { turnId, item: { type: 'agentMessage', text: 'Codex过渡句：已收到图片=' + hasImg } } }) + '\\n');
    }, 20);
    setTimeout(() => {
      process.stdout.write(JSON.stringify({ method: 'item/agentMessage/delta', params: { turnId, delta: 'Codex最终答复' } }) + '\\n');
      process.stdout.write(JSON.stringify({ method: 'turn/completed', params: { turnId, turn: { status: 'completed' } } }) + '\\n');
    }, 50);
  } else if (msg.method === 'turn/interrupt') {
    process.stdout.write(JSON.stringify({ id: msg.id, result: { interrupted: true } }) + '\\n');
  }
});
`,
    'utf8',
  );

  const codexDriver = new CodexAppServerDriver({
    command: process.execPath,
    args: [mockCodexScript],
    cwd: os.tmpdir(),
  });

  try {
    const official = new OfficialQQAdapter({
      accountId: 'acc_off_1',
      appId: '102000001',
      appSecret: 'secret_demo',
      mediaCacheDir: path.join(tmpDir, 'media'),
      apiBaseOverride: `http://127.0.0.1:${apiPort}`,
      tokenUrlOverride: `http://127.0.0.1:${apiPort}/token`,
    });
    const receivedEvents: Array<Record<string, unknown>> = [];
    official.onIncoming((ev) => receivedEvents.push(ev as unknown as Record<string, unknown>));

    const conn = await official.connect();
    assert.equal(conn.ok, true);

    // 验证出站官方图片先走 /files 上传，再发 msg_type=7
    const sendRes = await official.sendMessage({
      accountId: 'acc_off_1',
      channelType: 'group',
      channelId: 'grp_openid_1',
      text: '送你一张猫猫图',
      imageLocalPath: sampleImg,
      replyToEventId: 'ev_orig_1',
    });
    assert.equal(sendRes.accepted, true);
    assert.equal(uploadedFiles.length, 1);
    assert.equal(uploadedFiles[0].file_type, 1);
    assert.equal(sentOfficialMsgs[0].msg_type, 7);

    // 验证入站 attachments 图片自动缓存落盘
    gwClient!.send(
      JSON.stringify({
        op: 0,
        t: 'GROUP_AT_MESSAGE_CREATE',
        d: {
          id: 'off_ev_pic_1',
          group_openid: 'grp_openid_1',
          author: { member_openid: 'mem_openid_1' },
          content: '帮我看下这张图',
          attachments: [{ content_type: 'image/png', url: `http://127.0.0.1:${apiPort}/cdn/pic.png`, size: 8 }],
        },
      }),
    );
    await new Promise((r) => setTimeout(r, 150));
    assert.equal(receivedEvents.length, 1);
    assert.equal(receivedEvents[0].mediaType, 'image');
    assert.ok(typeof receivedEvents[0].mediaLocalPath === 'string' && fs.existsSync(receivedEvents[0].mediaLocalPath as string));
    await official.disconnect();

    // 验证 Codex App Server 驱动真子进程全链路（多模态 localImage + 过渡句 + 最终答复）
    const steps: string[] = [];
    const codexRes = await codexDriver.runTurn({
      sessionKey: 'acc1:group:200000001',
      channelType: 'group',
      channelId: '200000001',
      channelName: 'Codex测试群',
      speakerId: '100000001',
      speakerDisplayName: '测试用户',
      ownerDisplayName: '阿尼姆斯',
      isOwner: true,
      messages: [{ messageId: 'm1', text: '看看这张猫图', timestamp: Date.now() }],
      images: [{ localPath: sampleImg, mimeType: 'image/png' }],
      allowedCapabilities: { voice: false, imagePicker: false, webSearch: true, imageGen: false, videoGen: false },
      allowIntermediateSteps: true,
      onIntermediateStep: (t) => steps.push(t),
    });
    assert.equal(codexRes.status, 'completed');
    assert.equal(steps[0], 'Codex过渡句：已收到图片=true');
    assert.equal(codexRes.replyText, 'Codex最终答复');
  } finally {
    codexDriver.shutdown();
    for (const c of gwServer.clients) c.terminate();
    gwServer.close();
    officialApi.closeAllConnections?.();
    officialApi.close();
    await new Promise((r) => setTimeout(r, 60));
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
});

test('本机表情包文件夹批量导入 + 多图 Buffer 批量导入 + QQ收藏夹同步与内容 SHA-256 去重', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-qq-stk-'));
  const packDir = path.join(tmpDir, 'my-stickers');
  const happyDir = path.join(packDir, '开心');
  fs.mkdirSync(happyDir, { recursive: true });
  const imgA = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x01, 0x02]);
  const imgB = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x03, 0x04]);
  const imgC = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x05, 0x06]);
  fs.writeFileSync(path.join(happyDir, '开心鸭鸭.png'), imgA);
  fs.writeFileSync(path.join(packDir, '摆烂小狗.gif'), imgB);

  const imgServer = http.createServer((_req, res) => {
    res.writeHead(200, { 'Content-Type': 'image/png' });
    res.end(imgA);
  });
  await new Promise<void>((resolve) => imgServer.listen(0, '127.0.0.1', () => resolve()));
  const imgPort = (imgServer.address() as { port: number }).port;

  const obServer = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise<void>((resolve) => obServer.once('listening', () => resolve()));
  const obPort = (obServer.address() as { port: number }).port;
  obServer.on('connection', (ws) => {
    ws.on('message', (raw) => {
      const req = JSON.parse(raw.toString()) as { action: string; echo?: string };
      if (req.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { user_id: 300000001, nickname: '星见' }, echo: req.echo }));
      } else if (req.action === 'fetch_custom_face') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: [`http://127.0.0.1:${imgPort}/fav1.png`], echo: req.echo }));
      } else {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: [], echo: req.echo }));
      }
    });
  });

  try {
    const engine = new DSSQQBridgeEngine({
      stateFilePath: path.join(tmpDir, 'state.json'),
      enableTestFixtures: true,
      pacingTimeScale: 0,
    });
    await engine.connectExternalOneBot({
      accountId: 'bot_estrella_main',
      wsUrl: `ws://127.0.0.1:${obPort}`,
      expectedBotId: '300000001',
      mediaDeliveryMode: 'upload-base64',
      autoReconnect: false,
    });

    // 1) 本机表情包文件夹批量扫描导入（自动用子文件夹名「开心」做情绪标签）
    const folderRes = engine.importStickersFromFolder({
      folderPath: packDir,
      recursive: true,
      saveAsLocalFolder: true,
    });
    assert.equal(folderRes.ok, true);
    assert.equal(folderRes.added, 2);
    const happyStk = engine.searchStickers('开心鸭鸭')[0];
    assert.ok(happyStk);
    assert.equal(happyStk.emotion, '开心');

    // 2) 本地多图批量上传导入（1 张新图 + 1 张与文件夹内完全同内容的图 -> 自动去重）
    const filesRes = engine.importStickersFromBuffers({
      files: [
        { filename: '委屈猫猫.png', dataBase64: imgC.toString('base64'), subfolder: '委屈' },
        { filename: '重复鸭鸭.png', dataBase64: imgA.toString('base64') },
      ],
    });
    assert.equal(filesRes.ok, true);
    assert.equal(filesRes.added, 1);
    assert.equal(filesRes.skippedDup, 1);

    // 3) Agent 主动从本机表情包目录按关键词挑图 + 从机器人 QQ 收藏夹拉取
    const localFound = await engine.discoverStickers({ query: '摆烂', source: 'local-folder', limit: 5 });
    assert.equal(localFound.ok, true);
    assert.equal(localFound.items.length, 1);
    assert.equal(localFound.items[0].title, '摆烂小狗');

    const favs = await engine.discoverStickers({ source: 'qq-favorites', limit: 5 });
    assert.equal(favs.ok, true);
    assert.equal(favs.items.length, 1);

    // 4) Agent 收藏 QQ 收藏夹里与 imgA 字节相同的图 -> 自动去重命中已有表情
    const dupCollect = await engine.collectSticker({
      name: 'QQ收藏重复图',
      emotion: '开心',
      imageUrlOrPath: favs.items[0].url,
    });
    assert.equal(dupCollect.ok, true);
    assert.equal(dupCollect.sticker?.id, happyStk.id);
    assert.ok(dupCollect.detail.includes('去重'));

    await engine.disconnectAccountAdapter('bot_estrella_main');
  } finally {
    for (const c of obServer.clients) c.terminate();
    obServer.close();
    imgServer.closeAllConnections?.();
    imgServer.close();
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
});

test('语音/图片自动闭环兜底（防漏发+路径脱敏+去重）与表情包智能自动分组', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-qq-auto-media-'));
  let sendCurrentVoice: (id: string, file: string) => Promise<boolean>;
  let manualOK = false;

  const sentPayloads: Array<{ action: string; message: Array<{ type: string; data: Record<string, unknown> }> }> = [];
  const obServer = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise<void>((resolve) => obServer.once('listening', () => resolve()));
  const obPort = (obServer.address() as { port: number }).port;
  obServer.on('connection', (ws) => {
    ws.on('message', (raw) => {
      const req = JSON.parse(raw.toString()) as {
        action: string;
        params?: { message?: Array<{ type: string; data: Record<string, unknown> }> };
        echo?: string;
      };
      if (req.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { user_id: 300000001, nickname: '蒂普茜柯' }, echo: req.echo }));
      } else if (req.action === 'send_group_msg' || req.action === 'send_private_msg') {
        sentPayloads.push({ action: req.action, message: req.params?.message || [] });
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { message_id: 9000 + sentPayloads.length }, echo: req.echo }));
      } else {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: [], echo: req.echo }));
      }
    });
  });

  let turnIdx = 0;
  const dshServer = http.createServer(async (req, res) => {
    const url = req.url || '';
    if (req.method === 'GET' && url === '/health') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, sessionControllerReady: true }));
      return;
    }
    if (req.method === 'POST' && url === '/sessions') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, hostSessionId: 'dsh_sess_auto', title: 'QQ测试' }));
      return;
    }
    if (req.method === 'POST' && url.includes('/turn-stream')) {
      turnIdx++;
      const body: Buffer[] = [];
      for await (const chunk of req) body.push(chunk);
      const prompt = JSON.parse(Buffer.concat(body).toString('utf8')).text;
      const id = String(prompt.match(/deliveryId=(turn_[a-f0-9-]+)/)?.[1]);
      const dir = path.join(tmpDir, 'delivery-output', id);
      fs.mkdirSync(dir, { recursive: true });
      const file = path.join(dir, 'DSS-voice-' + turnIdx + '.wav');
      fs.writeFileSync(file, sampleVoice());
      res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
      if (turnIdx === 1) {
        // 场景1：Low 思考漏掉 qq_send_voice 也未在正文贴链接，但 dsh-connector 拾取到了 wav1
        res.write(
          `data: ${JSON.stringify({
            type: 'done',
            replyText: '阿尼姆斯，我刚才说的话已经合成好啦。',
            mediaFiles: [{ kind: 'voice', localPath: file }],
          })}\n\n`,
        );
      } else if (turnIdx === 2) {
        // 场景2：Agent 把本机路径贴进回复文本 -> 剥离路径防泄露 + 自动发真语音条
        const posixWav2 = file.replace(/\\/g, '/');
        res.write(
          `data: ${JSON.stringify({
            type: 'done',
            replyText: `查到了，刚才的语音在这里。\n\n[刚才的语音文件](<${posixWav2}>)`,
          })}\n\n`,
        );
      } else {
        manualOK = await sendCurrentVoice(id, file);
        // 场景3：Agent 已自己调 qq_send_voice 发过 wav3，同时 dsh-connector 又拾取到 wav3 -> 自动去重绝不发双份
        res.write(
          `data: ${JSON.stringify({
            type: 'done',
            replyText: '这条我已经自己发过语音啦。',
            mediaFiles: [{ kind: 'voice', localPath: file }],
          })}\n\n`,
        );
      }
      res.end();
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise<void>((resolve) => dshServer.listen(0, '127.0.0.1', () => resolve()));
  const dshPort = (dshServer.address() as { port: number }).port;

  try {
    const engine = new DSSQQBridgeEngine({ stateFilePath: path.join(tmpDir, 'state.json'), pacingTimeScale: 0 });
    engine.updateRealDriverConfig('dshConnector', { endpointUrl: `http://127.0.0.1:${dshPort}` });
    const acc = engine.addAccount({
      remark: '语音闭环号',
      adapterKind: 'onebot-v11',
      botSelfId: '300000001',
      botDisplayName: '蒂普茜柯',
      driverId: 'dsh-desktop-connector',
      workspaceDir: tmpDir,
      agentName: 'Default-Agent',
      soulId: null,
    });
    await engine.connectExternalOneBot({
      accountId: acc.accountId,
      wsUrl: `ws://127.0.0.1:${obPort}`,
      expectedBotId: '300000001',
      mediaDeliveryMode: 'upload-base64',
      autoReconnect: false,
    });
    engine.setOwnerBinding(acc.accountId, 'private', '100000001', '阿尼姆斯');
    const sess = engine.createManualSession({
      accountId: acc.accountId,
      channelType: 'group',
      channelId: '200000001',
      name: '闭环测试群',
    })!;
    engine.updateSession(sess.sessionId, {
      open: true,
      overrides: { voiceReply: 'short-auto' },
    });

    // 1) Low 思考忘发 qq_send_voice -> 自动从 mediaFiles 补发语音条，且默认 voiceWithText=auto 自动压掉重复短句文案
    await engine.ingestMessage({
      eventId: 'ev_auto_1',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000001',
      channelName: '闭环测试群',
      senderId: '100000001',
      senderName: '测试用户',
      text: '说句话听听',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    const voiceMsgs1 = sentPayloads.filter((p) => p.message.some((seg) => seg.type === 'record'));
    assert.equal(voiceMsgs1.length, 1);
    const textMsgs1 = sentPayloads.filter((p) => p.message.some((seg) => seg.type === 'text'));
    assert.equal(textMsgs1.length, 0, '默认 auto 策略下发了短句语音条后不应重复再发一遍相同文案');

    // 2) 切换为 voiceWithText=both 时：正文贴了本地 WAV 链接 -> 路径被彻底脱敏不出现在群聊文字里，同时自动补发真语音条 + 保留文字
    engine.updateSession(sess.sessionId, { overrides: { voiceReply: 'short-auto', voiceWithText: 'both' } });
    sentPayloads.length = 0;
    await engine.ingestMessage({
      eventId: 'ev_auto_2',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000001',
      channelName: '闭环测试群',
      senderId: '100000001',
      senderName: '测试用户',
      text: '再发一次',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    const textMsgs2 = sentPayloads
      .flatMap((p) => p.message)
      .filter((seg) => seg.type === 'text')
      .map((seg) => String(seg.data.text || ''))
      .join('\n');
    assert.ok(textMsgs2.includes('查到了，刚才的语音在这里。'));
    assert.equal(textMsgs2.includes('DSS-voice-2.wav'), false);
    assert.equal(textMsgs2.includes(':/'), false);
    const voiceMsgs2 = sentPayloads.filter((p) => p.message.some((seg) => seg.type === 'record'));
    assert.equal(voiceMsgs2.length, 1);

    // 3) Agent 自己先调 qq_send_voice 发过 wav3 -> 回合结束自动兜底命中去重，绝不发重复第二条
    sentPayloads.length = 0;
    sendCurrentVoice = async (deliveryId, filePath) => (await engine.sendToolMediaToSession({
      sessionId: sess.sessionId, deliveryId, kind: 'voice', filePath,
    })).ok;
    await engine.ingestMessage({
      eventId: 'ev_auto_3',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000001',
      channelName: '闭环测试群',
      senderId: '100000001',
      senderName: '测试用户',
      text: '确认不重发',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    const voiceMsgs3 = sentPayloads.filter((p) => p.message.some((seg) => seg.type === 'record'));
    assert.equal(manualOK, true);
    assert.equal(voiceMsgs3.length, 1);
    const voicePart = voiceMsgs3[0].message[0];
    assert.equal(voicePart.type, 'record');
    const bytes = Buffer.from(String(voicePart.data.file).slice('base64://'.length), 'base64');
    assert.equal(bytes.includes('private!'), false);

    // 4) 表情包智能自动分组 & 表情库文件夹路径
    assert.equal(engine.inferStickerEmotion('10N01_猫猫搓手'), '可爱/贴贴');
    assert.equal(engine.inferStickerEmotion('10N08_迫击炮猫'), '生气/硬核');
    assert.equal(engine.inferStickerEmotion('11N06_小问号'), '疑惑/问号');
    assert.equal(engine.inferStickerEmotion('11N09_头疼'), '无语/头疼');
    assert.equal(engine.inferStickerEmotion('11N08_拉炮'), '开心/庆祝');
    assert.equal(engine.inferStickerEmotion('11N12_猫吃饺子'), '吃瓜/吃喝');

    engine.addSticker({ name: '10N08_迫击炮猫', character: '自定义', emotion: '日常', tags: ['日常'], emojiPreview: '🖼️' });
    engine.addSticker({ name: '11N05_被窝哈哈', character: '自定义', emotion: '日常', tags: ['日常'], emojiPreview: '🖼️' });
    const grpRes = engine.autoGroupStickers('default-only');
    assert.equal(grpRes.ok, true);
    assert.equal(grpRes.updated, 2);
    assert.equal(engine.searchStickers('迫击炮猫')[0].emotion, '生气/硬核');
    assert.equal(engine.searchStickers('被窝哈哈')[0].emotion, '开心/庆祝');
    assert.ok(fs.existsSync(engine.getStickersDir()));

    await engine.disconnectAccountAdapter(acc.accountId);
  } finally {
    for (const c of obServer.clients) c.terminate();
    obServer.close();
    dshServer.closeAllConnections?.();
    dshServer.close();
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
});

test('单会话表情类型权限（官方/自定义/关闭）与发送频率、冷却防刷屏硬约束', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-qq-emoji-policy-'));
  const sentPayloads: Array<{ action: string; message: Array<{ type: string; data: Record<string, unknown> }> }> = [];
  const receivedPrompts: string[] = [];

  const obServer = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise<void>((resolve) => obServer.once('listening', () => resolve()));
  const obPort = (obServer.address() as { port: number }).port;
  obServer.on('connection', (ws) => {
    ws.on('message', (raw) => {
      const req = JSON.parse(raw.toString()) as {
        action: string;
        params?: { message?: Array<{ type: string; data: Record<string, unknown> }> };
        echo?: string;
      };
      if (req.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { user_id: 300000001, nickname: '星见' }, echo: req.echo }));
      } else if (req.action === 'send_group_msg' || req.action === 'send_private_msg') {
        sentPayloads.push({ action: req.action, message: req.params?.message || [] });
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { message_id: 9500 + sentPayloads.length }, echo: req.echo }));
      } else {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: [], echo: req.echo }));
      }
    });
  });

  const dshServer = http.createServer(async (req, res) => {
    const url = req.url || '';
    if (req.method === 'POST' && url === '/sessions') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, hostSessionId: 'dsh_emoji_sess', title: '表情策略测试' }));
      return;
    }
    if (req.method === 'POST' && (url.includes('/turn-stream') || url.includes('/turn'))) {
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c as Buffer);
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { text?: string; contextBlocks?: string[] };
      receivedPrompts.push([...(body.contextBlocks || []), body.text || ''].join('\n'));
      if (url.includes('/turn-stream')) {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.write(`data: ${JSON.stringify({ type: 'done', replyText: '哈哈收到啦 [表情:狗头]' })}\n\n`);
        res.end();
      } else {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, replyText: '哈哈收到啦 [表情:狗头]' }));
      }
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise<void>((resolve) => dshServer.listen(0, '127.0.0.1', () => resolve()));
  const dshPort = (dshServer.address() as { port: number }).port;

  try {
    const engine = new DSSQQBridgeEngine({ stateFilePath: path.join(tmpDir, 'state.json'), pacingTimeScale: 0 });
    engine.updateRealDriverConfig('dshConnector', { endpointUrl: `http://127.0.0.1:${dshPort}` });
    const acc = engine.addAccount({
      remark: '表情策略测试号',
      adapterKind: 'onebot-v11',
      botSelfId: '300000001',
      botDisplayName: '星见',
      driverId: 'dsh-desktop-connector',
      workspaceDir: tmpDir,
      agentName: 'Default-Agent',
      soulId: null,
    });
    await engine.connectExternalOneBot({
      accountId: acc.accountId,
      wsUrl: `ws://127.0.0.1:${obPort}`,
      expectedBotId: '300000001',
      mediaDeliveryMode: 'upload-base64',
      autoReconnect: false,
    });
    engine.setOwnerBinding(acc.accountId, 'private', '100000001', '阿尼姆斯');
    const sess = engine.createManualSession({
      accountId: acc.accountId,
      channelType: 'group',
      channelId: '200000009',
      name: '表情测试群',
    })!;

    // 导入 1 张自定义表情
    const imp = engine.importStickersFromBuffers({
      files: [{ filename: '10N01_猫猫搓手.png', dataBase64: samplePicture().toString('base64') }],
    });
    assert.equal(imp.added, 1);

    // 1) 设为「仅自定义表情库 + 高频 + 冷却 60 秒」
    engine.updateSession(sess.sessionId, {
      open: true,
      overrides: { emojiStyle: 'custom-only', emojiFrequency: 'frequent', stickerCooldownSec: 60 },
    });
    await engine.ingestMessage({
      eventId: 'ev_em_1',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000009',
      channelName: '表情测试群',
      senderId: '100000001',
      senderName: '阿尼姆斯',
      text: '测试只发自定义表情',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    // Prompt 动态带入策略；回复中的官方小黄脸 [表情:狗头] 已被硬剥离，不会生成 face 段
    assert.ok(receivedPrompts[0].includes('仅自定义表情库'));
    assert.ok(receivedPrompts[0].includes('高频'));
    assert.equal(sentPayloads.some((p) => p.message.some((seg) => seg.type === 'face')), false);

    // 自定义表情第 1 次成功，立刻第 2 次命中 60 秒冷却拦截
    const stk1 = await engine.sendStickerToSession(sess.sessionId, '猫猫搓手');
    assert.equal(stk1.ok, true);
    const stk2 = await engine.sendStickerToSession(sess.sessionId, '猫猫搓手');
    assert.equal(stk2.ok, false);
    assert.equal(stk2.status, 'blocked');
    assert.ok(stk2.detail.includes('冷却中'));

    // 2) 切换为「仅 QQ 官方小黄脸 + 偶尔」
    sentPayloads.length = 0;
    engine.updateSession(sess.sessionId, {
      overrides: { emojiStyle: 'official-only', emojiFrequency: 'rare', stickerCooldownSec: 0 },
    });
    await engine.ingestMessage({
      eventId: 'ev_em_2',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000009',
      channelName: '表情测试群',
      senderId: '100000001',
      senderName: '阿尼姆斯',
      text: '切回官方表情试试',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now(),
    });
    // 策略变更立即注入新提示；官方小黄脸保留并转成 OneBot face 段；自定义表情被硬拦截
    assert.ok(receivedPrompts[1].includes('仅允许 QQ 官方小黄脸'));
    assert.equal(sentPayloads.some((p) => p.message.some((seg) => seg.type === 'face')), true);
    const stkBlocked = await engine.sendStickerToSession(sess.sessionId, '猫猫搓手');
    assert.equal(stkBlocked.ok, false);
    assert.equal(stkBlocked.status, 'blocked');

    await engine.disconnectAccountAdapter(acc.accountId);
  } finally {
    for (const c of obServer.clients) c.terminate();
    obServer.close();
    dshServer.closeAllConnections?.();
    dshServer.close();
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
});

test('NapCat voice_msg_to_text 语音转写 + 同群近期上下文透传 + 自然参与非本人群友搭话与 [保持安静]', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-qq-nat-voice-'));
  const sentToQQ: Array<{ action: string; text: string }> = [];
  const receivedPrompts: string[] = [];
  let obClient: { send(data: string): void } | undefined;

  const obServer = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise<void>((resolve) => obServer.once('listening', () => resolve()));
  const obPort = (obServer.address() as { port: number }).port;
  obServer.on('connection', (ws) => {
    obClient = ws;
    ws.on('message', (raw) => {
      const req = JSON.parse(raw.toString()) as {
        action: string;
        params?: { message?: Array<{ type: string; data: Record<string, unknown> }>; message_id?: number };
        echo?: string;
      };
      if (req.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { user_id: 300000001, nickname: '蒂普茜柯' }, echo: req.echo }));
      } else if (req.action === 'voice_msg_to_text') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { text: '哎呀尾巴不小心扫到发送键了' }, echo: req.echo }));
      } else if (req.action === 'get_record') {
        ws.send(
          JSON.stringify({
            status: 'ok',
            retcode: 0,
            data: { base64: Buffer.from('RIFF....WAVEfmt dummy').toString('base64') },
            echo: req.echo,
          }),
        );
      } else if (req.action === 'send_group_msg') {
        const text = (req.params?.message || [])
          .filter((s) => s.type === 'text')
          .map((s) => String(s.data.text || ''))
          .join('');
        sentToQQ.push({ action: req.action, text });
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { message_id: 9800 + sentToQQ.length }, echo: req.echo }));
      } else {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: [], echo: req.echo }));
      }
    });
  });

  let hostTurnNo = 0;
  const dshServer = http.createServer(async (req, res) => {
    const url = req.url || '';
    if (req.method === 'POST' && url === '/sessions') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, hostSessionId: 'dsh_nat_sess', title: '自然参与测试' }));
      return;
    }
    if (req.method === 'POST' && (url.includes('/turn-stream') || url.includes('/turn'))) {
      hostTurnNo++;
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c as Buffer);
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { text?: string; contextBlocks?: string[] };
      receivedPrompts.push([...(body.contextBlocks || []), body.text || ''].join('\n'));
      const reply =
        hostTurnNo === 1
          ? '[保持安静]'
          : hostTurnNo === 2
            ? '哈哈尾巴扫到键也太可爱了吧'
            : '听到啦，饼干说尾巴扫到发送键了！';
      if (url.includes('/turn-stream')) {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.write(`data: ${JSON.stringify({ type: 'done', replyText: reply })}\n\n`);
        res.end();
      } else {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, replyText: reply }));
      }
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise<void>((resolve) => dshServer.listen(0, '127.0.0.1', () => resolve()));
  const dshPort = (dshServer.address() as { port: number }).port;

  try {
    const engine = new DSSQQBridgeEngine({ stateFilePath: path.join(tmpDir, 'state.json'), pacingTimeScale: 0 });
    engine.updateRealDriverConfig('dshConnector', { endpointUrl: `http://127.0.0.1:${dshPort}` });
    const acc = engine.addAccount({
      remark: '自然参与测试号',
      adapterKind: 'onebot-v11',
      botSelfId: '300000001',
      botDisplayName: '蒂普茜柯',
      driverId: 'dsh-desktop-connector',
      workspaceDir: tmpDir,
      agentName: 'Default-Agent',
      soulId: null,
    });
    await engine.connectExternalOneBot({
      accountId: acc.accountId,
      wsUrl: `ws://127.0.0.1:${obPort}`,
      expectedBotId: '300000001',
      mediaDeliveryMode: 'upload-base64',
      autoReconnect: false,
    });
    engine.setOwnerBinding(acc.accountId, 'private', '100000001', '阿尼姆斯');
    const sess = engine.createManualSession({
      accountId: acc.accountId,
      channelType: 'group',
      channelId: '200000010',
      name: '自然参与群',
    })!;
    engine.updateSession(sess.sessionId, {
      open: true,
      overrides: {
        participationMode: 'natural',
        naturalIntervalMin: 0,
        asrAutoTranscribe: true,
      },
    });

    // 1) 群友「饼干」未 @ 机器人发一条 QQ 语音条 -> NapCat voice_msg_to_text 自动转写，且触发自然参与；Agent 选 [保持安静] 不发废话
    assert.ok(obClient);
    obClient!.send(
      JSON.stringify({
        post_type: 'message',
        message_type: 'group',
        message_id: 88001,
        group_id: 200000010,
        user_id: 88002,
        sender: { nickname: '饼干' },
        message: [{ type: 'record', data: { file: 'biscuit.amr' } }],
        time: Math.floor(Date.now() / 1000),
      }),
    );
    await new Promise((r) => setTimeout(r, 250));
    assert.equal(receivedPrompts.length, 1);
    assert.ok(receivedPrompts[0].includes('哎呀尾巴不小心扫到发送键了'));
    assert.ok(receivedPrompts[0].includes('[自然参与机会]'));
    assert.equal(sentToQQ.length, 0);

    // 2) 群友「果子」未 @ 也未叫唤醒词闲聊 -> 自然参与直接触发，且带着「饼干」刚才的语音转写上下文！
    obClient!.send(
      JSON.stringify({
        post_type: 'message',
        message_type: 'group',
        message_id: 88002,
        group_id: 200000010,
        user_id: 88003,
        sender: { nickname: '果子' },
        message: [{ type: 'text', data: { text: '饼干你又是空条，这回是真的手滑还是手机卡了 hhh' } }],
        time: Math.floor(Date.now() / 1000) + 2,
      }),
    );
    await new Promise((r) => setTimeout(r, 250));
    assert.equal(receivedPrompts.length, 2);
    assert.ok(receivedPrompts[1].includes('[本群近期公开对话'));
    assert.ok(receivedPrompts[1].includes('哎呀尾巴不小心扫到发送键了'));
    assert.equal(sentToQQ.length, 1);
    assert.ok(sentToQQ[0].text.includes('尾巴扫到键'));

    // 3) 规则模拟与真实接话均支持纯文本手打「@蒂普茜柯 挺好的捏」（即使未勾 @机器人 复选框也命中）
    const simAtText = engine.simulateRule({
      sessionId: sess.sessionId,
      senderRole: 'friend',
      text: '@蒂普茜柯 挺好的捏',
      mentionsBot: false,
      repliesToBot: false,
      inFollowUpWindow: false,
      hasSameGroupQuote: false,
    });
    assert.equal(simAtText.bridgeDecision.allowed, true);
    assert.ok(simAtText.bridgeDecision.reason.includes('蒂普茜柯'));

    await engine.disconnectAccountAdapter(acc.accountId);
  } finally {
    for (const c of obServer.clients) c.terminate();
    obServer.close();
    dshServer.closeAllConnections?.();
    dshServer.close();
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
});

test('自然参与 6 项拟人增强：互@避让、静音防抖合并小波、轻插话去引用去句号、热聊多人续聊与四选一轻互动', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-qq-nat6-'));
  const sentMsgs: Array<{ segments: Array<{ type: string; data: Record<string, unknown> }> }> = [];
  const reactions: Array<Record<string, unknown>> = [];
  const receivedPrompts: string[] = [];

  const obServer = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise<void>((resolve) => obServer.once('listening', () => resolve()));
  const obPort = (obServer.address() as { port: number }).port;
  obServer.on('connection', (ws) => {
    ws.on('message', (raw) => {
      const req = JSON.parse(raw.toString()) as {
        action: string;
        params?: Record<string, unknown>;
        echo?: string;
      };
      if (req.action === 'get_login_info') {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { user_id: 300000001, nickname: '蒂普茜柯' }, echo: req.echo }));
      } else if (req.action === 'set_msg_emoji_like') {
        reactions.push(req.params || {});
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: {}, echo: req.echo }));
      } else if (req.action === 'send_group_msg') {
        sentMsgs.push({
          segments: (req.params?.message || []) as Array<{ type: string; data: Record<string, unknown> }>,
        });
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: { message_id: 9900 + sentMsgs.length }, echo: req.echo }));
      } else {
        ws.send(JSON.stringify({ status: 'ok', retcode: 0, data: [], echo: req.echo }));
      }
    });
  });

  let hostCalls = 0;
  const dshServer = http.createServer(async (req, res) => {
    const url = req.url || '';
    if (req.method === 'POST' && url === '/sessions') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, hostSessionId: 'dsh_nat6_sess', title: '拟人自然参与' }));
      return;
    }
    if (req.method === 'POST' && (url.includes('/turn-stream') || url.includes('/turn'))) {
      hostCalls++;
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c as Buffer);
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { text?: string; contextBlocks?: string[] };
      receivedPrompts.push([...(body.contextBlocks || []), body.text || ''].join('\n'));
      const reply = '哈哈我也觉得挺好玩的。\n晚上一起看看嘛。';
      if (url.includes('/turn-stream')) {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.write(`data: ${JSON.stringify({ type: 'done', replyText: reply })}\n\n`);
        res.end();
      } else {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, replyText: reply }));
      }
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise<void>((resolve) => dshServer.listen(0, '127.0.0.1', () => resolve()));
  const dshPort = (dshServer.address() as { port: number }).port;

  try {
    const engine = new DSSQQBridgeEngine({ stateFilePath: path.join(tmpDir, 'state.json'), pacingTimeScale: 0.01 });
    engine.updateRealDriverConfig('dshConnector', { endpointUrl: `http://127.0.0.1:${dshPort}` });
    const acc = engine.addAccount({
      remark: '拟人测试号',
      adapterKind: 'onebot-v11',
      botSelfId: '300000001',
      botDisplayName: '蒂普茜柯',
      driverId: 'dsh-desktop-connector',
      workspaceDir: tmpDir,
      agentName: 'Default-Agent',
      soulId: null,
    });
    await engine.connectExternalOneBot({
      accountId: acc.accountId,
      wsUrl: `ws://127.0.0.1:${obPort}`,
      expectedBotId: '300000001',
      mediaDeliveryMode: 'upload-base64',
      autoReconnect: false,
    });
    const sess = engine.createManualSession({
      accountId: acc.accountId,
      channelType: 'group',
      channelId: '200000011',
      name: '拟人群',
    })!;
    engine.updateSession(sess.sessionId, {
      open: true,
      overrides: {
        participationMode: 'natural',
        naturalActivityLevel: 'casual',
        naturalAvoidPeerChat: true,
        naturalDebounceSec: 5, // 缩放 0.01 -> 50ms 防抖
        naturalLightStyle: true,
        naturalIntervalMin: 5,
        quoteOriginal: true,
        reactionOnMention: true,
      },
    });

    // 1) 群友互相 @ 他人 -> 自动读空气避让，不抢话
    const peerRes = await engine.ingestMessage({
      eventId: 'ev_peer_at',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000011',
      channelName: '拟人群',
      senderId: '88001',
      senderName: '果子',
      text: '你昨晚游戏打赢了吗？',
      mentionsBot: false,
      repliesToBot: false,
      mentionsOtherUser: true,
      timestamp: Date.now(),
    });
    assert.equal(peerRes.accepted, false);
    assert.equal(hostCalls, 0);

    // 2) 两名群友在防抖窗口内连续发 2 句 -> 合并成 1 小波，等停顿后才统一调用 1 次宿主
    await engine.ingestMessage({
      eventId: 'ev_wave_1',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000011',
      channelName: '拟人群',
      senderId: '88001',
      senderName: '果子',
      text: '今天天气真不错大家打算干嘛呀？',
      mentionsBot: false,
      repliesToBot: false,
      timestamp: Date.now() + 10,
    });
    await engine.ingestMessage({
      eventId: 'ev_wave_2',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000011',
      channelName: '拟人群',
      senderId: '88002',
      senderName: '饼干',
      text: '我也想出去逛逛 hhh',
      mentionsBot: false,
      repliesToBot: false,
      timestamp: Date.now() + 20,
    });
    await new Promise((r) => setTimeout(r, 220));
    assert.equal(hostCalls, 1);
    // 轻量化自然插话验证：不贴「收到」表情、不带 reply 引用段、拆成 2 条短气泡且去掉句末生硬句号
    assert.equal(reactions.length, 0);
    assert.equal(sentMsgs.length, 2);
    assert.equal(sentMsgs[0].segments.some((s) => s.type === 'reply'), false);
    assert.equal(String(sentMsgs[0].segments.find((s) => s.type === 'text')?.data.text), '哈哈我也觉得挺好玩的');
    assert.equal(String(sentMsgs[1].segments.find((s) => s.type === 'text')?.data.text), '晚上一起看看嘛');
    // 提示词含四选一轻互动说明与 messageId
    assert.ok(receivedPrompts[0].includes('qq_react_emoji'));
    assert.ok(receivedPrompts[0].includes('messageId=ev_wave_2'));

    // 3) 热聊升温窗口：尽管冷却设为 5 分钟，另一位群友立刻接话依然触发续聊
    await engine.ingestMessage({
      eventId: 'ev_hot_1',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000011',
      channelName: '拟人群',
      senderId: '88003',
      senderName: '阿茶',
      text: '算我一个！去哪吃夜宵',
      mentionsBot: false,
      repliesToBot: false,
      timestamp: Date.now() + 300,
    });
    await new Promise((r) => setTimeout(r, 200));
    assert.equal(hostCalls, 2);
    // 近期群聊上下文严格过滤 Agent 自己说过的话（不重复喂「你(刚才说)」）
    assert.equal(receivedPrompts[1].includes('你(刚才说)'), false);
    assert.equal(receivedPrompts[1].includes('哈哈我也觉得挺好玩的'), false);

    // 4) 仅本人及原群获准工作流才能触发后台创作。
    engine.setOwnerBinding(acc.accountId, 'private', '100000001');
    engine.updateAccount(acc.accountId, { capabilities: { approvedImageWorkflow: 'test-workflow' } });
    engine.updateSession(sess.sessionId, { overrides: { imageGenEnabled: true } });
    const { detectCreativeDelegationIntent } = await import('../src/adapters/qq-faces.js');
    assert.equal(detectCreativeDelegationIntent('用本地 Krea2 重画一张《晨光先醒》'), true);
    assert.equal(detectCreativeDelegationIntent('帮我转成视频'), true);
    assert.equal(detectCreativeDelegationIntent('感觉怪怪的用了啥画的？'), false);
    assert.equal(detectCreativeDelegationIntent('我老婆发了，评价下'), false);

    await engine.ingestMessage({
      eventId: 'ev_creative_subagent',
      accountId: acc.accountId,
      adapterKind: 'onebot-v11',
      channelType: 'group',
      channelId: '200000011',
      channelName: '拟人群',
      senderId: '100000001',
      senderName: '阿尼姆斯',
      text: '用 Krea2 重画一张《晨光先醒》',
      mentionsBot: true,
      repliesToBot: false,
      timestamp: Date.now() + 600,
    });
    await new Promise((r) => setTimeout(r, 200));
    assert.ok(receivedPrompts[receivedPrompts.length - 1].includes('必须派生后台子代理'));
    assert.ok(receivedPrompts[receivedPrompts.length - 1].includes('sessionId=' + sess.sessionId));

    const [task] = engine.getSnapshot().tasks;
    assert.equal(task.origin, 'delegated');
    assert.ok(receivedPrompts.at(-1)?.includes('deliveryId=' + task.taskId));
    const subTextRes = await engine.sendToolTextToSession(sess.sessionId, '本次未生成可交付的作品。', task.taskId);
    assert.equal(subTextRes.ok, true);

    await engine.disconnectAccountAdapter(acc.accountId);
  } finally {
    for (const c of obServer.clients) c.terminate();
    obServer.close();
    dshServer.closeAllConnections?.();
    dshServer.close();
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
});

function message(accountId: string, eventId: string, text: string, senderId = '8100') {
  return { accountId, eventId, text, senderId, adapterKind: 'onebot-v11' as const,
    channelType: 'group' as const, channelId: '10001', channelName: '共用群',
    senderName: '本地用例', mentionsBot: true, repliesToBot: false, timestamp: Date.now() };
}

async function isolatedFiles(t: import('node:test').TestContext) {
  const fs = await import('node:fs');
  const path = await import('node:path');
  const os = await import('node:os');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dss-bridge-delivery-'));
  const cleanup: Array<() => void | Promise<void>> = [];
  t.after(async () => {
    assert.equal(path.dirname(dir), os.tmpdir());
    assert.ok(!fs.lstatSync(dir).isSymbolicLink());
    for (const fn of cleanup) await fn();
    for (const file of ['state.json', 'dedupe-receipts.json', 'sample.png']) {
      const p = path.join(dir, file);
      if (fs.existsSync(p) && fs.lstatSync(p).isFile()) fs.unlinkSync(p);
    }
    fs.rmdirSync(dir);
  });
  return { fs, cleanup, state: path.join(dir, 'state.json'), journal: path.join(dir, 'dedupe-receipts.json'), image: path.join(dir, 'sample.png') };
}

test('旧配置迁移和双机器人同号隔离，移除最后一名成员不扩大范围', async t => {
  const { fs, state } = await isolatedFiles(t);
  const engine = new DSSQQBridgeEngine({ enableTestFixtures: true, stateFilePath: state, pacingTimeScale: 0 });
  const a = 'bot_estrella_main';
  const b = engine.addAccount({ adapterKind: 'sandbox', botSelfId: '800002', botDisplayName: '乙',
    driverId: 'dsh-desktop', agentName: '第二位', remark: '乙号', soulId: null }).accountId;
  const group = engine.createManualSession({ accountId: b, channelType: 'group', channelId: '10001', name: '乙群' })!;
  const dm = engine.createManualSession({ accountId: b, channelType: 'private', channelId: '100000001', name: '乙私聊' })!;
  engine.updateSession(group.sessionId, { open: true, allowedMembers: ['8100'] });
  engine.updateSession(dm.sessionId, { open: true });
  const raw = JSON.parse(fs.readFileSync(state, 'utf8'));
  for (const s of raw.sessions) {
    s.sessionId = s.channelType + ':' + s.channelId;
    delete s.memberScope;
  }
  for (const bnd of raw.hostBindings) bnd.sessionId = bnd.sessionId.split(':').slice(1).join(':');
  raw.hostBindings.push({ ...raw.hostBindings[0], accountId: undefined, hostSessionId: '无归属记录' });
  fs.writeFileSync(state, JSON.stringify(raw));
  const restored = new DSSQQBridgeEngine({ enableTestFixtures: true, stateFilePath: state, pacingTimeScale: 0 });
  const first = restored.getSnapshot().sessions.find(s => s.accountId === a && s.channelId === '10001')!;
  const second = restored.getSnapshot().sessions.find(s => s.accountId === b && s.channelId === '10001')!;
  assert.equal(first.memberScope, 'all');
  assert.equal(second.memberScope, 'selected');
  assert.notEqual(first.sessionId, second.sessionId);
  assert.equal(restored.updateSession('group:10001', { open: false }), null);
  assert.equal(restored.updateSession('private:100000001', { open: false }), null);
  assert.equal(restored.getSnapshot().sessions.some(s => s.hostBinding.hostSessionId === '无归属记录'), false);
  assert.equal((await restored.bindHostSession(second.sessionId, first.hostBinding.hostSessionId!)).ok, false);
  restored.updateSession(second.sessionId, { allowedMembers: [] });
  assert.equal((await restored.ingestMessage(message(b, 'same', '乙测试'))).accepted, false);
  assert.equal((await restored.ingestMessage(message(a, 'same', '甲测试'))).accepted, true);
  const after = new DSSQQBridgeEngine({ enableTestFixtures: true, stateFilePath: state, pacingTimeScale: 0 });
  assert.equal(after.getSnapshot().sessions.find(s => s.sessionId === second.sessionId)?.memberScope, 'selected');
  assert.equal((await after.ingestMessage(message(b, 'empty', '没有成员'))).accepted, false);
  after.updateSession(second.sessionId, { memberScope: 'all' });
  assert.equal((await after.ingestMessage(message(b, 'all', '显式开放'))).accepted, true);
  for (const accountId of [a, b]) {
    assert.equal((await after.ingestMessage({ ...message(accountId, 'dm', '私聊', '100000001'),
      channelType: 'private', channelId: '100000001' })).accepted, true);
  }
  const dms = after.getSnapshot().sessions.filter(s => s.channelType === 'private');
  assert.equal(new Set(dms.map(s => s.hostBinding.hostSessionId)).size, 2);
});

async function creativeFixture(t: import('node:test').TestContext) {
  const http = await import('node:http');
  const files = await isolatedFiles(t);
  files.fs.writeFileSync(files.image, samplePicture());
  const created = new Set<string>();
  const root = join(dirname(files.state), 'delivery-output');
  const fileFor = (id: string) => join(root, id, 'sample.png');
  const stage = (id: string, leaf = 'sample.png', data = samplePicture()) => {
    const dir = join(root, id);
    files.fs.mkdirSync(dir, { recursive: true });
    const file = join(dir, leaf);
    files.fs.writeFileSync(file, data);
    created.add(file);
    return file;
  };
  files.cleanup.push(() => {
    const dirs = new Set<string>();
    for (const file of created) {
      assert.equal(dirname(dirname(file)), root);
      assert.ok(!files.fs.lstatSync(dirname(file)).isSymbolicLink() && files.fs.lstatSync(file).isFile());
      files.fs.unlinkSync(file);
      dirs.add(dirname(file));
    }
    for (const dir of dirs) files.fs.rmdirSync(dir);
    if (created.size) files.fs.rmdirSync(root);
  });
  const gateway = await loopbackGateway();
  const prompts: string[] = [];
  let sequence = 0;
  const controls = { onTurn: (_: string): void | Promise<void> => {}, text: '收到', cancels: 0 };
  const host = http.createServer(async (req, res) => {
    if (req.url?.endsWith('/cancel')) {
      controls.cancels++;
      return res.end(JSON.stringify({ ok: true, cancelled: true }));
    }
    if (req.url === '/sessions') return res.end(JSON.stringify({ ok: true, hostSessionId: 'local-' + ++sequence }));
    if (req.url?.endsWith('/turn-stream') || req.url?.endsWith('/turn')) {
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c);
      const parsedBody = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { text?: string; contextBlocks?: string[] };
      const prompt = [...(parsedBody.contextBlocks || []), parsedBody.text || ''].join('\n');
      prompts.push(prompt);
      await controls.onTurn(prompt);
      if (req.url.endsWith('/turn-stream')) {
        res.writeHead(200, { 'Content-Type': 'text/event-stream' });
        return res.end('data: ' + JSON.stringify({ type: 'done', replyText: controls.text }) + '\n\n');
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ ok: true, replyText: controls.text }));
    }
    res.end(JSON.stringify({ ok: true, sessionControllerReady: true, supportsTurnStream: true }));
  });
  await new Promise<void>(resolve => host.listen(0, '127.0.0.1', resolve));
  const engine = new DSSQQBridgeEngine({ pacingTimeScale: 0, stateFilePath: files.state });
  const account = engine.addAccount({ adapterKind: 'onebot-v11', botSelfId: '300000001', botDisplayName: '回环',
    driverId: 'dsh-desktop-connector', agentName: '模拟宿主', remark: '测试号', soulId: null });
  const a = account.accountId;
  files.cleanup.unshift(async () => {
    await engine.disconnectAccountAdapter(a);
    gateway.close();
    host.closeAllConnections();
    host.close();
  });
  engine.updateRealDriverConfig('dshConnector', { endpointUrl: 'http://127.0.0.1:' + (host.address() as { port: number }).port });
  await gateway.connect(engine, a);
  engine.setOwnerBinding(a, 'private', '8100');
  engine.updateAccount(a, { capabilities: { approvedImageWorkflow: '本地测试' } });
  const session = engine.createManualSession({ accountId: a, channelType: 'group', channelId: '10001', name: '共用群' })!;
  const sid = session.sessionId;
  engine.updateSession(sid, { open: true, overrides: { imageGenEnabled: true, waitMode: 'immediate', reactionOnMention: false } });
  const request = async (id: string) => {
    await engine.ingestMessage(message(a, id, '请帮我画一张星河，登记标记 ' + id));
    const task = engine.getSnapshot().tasks.find(t => t.replyToEventId === id)!;
    assert.equal(task.origin, 'delegated');
    assert.ok(prompts.at(-1)?.includes(task.taskId));
    return task;
  };
  const submit = (deliveryId: string) => engine.sendToolMediaToSession({ sessionId: sid, deliveryId, kind: 'image', filePath: stage(deliveryId) });
  return { ...files, engine, a, sid, gateway, controls, prompts, request, submit, stage, fileFor };
}

test('撤回清理引用与群上下文，宿主执行中和后台完成前均可拦截', async t => {
  const { engine, a, sid, gateway, controls, prompts, request, submit } = await creativeFixture(t);
  await engine.ingestMessage(message(a, 'prior', '待撤回的原句'));
  assert.ok(engine.handleMessageRecall(sid, 'prior'));
  await engine.ingestMessage({ ...message(a, 'reply', '这句呢'), quotedMessage: {
    channelId: '10001', senderId: '8100', senderName: '发起者', messageId: 'prior', text: '待撤回的原句' } });
  assert.equal(prompts.at(-1)?.includes('待撤回的原句'), false);
  const before = gateway.sent.length;
  controls.onTurn = () => { engine.handleMessageRecall(sid, 'during'); };
  await engine.ingestMessage(message(a, 'during', '正在生成回复的消息'));
  assert.equal(gateway.sent.length, before);
  controls.onTurn = () => {};
  const task = await request('withdrawn');
  engine.handleMessageRecall(sid, 'withdrawn');
  assert.equal((await submit(task.taskId)).status, 'blocked');
  assert.equal(gateway.sent.length, before + 1);
});

test('后台派发、身份与原会话核验，撤权、换绑、口头和本机叫停后迟到成品不外发', async t => {
  const { engine, a, sid, gateway, prompts, request, submit, fs, image, journal } = await creativeFixture(t);
  await engine.ingestMessage(message(a, 'friend', '请帮我画一张', '999'));
  assert.equal(prompts.at(-1)?.includes('必须派生后台子代理'), false);
  assert.equal(engine.getSnapshot().tasks.length, 0);
  const one = await request('cancel-local');
  engine.cancelTask(one.taskId);
  const count = gateway.sent.length;
  assert.equal((await submit(one.taskId)).ok, false);
  assert.equal((await engine.sendToolTextToSession(sid, '迟到的结果', one.taskId)).ok, false);
  assert.equal(gateway.sent.length, count);
  const two = await request('cancel-qq');
  await engine.ingestMessage(message(a, 'stop', '别发了'));
  assert.equal((await submit(two.taskId)).ok, false);
  const three = await request('different');
  const other = engine.createManualSession({ accountId: a, channelType: 'group', channelId: '333', name: '另一群' })!;
  engine.updateSession(other.sessionId, { open: true });
  assert.equal((await engine.sendToolTextToSession(other.sessionId, '错发', three.taskId)).status, 'blocked');
  engine.removeOwnerBinding(a, 'private');
  engine.setOwnerBinding(a, 'private', '8100');
  assert.equal((await submit(three.taskId)).ok, false);
  const four = await request('rebind');
  engine.resetHostSession(sid);
  assert.equal((await submit(four.taskId)).ok, false);
  const five = await request('permission');
  engine.updateSession(sid, { overrides: { imageGenEnabled: false } });
  engine.updateSession(sid, { overrides: { imageGenEnabled: true } });
  assert.equal((await submit(five.taskId)).ok, false);
  const first = await request('first-quote');
  const second = await request('second-quote');
  await engine.ingestMessage({ ...message(a, 'quote-stop', '这张图别发了'), quotedMessage: {
    messageId: 'first-quote', channelId: '10001', senderId: '8100', senderName: '本人', text: '第一件' } });
  assert.equal((await submit(first.taskId)).ok, false);
  assert.equal((await submit(second.taskId)).ok, true);
  const queued = engine.ingestMessage(message(a, 'before-dispatch', '帮我画一张在排队的图'));
  await engine.ingestMessage(message(a, 'early-stop', '别发了'));
  await queued;
  assert.equal(engine.getSnapshot().tasks.find(t => t.replyToEventId === 'before-dispatch')?.progress, 'cancelled');
  assert.ok(fs.existsSync(image));
  assert.equal(fs.readFileSync(journal, 'utf8').includes('登记标记'), false);
});

test('发送先交出时叫停如实返回，重复完工、断线和重连不重发，回执按原编号复核', async t => {
  const { engine, a, gateway, request, submit, sid, state } = await creativeFixture(t);
  const one = await request('race');
  const count = gateway.sent.length;
  gateway.responses.push('wait');
  const pending = submit(one.taskId);
  for (let i = 0; i < 80 && gateway.sent.length === count; i++) await delay(5);
  assert.equal(engine.cancelTask(one.taskId)?.deliveryStatus, 'sending');
  assert.equal((await submit(one.taskId)).ok, false);
  for (let i = 0; i < 40 && gateway.sent.length === count; i++) await delay(5);
  gateway.release();
  assert.equal((await pending).status, 'accepted');
  assert.equal(engine.cancelTask(one.taskId)?.deliveryStatus, 'accepted');
  assert.equal(gateway.sent.length, count + 1);
  const two = await request('failed');
  gateway.responses.push('failed');
  assert.equal((await engine.sendToolTextToSession(sid, '生成失败', two.taskId)).status, 'failed');
  const three = await request('missing');
  gateway.responses.push('missing');
  assert.equal((await submit(three.taskId)).status, 'unknown');
  assert.equal((await submit(three.taskId)).ok, false);
  const four = await request('partial');
  gateway.responses.push('partial');
  assert.equal((await engine.sendToolTextToSession(sid, '未取到作品', four.taskId)).status, 'unknown');
  const originalId = String(gateway.sent.length + 500);
  const five = await request('lost');
  gateway.responses.push('lost');
  assert.equal((await submit(five.taskId)).status, 'unknown');
  const total = gateway.sent.length;
  await gateway.connect(engine, a);
  assert.deepEqual(gateway.queries, [originalId]);
  assert.equal(engine.getSnapshot().tasks.find(t => t.taskId === four.taskId)?.deliveryStatus, 'accepted');
  assert.equal(engine.getSnapshot().tasks.find(t => t.taskId === five.taskId)?.deliveryStatus, 'unknown');
  assert.equal((await submit(five.taskId)).ok, false);
  assert.equal(gateway.sent.length, total);
  const six = await request('restart');
  const restarted = new DSSQQBridgeEngine({ stateFilePath: state });
  assert.equal(restarted.getSnapshot().tasks.find(t => t.taskId === six.taskId)?.deliveryStatus, 'cancelled');
});

test('实际 stdio QQ 工具经本机 HTTP 和模拟网关交付，缺编号、重复完工和本机停投不发件', async t => {
  const { engine, sid, gateway, request, image, stage } = await creativeFixture(t);
  const { createBridgeHttpServer } = await import('../src/server/http-server.js');
  const { spawn } = await import('node:child_process');
  const { fileURLToPath } = await import('node:url');
  const bridge = createBridgeHttpServer(engine);
  await new Promise<void>(resolve => bridge.listen(0, '127.0.0.1', resolve));
  t.after(() => { bridge.closeAllConnections(); bridge.close(); });
  const url = 'http://127.0.0.1:' + (bridge.address() as { port: number }).port;
  const invoke = async (deliveryId?: string, boundId?: string, boundSession = sid) => {
    const child = spawn(process.execPath, [fileURLToPath(new URL('../src/mcp/qq-mcp-server.js', import.meta.url))], {
      windowsHide: true, env: { DSS_QQ_BRIDGE_URL: url, DSS_QQ_DELIVERY_ID: boundId, DSS_QQ_SESSION_ID: boundSession }, timeout: 8000,
    });
    const result = new Promise<number | null>((resolve, reject) => {
      child.once('error', reject);
      child.once('close', resolve);
    });
    child.stdin.end(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call',
      params: { name: 'qq_send_image', arguments: { sessionId: sid, deliveryId, filePath: deliveryId || boundId ? stage((deliveryId ?? boundId)!) : image } } }) + '\n');
    let output = '';
    for await (const chunk of child.stdout) output += chunk;
    assert.equal(await result, 0);
    return JSON.parse(output).result;
  };
  const one = await request('first-mcp');
  const initial = gateway.sent.length;
  assert.equal((await invoke()).isError, true);
  assert.equal((await invoke(one.taskId)).isError, false);
  assert.equal((await invoke(one.taskId)).isError, true);
  assert.equal(gateway.sent.length, initial + 1);
  const second = await request('stopped-mcp');
  const result = await fetch(url + '/api/tasks/cancel', { method: 'POST', body: JSON.stringify({ taskId: second.taskId }) });
  assert.equal((await result.json() as {ok: boolean}).ok, true);
  assert.equal((await invoke(second.taskId)).isError, true);
  assert.equal(gateway.sent.length, initial + 2);
  const legacy = await request('legacy');
  assert.equal((await invoke(undefined, legacy.taskId, sid + 'other')).isError, true);
  assert.equal((await invoke(legacy.taskId, second.taskId)).isError, true);
  assert.equal((await invoke(undefined, legacy.taskId)).isError, false);
  assert.equal((await invoke(undefined, legacy.taskId)).isError, true);
  assert.equal(gateway.sent.length, initial + 4);
});

test('离线多轮按成员、主题与接入范围试算，提示同群双机器人冲突，虚构停投不读写真实作业', async t => {
  const { engine, sid, gateway, prompts } = await creativeFixture(t);
  const other = engine.addAccount({ adapterKind: 'onebot-v11', botSelfId: '300000002', botDisplayName: '乙号',
    driverId: 'dsh-desktop-connector', agentName: '离线', remark: '离线用例', soulId: null });
  const second = engine.createManualSession({ accountId: other.accountId, channelType: 'group', channelId: '10001', name: '同群' })!;
  for (const id of [sid, second.sessionId]) engine.updateSession(id, { open: true, overrides: {
    participationMode: 'continuous', wakeWordList: ['小鲸'], triggers: { atBot: true, replyBot: true, poke: false, wakeWords: true },
    followUpWindowSec: 90, followUpMaxTurns: 2,
  } });
  const step = { sessionId: sid, senderKey: '甲', senderRole: 'friend' as const, text: '小鲸 #星空# 哪里看流星',
    mentionsBot: false, repliesToBot: false, inFollowUpWindow: false, hasSameGroupQuote: false };
  const rounds = engine.simulateConversation(sid, [
    step,
    { ...step, elapsedSec: 10, text: '#星空# 还有呢' },
    { ...step, senderKey: '乙', text: '#星空# 还有呢' },
    { ...step, text: '#海边# 在哪' },
    { ...step, senderRole: 'owner', text: '帮我画一张流星', mentionsBot: true, targetSessionId: sid },
    { ...step, senderRole: 'owner', text: '别发了', quoteStep: 5, onlyAtEvents: true },
    { ...step, senderRole: 'owner', text: '别发了', quoteStep: 5, mentionsBot: true, targetSessionId: sid },
    { ...step, elapsedSec: 120, text: '#星空# 还有呢' },
  ], true);
  assert.equal(rounds[0].results.length, 2);
  assert.match(rounds[0].conflict, /都可能接话/);
  assert.match(rounds[1].results[0].bridgeDecision.reason, /跟聊/);
  for (const n of [2, 3, 7]) assert.equal(rounds[n].results[0].bridgeDecision.allowed, false);
  assert.equal(rounds[4].conflict, '');
  assert.equal(rounds[5].results[0].bridgeDecision.tag, '接入端不上报');
  assert.match(rounds[6].results[0].taskAndDeliveryPreview, /撤销第 5 轮/);
  assert.equal(engine.getSnapshot().tasks.length + prompts.length + gateway.sent.length, 0);
});

test('真实入口只附同话题和相关成员，引用使用核实的单条本群文字，错引私聊不借用同号任务', async t => {
  const { engine, sid, a, prompts, request, submit } = await creativeFixture(t);
  engine.updateSession(sid, { overrides: { participationMode: 'continuous' } });
  await engine.ingestMessage(message(a, 'p1', '#饮料# 茶水'));
  await engine.ingestMessage(message(a, 'p2', '#星空# 群友的事', '1234'));
  await engine.ingestMessage(message(a, 'p3', '#星空# 露台'));
  await engine.ingestMessage(message(a, 'p4', '#星空# 几点'));
  assert.match(prompts.at(-1)!, /露台/);
  assert.doesNotMatch(prompts.at(-1)!, /茶水|群友的事/);
  const q = { messageId: 'p1', senderName: '本人', senderId: '8100', channelId: '10001', text: '错误正文' };
  await engine.ingestMessage({ ...message(a, 'quoted', '照这段画一张'), quotedMessage: q });
  assert.match(prompts.at(-1)!, /茶水/);
  assert.doesNotMatch(prompts.at(-1)!, /错误正文|群友的事|露台/);
  const original = await request('source');
  const before = prompts.length;
  for (const kind of ['private', 'group'] as const) {
    const invalid = await engine.ingestMessage({ ...message(a, 'wrong-' + kind, '别发了'), quotedMessage: {
      ...q, messageId: 'source', channelType: kind, accountId: kind === 'private' ? a : '另一机器人' } });
    assert.equal(invalid.accepted, false);
  }
  assert.equal(prompts.length, before);
  assert.equal((await submit(original.taskId)).ok, true);
});

test('未派发任务支持查询、指定修改和取消，派发后只能向对应的原宿主回合请求中断', async t => {
  const { engine, sid, a, prompts, controls, submit } = await creativeFixture(t);
  const gate = () => {
    let resolve!: () => void;
    const promise = new Promise<void>(done => { resolve = done; });
    return { resolve, promise };
  };
  const start = gate();
  const release = gate();
  controls.onTurn = async () => { start.resolve(); await release.promise; };
  const ongoing = engine.ingestMessage(message(a, 'initial-job', '请帮我画一张岛屿'));
  await start.promise;
  const next = engine.ingestMessage(message(a, 'next-job', '帮我画一张旧的'));
  const third = engine.ingestMessage(message(a, 'third-job', '帮我画一张不需要的'));
  const [three, two, one] = engine.getSnapshot().tasks;
  assert.equal(one.progress, 'submitted');
  assert.equal(two.progress, 'queued');
  const ref = two.taskId.slice(-8);
  const command = (id: string, text: string, sender = '8100') => engine.ingestMessage(message(a, id, text, sender));
  try {
    assert.match((await command('list', '/tasks')).detail, new RegExp(ref));
    assert.equal((await command('peer', '/cancel ' + ref, '234')).accepted, false);
    assert.equal((await engine.operateTask('different', two.taskId, 'stop')).ok, false);
    assert.match((await command('edit', '/edit ' + ref + ' 帮我画一张冬日')).detail, /已修改/);
    assert.equal((await engine.operateTask(sid, one.taskId, 'edit', '帮我画一张春天')).ok, false);
    assert.match((await command('drop', '/cancel ' + three.taskId.slice(-8))).detail, /未派发/);
    assert.match((await command('cancel', '/cancel ' + one.taskId.slice(-8))).detail, /尚未确认/);
    assert.equal(controls.cancels, 1);
  } finally { release.resolve(); await Promise.all([ongoing, next, third]); }
  assert.equal(prompts.length, 2);
  assert.match(prompts.at(-1)!, /冬日/);
  assert.doesNotMatch(prompts.at(-1)!, /旧的|不需要的/);
  assert.equal((await submit(one.taskId)).ok, false);
  assert.match((await engine.operateTask(sid, two.taskId, 'cancel')).detail, /可能继续生成/);
  assert.equal(controls.cancels, 1);
});

test('多件候选先暂停，指定只停投或恢复后按原许可交件，已停投的原件保留', async t => {
  const { engine, sid, a, request, submit, fs, fileFor } = await creativeFixture(t);
  const one = await request('choose-a');
  const two = await request('choose-b');
  assert.match((await engine.ingestMessage(message(a, 'hold-group', '别发了'))).detail, /暂停 2 件/);
  assert.equal((await submit(one.taskId)).ok, false);
  await engine.ingestMessage(message(a, 'choose-1', '/hold ' + one.taskId.slice(-8)));
  await engine.ingestMessage(message(a, 'choose-2', '/resume ' + two.taskId.slice(-8)));
  assert.equal((await submit(one.taskId)).ok, false);
  assert.equal((await submit(two.taskId)).ok, true);
  assert.ok(fs.existsSync(fileFor(one.taskId)));
  assert.equal((await engine.operateTask(sid, one.taskId, 'resume')).ok, false);
});

test('媒体核验阻止错误来源、截断、超限和版本变化，外发副本无路径和私有参数，核验期间仍可停投', async t => {
  const { engine, sid, gateway, request, stage, fs, image } = await creativeFixture(t);
  const one = await request('media-check');
  const two = await request('other-job');
  const initial = gateway.sent.length;
  const send = (filePath: string, selectedVersion?: string) => engine.sendToolMediaToSession({
    sessionId: sid, deliveryId: one.taskId, kind: 'image', filePath, selectedVersion,
  });
  assert.equal((await send(image)).ok, false);
  assert.equal((await send(stage(two.taskId))).ok, false);
  assert.equal((await send(stage(one.taskId, 'cut.png', samplePicture().subarray(0, -4)))).ok, false);
  assert.equal((await send(stage(one.taskId, 'fake.png', sampleVoice()))).ok, false);
  assert.equal((await send(stage(one.taskId, 'huge.png', Buffer.alloc(16 * 1024 * 1024 + 1)))).ok, false);
  const chosen = stage(one.taskId, 'chosen.png');
  assert.equal((await send(chosen, '0'.repeat(64))).ok, false);
  assert.equal(gateway.sent.length, initial);
  const version = createHash('sha256').update(samplePicture()).digest('hex');
  assert.equal((await send('chosen.png', version)).ok, true);
  assert.deepEqual(fs.readFileSync(chosen), samplePicture());
  const segment = (gateway.sent.at(-1)!.message as Array<{data: { file: string }}>)[0];
  assert.ok(segment.data.file.startsWith('base64://'));
  assert.equal(Buffer.from(segment.data.file.slice(9), 'base64').includes('private'), false);
  assert.equal(engine.getSnapshot().tasks.find(t => t.taskId === one.taskId)?.selectedVersion, version);
  const pending = engine.sendToolMediaToSession({ sessionId: sid, deliveryId: two.taskId, kind: 'image', filePath: stage(two.taskId) });
  engine.cancelTask(two.taskId);
  assert.equal((await pending).ok, false);
  assert.equal(gateway.sent.length, initial + 1);
});

test('FFmpeg 隔离转码保留一条音轨及原时长，清除元数据，拒绝缺帧或多个音轨和声称是语音的纯视频', async t => {
  const { execFileSync } = await import('node:child_process');
  const { engine, a, sid, gateway, fs, stage } = await creativeFixture(t);
  const dir = process.env.DSS_QQ_FFMPEG_DIR;
  const tool = (name: string) => dir ? join(dir, name + (process.platform === 'win32' ? '.exe' : '')) : name;
  const options = { windowsHide: true, timeout: 10_000 };
  try {
    for (const name of ['ffmpeg','ffprobe']) execFileSync(tool(name), ['-version'], options);
  } catch (error) {
    if (dir || (error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    t.skip('未配置 FFmpeg/FFprobe，无法验证转码');
    return;
  }
  engine.updateAccount(a, { capabilities: { approvedVideoWorkflow: '测试视频' } });
  engine.updateSession(sid, { overrides: { videoGenEnabled: true } });
  await engine.ingestMessage(message(a, 'video', '请做个视频'));
  const job = engine.getSnapshot().tasks[0];
  const render = (name: string, audio: number) => {
    const file = stage(job.taskId, name, Buffer.alloc(0));
    execFileSync(tool('ffmpeg'), ['-v','error','-nostdin','-y','-f','lavfi','-i','color=c=green:s=64x64:r=8:d=0.5',
      '-f','lavfi','-i','anullsrc=r=24000:cl=mono:d=0.5','-map','0:v', ...Array.from({length:audio}, () => ['-map','1:a']).flat(),
      '-c:v','libx264','-c:a','aac','-f','mp4','-metadata','comment=C:/private/render settings', file], options);
    return file;
  };
  const good = render('movie.mp4', 1);
  const original = fs.readFileSync(good);
  assert.ok(original.includes('C:/private'));
  const deliver = (filePath: string) => engine.sendToolMediaToSession({ sessionId: sid, deliveryId: job.taskId, kind: 'video', filePath });
  assert.equal((await deliver(stage(job.taskId, 'cut.mp4', original.subarray(0,-12)))).ok, false);
  assert.equal((await deliver(render('two.mp4', 2))).ok, false);
  const captions = stage(job.taskId, 'script.srt', Buffer.from('1\n00:00:00,050 --> 00:00:00,450\n试镜\n'));
  const subtitled = stage(job.taskId, 'dubbed.mp4', Buffer.alloc(0));
  execFileSync(tool('ffmpeg'), ['-v', 'error', '-nostdin', '-y', '-i', good, '-i', captions,
    '-map', '0:v:0', '-map', '0:a:0', '-map', '1:s:0', '-c', 'copy', '-c:s', 'mov_text', subtitled], options);
  const blocked = await deliver(subtitled);
  assert.equal(blocked.ok, false);
  assert.match(blocked.detail || '', /独立字幕轨/);
  const silent = render('silent.m4a', 0);
  await assert.rejects(prepareMedia({ kind: 'voice', directory: dirname(good), filePath: silent, asFile: false }));
  const copy = await prepareMedia({ kind: 'video', directory: dirname(good), filePath: good, asFile: true });
  try {
    assert.notEqual(copy.localPath, good);
    assert.equal(fs.readFileSync(copy.localPath!).includes('C:/private'), false);
    const streams = JSON.parse(execFileSync(tool('ffprobe'), ['-v','error','-show_entries','stream=codec_type,duration',
      '-of','json',copy.localPath!], options).toString()).streams;
    assert.deepEqual(streams.map((s: {codec_type: string}) => s.codec_type), ['video','audio']);
    assert.ok(Math.abs(Number(streams[0].duration) - 0.5) < 0.05);
  } finally { copy.cleanup(); }
  assert.equal(fs.existsSync(copy.localPath!), false);
  const before = gateway.sent.length;
  const sent = await deliver(good);
  assert.equal(sent.ok, true, sent.detail);
  assert.equal(gateway.sent.length, before + 1);
  assert.deepEqual(fs.readFileSync(good), original);
});

test('表情工具只认可当前回合发现的素材，跨会话不可复用，查询结果不返回本地路径', async t => {
  const { engine, a, sid, controls, image, fs, cleanup } = await creativeFixture(t);
  engine.updateStickerSearchConfig({ localFolderPath: dirname(image) });
  const dest = join(dirname(image), 'stickers');
  const other = engine.createManualSession({ accountId: a, channelType: 'group', channelId: '30003', name: '其他群' })!;
  engine.updateSession(other.sessionId, { open: true });
  let lookup = '', stickerId = '', ref = '';
  let rejected = false, cross = false, privatePath = false;
  controls.onTurn = async prompt => {
    const deliveryId = prompt.match(/deliveryId=(turn_[a-z0-9-]+)/)?.[1] || '';
    const scope = { sessionId: sid, deliveryId };
    lookup = deliveryId;
    rejected = !(await engine.collectToolSticker({ ...scope, name: '任意文件', imageUrlOrPath: image })).ok;
    const result = await engine.discoverToolStickers({ ...scope, source: 'local-folder' });
    ref = result.items[0]?.url || '';
    const saved = await engine.collectToolSticker({ ...scope, imageUrlOrPath: ref, name: '本群专用' });
    stickerId = saved.sticker?.id || '';
    privatePath = JSON.stringify([result, saved, engine.searchToolStickers('本群', '', sid, deliveryId)]).includes('sample.png');
    cross = (await engine.sendStickerToSession(other.sessionId, stickerId, deliveryId)).ok;
  };
  cleanup.push(() => {
    if (stickerId) engine.deleteSticker(stickerId);
    if (fs.existsSync(dest)) fs.rmdirSync(dest);
  });
  await engine.ingestMessage(message(a, 'sticker', '查看表情'));
  assert.ok(rejected && !cross && !privatePath && stickerId && ref.startsWith('sticker_'));
  assert.equal((await engine.collectToolSticker({ sessionId: sid, deliveryId: lookup, name: '过期', imageUrlOrPath: ref })).ok, false);
  assert.equal(engine.searchToolStickers('本群').length, 0);
});

test('方案1A：主会话普通回复禁止调用 qq_send_text，仅后台创作 taskId 可放行', async t => {
  const { engine, a, sid, controls, gateway, request } = await creativeFixture(t);
  let mainBlocked: { ok: boolean; status: string; detail: string } | undefined;
  controls.onTurn = async prompt => {
    const deliveryId = prompt.match(/deliveryId=(turn_[a-z0-9-]+)/)?.[1] || '';
    mainBlocked = await engine.sendToolTextToSession(sid, '主会话偷发文字', deliveryId);
  };
  await engine.ingestMessage(message(a, 'normal-chat', '今天天气真好'));
  if (!mainBlocked) assert.fail('expected mainBlocked');
  assert.equal(mainBlocked.ok, false);
  assert.equal(mainBlocked.status, 'blocked');
  assert.match(mainBlocked.detail, /禁止调用 qq_send_text/);

  const task = await request('bg-fail');
  const beforeSent = gateway.sent.length;
  const subRes = await engine.sendToolTextToSession(sid, '后台生图失败通知', task.taskId);
  assert.equal(subRes.ok, true);
  assert.equal(gateway.sent.length, beforeSent + 1);
});

test('DshConnectorDriver 将桥提示与近期群聊拆进 contextBlocks，主消息保持清爽通知格式', async t => {
  const http = await import('node:http');
  const { DshConnectorDriver } = await import('../src/drivers/dsh-connector-driver.js');
  const captured: Array<{ url: string; body: { text?: string; contextBlocks?: string[] } }> = [];
  const server = http.createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const body = chunks.length > 0 ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : {};
    captured.push({ url: req.url || '', body });
    if (req.url === '/sessions' && req.method === 'POST') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, hostSessionId: 'dsh_sess_1' }));
      return;
    }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, replyText: '收到啦' }));
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => { server.closeAllConnections(); server.close(); });
  const port = (server.address() as { port: number }).port;
  const driver = new DshConnectorDriver({ endpointUrl: `http://127.0.0.1:${port}` });
  const res = await driver.runTurn({
    sessionKey: 'group:10001',
    deliveryId: 'turn_test_1',
    channelType: 'group',
    channelId: '10001',
    channelName: '测试群',
    speakerId: '20002',
    speakerDisplayName: '群友A',
    isOwner: false,
    messages: [{ messageId: 'e1', text: '大家好呀', timestamp: Date.now() }],
    recentContext: [{ senderName: '群友B', text: '前面在聊显卡', timestamp: Date.now() - 1000 }],
    emojiPolicy: { style: 'both', frequency: 'frequent', stickerCooldownSec: 12 },
    allowedCapabilities: { voice: true, imagePicker: true, webSearch: false, imageGen: false, videoGen: false },
    allowIntermediateSteps: false,
  });
  assert.equal(res.status, 'completed');
  assert.equal(res.replyText, '收到啦');
  const turnCall = captured.find(c => c.url.endsWith('/turn'));
  assert.ok(turnCall);
  assert.ok(Array.isArray(turnCall!.body.contextBlocks));
  assert.ok(turnCall!.body.contextBlocks!.some(b => b.includes('[QQ桥提示]')));
  assert.ok(turnCall!.body.contextBlocks!.some(b => b.includes('[本群近期公开对话')));
  assert.match(turnCall!.body.text || '', /^【QQ群 · 测试群】/);
  assert.equal((turnCall!.body.text || '').includes('[QQ桥提示]'), false);
  assert.equal((turnCall!.body.text || '').includes('[本群近期公开对话'), false);
});

test('DshConnectorDriver 创建隔离会话时传递 workspaceId、cwd 与可读标题', async t => {
  const http = await import('node:http');
  const { DshConnectorDriver } = await import('../src/drivers/dsh-connector-driver.js');
  const sessionCreates: Array<{ title?: string; cwd?: string; workspaceId?: string }> = [];
  const server = http.createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const body = chunks.length > 0 ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : {};
    if (req.url === '/sessions' && req.method === 'POST') {
      sessionCreates.push(body);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, hostSessionId: `dsh_ws_${sessionCreates.length}` }));
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => { server.closeAllConnections(); server.close(); });
  const port = (server.address() as { port: number }).port;
  const driver = new DshConnectorDriver({ endpointUrl: `http://127.0.0.1:${port}` });
  const ensured = await driver.ensureSession('bot_1:private:100', null, 'C:\\Workspace\\QQ', 'ws_qq_1', 'QQ · 好友A');
  assert.equal(ensured.hostSessionId, 'dsh_ws_1');
  assert.deepEqual(sessionCreates[0], {
    title: 'QQ · 好友A',
    workspaceId: 'ws_qq_1',
    cwd: 'C:\\Workspace\\QQ',
  });
});

test('searchToolStickers 支持中文情绪同义词与兜底抽样，且同轮过渡句与终稿规范化去重不发两次', async t => {
  const { engine, a, sid, controls, gateway, image, fs, cleanup } = await creativeFixture(t);
  const imported = engine.importStickersFromBuffers({
    files: [{ filename: '10N01_猫猫搓手.png', dataBase64: fs.readFileSync(image).toString('base64') }],
  });
  assert.equal(imported.added, 1);
  const stickerId = engine.searchStickers('10N01_猫猫搓手')[0]?.id;
  const stickerDir = join(dirname(image), 'stickers');
  cleanup.push(() => {
    if (stickerId) engine.deleteSticker(stickerId);
    if (fs.existsSync(stickerDir)) fs.rmSync(stickerDir, { recursive: true, force: true });
  });

  // 同义词与兜底命中（不再因字面不完全匹配返回空）
  const byGreeting = engine.searchToolStickers('打招呼', '活泼');
  assert.ok(byGreeting.length >= 1);
  assert.equal(byGreeting[0].name, '10N01_猫猫搓手');
  const byFallback = engine.searchToolStickers('完全不存在的词', '未知情绪');
  assert.ok(byFallback.length >= 1);

  // 同轮过渡句与终稿仅差末尾句号时，去重只发一次
  const http = await import('node:http');
  const dshDupServer = http.createServer(async (req, res) => {
    const url = req.url || '';
    if (req.method === 'POST' && url === '/sessions') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, hostSessionId: 'dsh_dup_sess' }));
      return;
    }
    if (req.method === 'POST' && url.includes('/turn-stream')) {
      res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
      res.write(`data: ${JSON.stringify({ type: 'step', seq: 1, text: '这条我不敢乱答。等有准信再说，别拿传言糊你。' })}\n\n`);
      res.write(`data: ${JSON.stringify({ type: 'done', replyText: '这条我不敢乱答。等有准信再说，别拿传言糊你' })}\n\n`);
      res.end();
      return;
    }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, sessionControllerReady: true, supportsTurnStream: true }));
  });
  await new Promise<void>(resolve => dshDupServer.listen(0, '127.0.0.1', resolve));
  t.after(() => { dshDupServer.closeAllConnections(); dshDupServer.close(); });
  const dupPort = (dshDupServer.address() as { port: number }).port;
  engine.updateRealDriverConfig('dshConnector', { endpointUrl: `http://127.0.0.1:${dupPort}` });
  engine.resetHostSession(sid);
  const beforeCount = gateway.sent.length;
  controls.onTurn = () => {};
  await engine.ingestMessage(message(a, 'dup-msg-1', '是真的吗'));
  assert.equal(gateway.sent.length, beforeCount + 1);
});

test('deleteSessions 清理本地会话规则与宿主绑定，不误删同账号下其他会话', async t => {
  const { engine, a, sid } = await creativeFixture(t);
  const keep = engine.createManualSession({
    accountId: a,
    channelType: 'private',
    channelId: '998877',
    name: '保留私聊',
  })!;
  const drop = engine.createManualSession({
    accountId: a,
    channelType: 'group',
    channelId: '556677',
    name: '待删群聊',
  })!;
  const res = engine.deleteSessions([drop.sessionId]);
  assert.equal(res.deletedCount, 1);
  assert.deepEqual(res.deletedIds, [drop.sessionId]);
  const snap = engine.getSnapshot();
  assert.equal(snap.sessions.some(s => s.sessionId === drop.sessionId), false);
  assert.equal(snap.sessions.some(s => s.sessionId === keep.sessionId), true);
  assert.equal(snap.sessions.some(s => s.sessionId === sid), true);
});
