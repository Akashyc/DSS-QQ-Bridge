/**
 * QQ 经典系统表情（小黄脸）双向映射与 OneBot v11 消息段解析器
 * - 入站：将 OneBot `{ type: 'face', data: { id } }` 转为宿主可读的 `[QQ表情:名称]`
 * - 出站：将宿主输出的 `[表情:狗头]` / `[表情: 微笑]` / `[QQ表情:捂脸]` / `[face:179]`
 *   无缝拆分为混合的 `text` 与 `{ type: 'face', data: { id } }` OneBot v11 消息段
 */

export const QQ_FACE_ID_TO_NAME: Record<string, string> = {
  '0': '惊讶',
  '1': '撇嘴',
  '2': '色',
  '3': '发呆',
  '4': '得意',
  '5': '流泪',
  '6': '害羞',
  '7': '闭嘴',
  '8': '睡',
  '9': '大哭',
  '10': '尴尬',
  '11': '发怒',
  '12': '调皮',
  '13': '呲牙',
  '14': '微笑',
  '15': '难过',
  '16': '酷',
  '18': '抓狂',
  '19': '吐',
  '20': '偷笑',
  '21': '可爱',
  '22': '白眼',
  '23': '傲慢',
  '24': '饥饿',
  '25': '困',
  '26': '惊恐',
  '27': '流汗',
  '28': '憨笑',
  '29': '悠闲',
  '30': '奋斗',
  '31': '咒骂',
  '32': '疑问',
  '33': '嘘',
  '34': '晕',
  '36': '衰',
  '37': '骷髅',
  '38': '敲打',
  '39': '再见',
  '41': '发抖',
  '42': '爱情',
  '43': '跳跳',
  '46': '猪头',
  '49': '拥抱',
  '53': '蛋糕',
  '54': '闪电',
  '55': '炸弹',
  '56': '刀',
  '59': '便便',
  '60': '咖啡',
  '63': '玫瑰',
  '64': '凋谢',
  '66': '爱心',
  '67': '心碎',
  '69': '礼物',
  '74': '太阳',
  '75': '月亮',
  '76': '赞',
  '77': '踩',
  '78': '握手',
  '79': '胜利',
  '85': '飞吻',
  '86': '怄火',
  '89': '西瓜',
  '96': '冷汗',
  '97': '擦汗',
  '98': '抠鼻',
  '99': '鼓掌',
  '100': '糗大了',
  '101': '坏笑',
  '102': '左哼哼',
  '103': '右哼哼',
  '104': '哈欠',
  '105': '鄙视',
  '106': '委屈',
  '107': '快哭了',
  '108': '阴险',
  '109': '亲亲',
  '110': '吓',
  '111': '可怜',
  '112': '菜刀',
  '113': '啤酒',
  '118': '抱拳',
  '119': '勾引',
  '120': '拳头',
  '121': '差劲',
  '123': 'NO',
  '124': 'OK',
  '125': '转圈',
  '129': '激动',
  '172': '斜眼笑',
  '173': '泪奔',
  '174': '无奈',
  '175': '卖萌',
  '176': '小纠结',
  '177': '喷血',
  '178': '斜眼',
  '179': '狗头',
  '180': '惊喜',
  '181': '骚扰',
  '182': '笑哭',
  '183': '我最美',
  '187': '加油',
  '264': '捂脸',
  '265': '托腮',
  '266': '哦哟',
  '267': '头秃',
  '268': '问号脸',
  '269': '暗中观察',
  '270': 'emm',
  '271': '吃瓜',
  '272': '沧桑',
  '277': '汪汪',
  '281': '敬礼',
  '282': '狂笑',
  '283': '面无表情',
  '285': '摸鱼',
  '286': '魔鬼笑',
  '287': '哦',
  '288': '请',
  '289': '睁眼',
  '290': '敲开心',
  '293': '震惊',
  '294': '让我康康',
  '295': '摸锦鲤',
  '297': '无眼笑',
  '307': '喵喵',
  '311': '打call',
  '314': '嗑到了',
  '318': '比心',
  '319': '庆祝',
  '320': '拒绝',
  '321': '嫌弃',
  '324': '吃糖',
  '329': '裂开',
  '330': '无语',
};

/** 常见别名补充（如 doge / 点赞 / 抱抱 / 哭笑） */
const FACE_ALIASES: Record<string, string> = {
  doge: '179',
  狗头: '179',
  点赞: '76',
  强: '76',
  抱抱: '49',
  哭笑: '182',
  破涕为笑: '182',
  捂脸笑: '264',
  滑稽: '178',
  奸笑: '108',
  开心: '28',
  大笑: '282',
  害羞笑: '6',
  比心心: '318',
  爱心心: '66',
  生气: '11',
  思考: '32',
  问号: '268',
  疑惑: '32',
  猫猫: '307',
  狗狗: '277',
  ok: '124',
  no: '123',
};

const NAME_TO_FACE_ID = new Map<string, string>();
for (const [id, name] of Object.entries(QQ_FACE_ID_TO_NAME)) {
  NAME_TO_FACE_ID.set(name.toLowerCase(), id);
}
for (const [alias, id] of Object.entries(FACE_ALIASES)) {
  NAME_TO_FACE_ID.set(alias.toLowerCase(), id);
}

export function lookupQQFaceId(nameOrId: string): string | null {
  const cleaned = nameOrId.trim().replace(/^#/, '');
  if (!cleaned) return null;
  if (/^\d{1,4}$/.test(cleaned)) return cleaned;
  return NAME_TO_FACE_ID.get(cleaned.toLowerCase()) ?? null;
}

export function formatIncomingQQFace(id: string | number): string {
  const key = String(id);
  const name = QQ_FACE_ID_TO_NAME[key];
  return name ? `[QQ表情:${name}]` : `[QQ表情:#${key}]`;
}

export interface OneBotSegment {
  type: string;
  data: Record<string, string>;
}

/**
 * 将回复文本中的 `[表情:狗头]`、`[表情：微笑]`、`[QQ表情:捂脸]`、`[face:179]`
 * 转为混合的 OneBot v11 text + face 消息段；无法识别的标记保留原样文本不丢失。
 */
export function parseTextWithQQFaces(text: string): OneBotSegment[] {
  const segments: OneBotSegment[] = [];
  const pattern = /\[(?:(?:QQ)?表情|face)\s*[:：]\s*([^\]\r\n]+?)\]/gi;
  let lastIndex = 0;

  for (const match of text.matchAll(pattern)) {
    const idx = match.index ?? 0;
    const rawToken = match[0];
    const target = match[1];
    const faceId = lookupQQFaceId(target);

    if (!faceId) continue;

    if (idx > lastIndex) {
      const chunk = text.slice(lastIndex, idx);
      if (chunk) segments.push({ type: 'text', data: { text: chunk } });
    }
    segments.push({ type: 'face', data: { id: faceId } });
    lastIndex = idx + rawToken.length;
  }

  if (lastIndex < text.length) {
    const tail = text.slice(lastIndex);
    if (tail) segments.push({ type: 'text', data: { text: tail } });
  }

  if (segments.length === 0 && text) {
    segments.push({ type: 'text', data: { text } });
  }
  return segments;
}

/**
 * 当单会话策略禁止使用 QQ 官方小黄脸（如「仅自定义表情库」或「关闭表情」）时，
 * 剥离回复文本里的 `[表情:xxx]` / `[QQ表情:xxx]` / `[face:ID]` 标记。
 */
export function stripQQFaceTags(text: string): string {
  return text
    .replace(/\[(?:(?:QQ)?表情|face)\s*[:：]\s*[^\]\r\n]+?\]/gi, '')
    .replace(/[ \t]{2,}/g, ' ')
    .replace(/[ \t]+\n/g, '\n')
    .trim();
}

/** 将会话生效的表情策略格式化为给宿主的精简规则提示 */
export function formatEmojiPolicyHint(policy?: {
  style: 'both' | 'custom-only' | 'official-only' | 'off';
  frequency: 'off' | 'rare' | 'normal' | 'frequent' | 'always';
  stickerCooldownSec: number;
}): { compactTag: string; fullRule: string } {
  if (!policy) {
    return {
      compactTag: '',
      fullRule: '',
    };
  }
  const styleLabelMap = {
    both: '官方+自定义',
    'custom-only': '仅自定义表情库',
    'official-only': '仅官方小黄脸',
    off: '禁用表情',
  };
  const freqLabelMap = {
    off: '关闭',
    rare: '偶尔(~20%)',
    normal: '适中(~50%)',
    frequent: '高频(~80%)',
    always: '每轮都带(100%)',
  };

  if (policy.style === 'off' || policy.frequency === 'off') {
    return {
      compactTag: '表情=关闭(纯文字)',
      fullRule: '本会话关闭所有表情：请纯文字回复，不要写 [表情:xx]/[face:ID]，也不要调用 qq_send_sticker 发自定义表情包。',
    };
  }

  const styleGuide =
    policy.style === 'custom-only'
      ? '本会话【仅允许自定义表情库】：聊天配表情请调用 qq_search_stickers + qq_send_sticker，严禁写 [表情:xx] 或 [face:ID] 官方小黄脸。'
      : policy.style === 'official-only'
        ? '本会话【仅允许 QQ 官方小黄脸】：可在文字里写 [表情:狗头]/[表情:微笑]/[表情:捂脸] 等系统表情，严禁调用 qq_send_sticker 发自定义表情包。'
        : '本会话允许【QQ 官方小黄脸（[表情:xx]）+ 自定义表情库（qq_search_stickers + qq_send_sticker）】自由搭配。';

  const freqGuideMap = {
    rare: '频率=偶尔（约 20%，克制点缀，每隔 4~5 轮才用一次）',
    normal: '频率=适中（约 50%，情绪到位时自然配一个）',
    frequent: '频率=高频（约 80%，聊天活泼，大多数回复顺手配一个贴合表情）',
    always: '频率=每轮都带（100%，每轮回复都尽量配一个贴合语气的表情）',
  } as const;

  const cooldownGuide =
    policy.stickerCooldownSec > 0 && policy.style !== 'official-only'
      ? `；自定义表情冷却=${policy.stickerCooldownSec}秒`
      : '';

  return {
    compactTag: `表情=${styleLabelMap[policy.style]}/${freqLabelMap[policy.frequency]}`,
    fullRule: `${styleGuide}${freqGuideMap[policy.frequency]}${cooldownGuide}。`,
  };
}

/** 构造「自然参与」无点名插话的群友风格指令（支持四选一轻互动） */
export function formatNaturalAmbientPrompt(
  meta: { activityLevel: 'lurker' | 'casual' | 'lively'; lightStyle: boolean; latestMessageId?: string } | undefined,
  sessionId: string,
): string {
  const level = meta?.activityLevel || 'casual';
  const moodHint =
    level === 'lurker'
      ? '当前人格档位为「潜水观察」：非常克制，只有话题特别戳中你或梗太好接时才冒泡，平时多选 [保持安静]。'
      : level === 'lively'
        ? '当前人格档位为「气氛担当」：群里热闹时乐于接梗捧场、丢合适表情包活跃气氛，但依然简短自然不刷屏。'
        : '当前人格档位为「熟人群友」：像熟悉的朋友一样读空气，接得上就轻松搭一两句，插不上就安静看。';

  const msgIdHint = meta?.latestMessageId ? `（本条 messageId=${meta.latestMessageId}，sessionId=${sessionId}）` : '';
  return [
    `[自然参与机会] 当前群里没人点名你。${moodHint}`,
    `你可以从以下 4 种真人群友反应里任选最自然的一种${msgIdHint}：`,
    `① 顺嘴接一句短话（10~35 字口语，直接写在回复正文即可自动同步到 QQ，严禁调 qq_send_text、严禁客服腔、列提纲或长篇总结；想分 2 条轻气泡可直接换行）；`,
    `② 只丢一张贴合语气的自定义表情包（若本会话允许：调 qq_search_stickers + qq_send_sticker，文字正文直接回 [保持安静] 即可）；`,
    `③ 只给这条消息贴个表情回应（调 qq_react_emoji，如 76=赞/66=爱心/128514=笑哭，文字正文直接回 [保持安静]）；`,
    `④ 觉得没必要打扰或插不上嘴，直接只回复 [保持安静]。`,
  ].join('\n');
}

/** 识别 QQ 消息中是否包含画图/重绘/改图/超分/做视频等耗时创作委托（排除纯聊天评价或询问“用啥画的”） */
export function detectCreativeDelegationIntent(text: string): boolean {
  const clean = text.trim();
  if (!clean) return false;
  // 排除纯询问/讨论/点评（并非让 Agent 动手画）
  if (/(?:用啥画的|什么模型画的|哪个模型画的|画得真好|画得不错|画风好看|评价下|怎么画的|啥意思|礼貌吗)/.test(clean)) {
    return false;
  }
  return /(?:画一?张|画图|照这段画|画个|画幅|帮我画|给我画|来一张|重画|重绘|再画|重新画|改图|修图|P图|p图|换装|生图|出图|超分|放大一下|做个?视频|转成?视频|生成视频|画海报|画立绘|人设图|多视图|跑一张|跑个图|造境)/.test(
    clean,
  );
}

/** 生成强约束指令：要求主 QQ 会话立刻把重创作任务派发给后台子代理，绝不阻塞主聊天会话 */
export function formatCreativeSubagentDirective(sessionId: string, taskId: string): string {
  return [
    '[必须派生后台子代理] 本轮创作由后台执行。只把获准的创作需求和参考材料交给子代理，主会话继续接话。',
    '把原会话 sessionId=' + sessionId + ' 和任务 deliveryId=' + taskId + ' 传给该子代理，不在聊天正文里展示这些编号。',
    '仅选定一个最终版本，请提供方将成品导出到本机获准输出区中以该任务编号命名的目录。不要使用聊天中给出的文件路径。',
    '完工后只提交一次 qq_send_image 或 qq_send_video。确定创作失败时才改用 qq_send_text 通知一次。已停投、未确认或已交出的结果都不要重发。',
    '派发成功才告知对方已交给后台。无法派发时用该任务编号调 qq_send_text 报告失败，并保持主会话安静。',
  ].join('\n');
}
