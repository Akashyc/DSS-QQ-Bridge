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
