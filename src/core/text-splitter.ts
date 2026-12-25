/**
 * 长消息按语义分段工具
 * - 优先按段落（空行）切分，其次按中英文句末标点切分
 * - 保护围栏代码块（```...```）与 URL 不被硬切
 */
export function splitTextSemantically(text: string, targetChars = 220): string[] {
  const trimmed = text.trim();
  if (!trimmed || trimmed.length <= targetChars) return trimmed ? [trimmed] : [];

  // 先将围栏代码块抽出作为不可拆分的原子块
  const blocks: Array<{ text: string; atomic: boolean }> = [];
  const fenceRegex = /```[\s\S]*?```/g;
  let last = 0;
  for (const m of trimmed.matchAll(fenceRegex)) {
    const idx = m.index ?? 0;
    if (idx > last) {
      blocks.push({ text: trimmed.slice(last, idx), atomic: false });
    }
    blocks.push({ text: m[0], atomic: true });
    last = idx + m[0].length;
  }
  if (last < trimmed.length) {
    blocks.push({ text: trimmed.slice(last), atomic: false });
  }

  const pieces: string[] = [];
  for (const blk of blocks) {
    if (blk.atomic) {
      pieces.push(blk.text.trim());
      continue;
    }
    const paras = blk.text.split(/\n{2,}/).map((p) => p.trim()).filter(Boolean);
    for (const para of paras) {
      if (para.length <= targetChars) {
        pieces.push(para);
        continue;
      }
      // 按句末标点切分（避免切破 URL）
      const sentences = para.match(/[^。！？!?;\n]+[。！？!?;\n]*/g) ?? [para];
      let cur = '';
      for (const s of sentences) {
        if (cur && cur.length + s.length > targetChars) {
          pieces.push(cur.trim());
          cur = s;
        } else {
          cur += s;
        }
      }
      if (cur.trim()) pieces.push(cur.trim());
    }
  }

  // 合并过短的相邻普通片段，避免发出一堆 5 字碎条
  const merged: string[] = [];
  for (const p of pieces) {
    if (
      merged.length > 0 &&
      !p.startsWith('```') &&
      !merged[merged.length - 1].endsWith('```') &&
      merged[merged.length - 1].length + p.length + 2 <= targetChars
    ) {
      merged[merged.length - 1] = `${merged[merged.length - 1]}\n\n${p}`;
    } else {
      merged.push(p);
    }
  }
  return merged;
}
