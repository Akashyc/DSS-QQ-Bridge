import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { promisify } from 'node:util';
import { crc32, deflateSync, inflateSync } from 'node:zlib';

const run = promisify(execFile);
type Kind = 'image' | 'voice' | 'video';
const MiB = 1024 * 1024;
const limit = { image: 16 * MiB, voice: 16 * MiB, video: 32 * MiB };
const png = Buffer.from('89504e470d0a1a0a', 'hex');
const pngEnd = Buffer.from('0000000049454e44ae426082', 'hex');

export class MediaRejected extends Error {}
function check(value: unknown, message = '文件不完整或格式与类型不符'): asserts value {
  if (!value) throw new MediaRejected(message);
}

function pngChunk(type: string, data: Buffer): Buffer {
  const buf = Buffer.alloc(data.length + 12);
  buf.writeUInt32BE(data.length);
  buf.write(type, 4, 'ascii');
  data.copy(buf, 8);
  buf.writeUInt32BE(crc32(buf.subarray(4, -4)), buf.length - 4);
  return buf;
}

/** 普通静态 PNG 不依赖外部工具。校验每块校验和及像素行，仅重建绘制必需的块。 */
function cleanPng(source: Buffer): Buffer | undefined {
  check(source.subarray(0, 8).equals(png) && source.subarray(-12).equals(pngEnd));
  const parts: Buffer[] = [png], pixels: Buffer[] = [];
  let rows = 0, stride = 0;
  for (let i = 8; i < source.length; ) {
    check(i + 12 <= source.length);
    const end = i + source.readUInt32BE(i) + 12;
    check(end <= source.length && source.readUInt32BE(end - 4) === crc32(source.subarray(i + 4, end - 4)));
    const type = source.toString('ascii', i + 4, i + 8);
    const body = source.subarray(i + 8, end - 4);
    if (i === 8) {
      check(type === 'IHDR' && body.length === 13);
      const width = body.readUInt32BE(0);
      rows = body.readUInt32BE(4);
      check(width && rows && width * rows <= 24_000_000, '图片尺寸超出范围');
      const channels = [1, 0, 3, 1, 2, 0, 4][body[9]];
      check(channels && !body[10] && !body[11]);
      if (body[12] || body[8] !== 8 || body[9] === 3) return undefined;
      stride = width * channels + 1;
      parts.push(source.subarray(i, end));
    } else if (type === 'IDAT') pixels.push(body);
    else if (type === 'IEND') check(end === source.length);
    else if (type === 'acTL') throw new MediaRejected('请先选择静态图片或单独导出动画');
    else if (type === 'tRNS') return undefined;
    else check(type === 'PLTE' || /^[a-z]/.test(type));
    i = end;
  }
  check(pixels.length && rows * stride <= 96 * MiB);
  const raw = inflateSync(Buffer.concat(pixels), { maxOutputLength: rows * stride });
  check(raw.length === rows * stride);
  for (let i = 0; i < raw.length; i += stride) check(raw[i] <= 4);
  return Buffer.concat([...parts, pngChunk('IDAT', deflateSync(raw)), pngEnd]);
}

/** PCM 语音只保留格式与样本，不复制 LIST、注释、工程参数和尾部数据。 */
function cleanWav(source: Buffer): Buffer | undefined {
  check(source.toString('ascii', 0, 4) === 'RIFF' && source.toString('ascii', 8, 12) === 'WAVE' &&
    source.readUInt32LE(4) + 8 === source.length);
  let fmt: Buffer | undefined, audio: Buffer | undefined;
  for (let i = 12; i < source.length; ) {
    check(i + 8 <= source.length);
    const type = source.toString('ascii', i, i + 4);
    const end = i + 8 + source.readUInt32LE(i + 4);
    check(end <= source.length);
    if (type === 'fmt ') {
      check(!fmt && end - i >= 24);
      fmt = source.subarray(i + 8, i + 24);
    }
    if (type === 'data') {
      check(!audio);
      audio = source.subarray(i + 8, end);
    }
    i = end + (end % 2);
    check(i <= source.length);
  }
  check(fmt && audio?.length);
  if (fmt.readUInt16LE(0) !== 1 || fmt.readUInt16LE(14) !== 16) return undefined;
  const channels = fmt.readUInt16LE(2);
  const rate = fmt.readUInt32LE(4);
  check([1, 2].includes(channels) && rate >= 8000 && rate <= 192000 && fmt.readUInt16LE(12) === channels * 2 &&
    fmt.readUInt32LE(8) === rate * channels * 2 && audio.length % (channels * 2) === 0, '语音必须有完整可用的音轨');
  const copy = Buffer.alloc(44);
  copy.write('RIFF');
  copy.writeUInt32LE(audio.length + 36, 4);
  copy.write('WAVEfmt ', 8);
  copy.writeUInt32LE(16, 16);
  fmt.copy(copy, 20);
  copy.write('data', 36);
  copy.writeUInt32LE(audio.length, 40);
  return Buffer.concat([copy, audio]);
}

function checkMovie(bytes: Buffer) {
  check(bytes.toString('ascii', 4, 8) === 'ftyp');
  const boxes = new Set<string>();
  for (let i = 0; i < bytes.length; ) {
    check(i + 8 <= bytes.length);
    let size = bytes.readUInt32BE(i);
    if (size === 1) {
      check(i + 16 <= bytes.length);
      size = Number(bytes.readBigUInt64BE(i + 8));
      check(size >= 16);
    }
    check(size >= 8 && size <= bytes.length - i);
    boxes.add(bytes.toString('ascii', i + 4, i + 8));
    i += size;
  }
  check(boxes.has('moov') && boxes.has('mdat'));
}

function tool(name: 'ffmpeg' | 'ffprobe') {
  const dir = process.env.DSS_QQ_FFMPEG_DIR;
  return dir ? path.join(dir, name + (process.platform === 'win32' ? '.exe' : '')) : name;
}

interface Track { codec_type: string; width?: number; height?: number; nb_read_frames: string; duration?: string; channels?: number }
const options = { windowsHide: true, timeout: 60_000, maxBuffer: 64 * 1024, encoding: 'utf8' as const };
async function inspect(file: string, kind: Kind): Promise<Track[]> {
  const result = await run(tool('ffprobe'), ['-v', 'error', '-protocol_whitelist', 'file', '-count_frames',
    '-show_entries', 'stream=codec_type,width,height,nb_read_frames,duration,channels', '-of', 'json', file], options);
  check(!result.stderr);
  const tracks = JSON.parse(result.stdout).streams as Track[];
  const videos = tracks.filter(t => t.codec_type === 'video');
  const audio = tracks.filter(t => t.codec_type === 'audio');
  check(!tracks.some(t => t.codec_type === 'subtitle'), '视频含独立字幕轨，未外发。请在影像室另存并选择已核实的无独立字幕轨版本。');
  check(tracks.length === videos.length + audio.length && tracks.every(t => Number(t.nb_read_frames) > 0));
  check(videos.length === (kind === 'voice' ? 0 : 1) && audio.length <= 1 &&
    (kind !== 'voice' || audio.length === 1) && (kind !== 'image' || !audio.length) &&
    audio.every(t => (t.channels ?? 0) > 0), '媒体缺少必要音轨或包含多余音轨');
  check(videos.every(t => (t.width ?? 0) * (t.height ?? 0) <= 24_000_000), '画面尺寸超出范围');
  return tracks;
}

/** 仅在独立临时目录内解码快照，禁止访问其他协议。视频保留原有的零条或一条音轨。 */
async function convert(source: Buffer, ext: string, kind: Kind, dir: string) {
  const input = path.join(dir, 'input' + ext);
  const outputExt = kind === 'voice' ? '.wav' : kind === 'video' ? '.mp4' : ext === '.gif' ? '.gif' : '.png';
  const file = path.join(dir, 'out' + outputExt);
  fs.writeFileSync(input, source, { flag: 'wx' });
  const before = await inspect(input, kind);
  if (kind === 'image' && ext !== '.gif') check(Number(before[0].nb_read_frames) === 1, '多帧图片请明确选择输出版本');
  const codec = kind === 'voice' ? ['-map', '0:a:0', '-c:a', 'pcm_s16le', '-ac', '1', '-ar', '24000'] :
    kind === 'video' ? ['-map', '0:v:0', '-map', '0:a:0?', '-c:v', 'libx264', '-preset', 'veryfast',
      '-pix_fmt', 'yuv420p', '-c:a', 'aac', '-movflags', '+faststart'] :
      ['-map', '0:v:0', '-c:v', ext === '.gif' ? 'gif' : 'png'];
  await run(tool('ffmpeg'), ['-nostdin', '-n', '-v', 'error', '-xerror', '-protocol_whitelist', 'file',
    '-i', input, '-map_metadata', '-1', '-map_metadata:s', '-1', '-map_chapters', '-1', ...codec,
    '-threads', '2', '-fs', String(limit[kind] + 1), file], options);
  check(fs.statSync(file).size <= limit[kind], '外发副本超出体积限制');
  const after = await inspect(file, kind);
  check(after.length === before.length && before.every(track => {
    const out = after.find(t => t.codec_type === track.codec_type);
    return out && (!Number(track.duration) || Math.abs(Number(track.duration) - Number(out.duration)) < 0.15) &&
      (track.codec_type !== 'video' || Number(track.nb_read_frames) === Number(out.nb_read_frames));
  }), '外发副本丢失画面或音轨');
  return { bytes: fs.readFileSync(file), ext: outputExt };
}

interface Selection {
  kind: Kind;
  filePath: string;
  directory: string;
  expectedVersion?: string;
  asFile: boolean;
}

/** 必须是本次任务授权输出区内明确选择的一份文件。绝不从目录里猜最新版本。 */
export async function prepareMedia(input: Selection) {
  const { kind, filePath, directory } = input;
  let temp = '';
  const work = () => temp ||= fs.mkdtempSync(path.join(os.tmpdir(), 'qq-send-'));
  const cleanup = () => {
    if (!temp || !fs.existsSync(temp) || fs.lstatSync(temp).isSymbolicLink()) return;
    for (const leaf of fs.readdirSync(temp)) {
      if (!/^(?:input|out|share)\.[a-z0-9]{2,5}$/i.test(leaf)) continue;
      const file = path.join(temp, leaf);
      if (fs.lstatSync(file).isFile()) fs.unlinkSync(file);
    }
    if (!fs.readdirSync(temp).length) fs.rmdirSync(temp);
    temp = '';
  };
  try {
    check(path.isAbsolute(filePath) && !path.basename(filePath).includes(':') &&
      path.relative(path.resolve(directory), path.dirname(filePath)) === '' &&
      !fs.lstatSync(directory).isSymbolicLink() &&
      path.relative(path.resolve(directory), fs.realpathSync(directory)) === '' &&
      path.relative(path.resolve(filePath), fs.realpathSync(filePath)) === '', '文件不在本次许可的输出区');
    const stat = fs.lstatSync(filePath);
    check(stat.isFile() && stat.nlink === 1 && stat.size && stat.size <= limit[kind], '文件不是完整的独立作品或体积超限');
    const source = fs.readFileSync(filePath);
    const finalStat = fs.lstatSync(filePath);
    check(source.length === stat.size && stat.ino === finalStat.ino && stat.mtimeMs === finalStat.mtimeMs, '文件仍在变化');
    const version = createHash('sha256').update(source).digest('hex');
    check(!input.expectedVersion || version === input.expectedVersion, '文件已变化，未投递未选定的版本');
    const ext = path.extname(filePath).toLowerCase();
    const choices = { image: ['.png', '.jpg', '.jpeg', '.gif', '.webp'], voice: ['.wav', '.mp3', '.ogg', '.opus', '.m4a', '.amr'],
      video: ['.mp4', '.mov'] };
    check(choices[kind].includes(ext));
    if (ext === '.jpg' || ext === '.jpeg') check(source.readUInt16BE(0) === 0xffd8 && source.readUInt16BE(source.length - 2) === 0xffd9);
    if (ext === '.webp') check(source.toString('ascii', 8, 12) === 'WEBP' && source.readUInt32LE(4) + 8 === source.length);
    if (ext === '.gif') check(source.toString('ascii', 0, 3) === 'GIF' && source.at(-1) === 0x3b);
    if (ext === '.mp3') check(source.toString('ascii', 0, 3) === 'ID3' || (source.readUInt16BE(0) & 0xffe0) === 0xffe0);
    if (ext === '.amr') check(source.toString('ascii', 0, 5) === '#!AMR');
    if (ext === '.ogg' || ext === '.opus') check(source.toString('ascii', 0, 4) === 'OggS');
    if (kind === 'video' || ext === '.m4a') checkMovie(source);
    const clean = ext === '.png' ? cleanPng(source) : ext === '.wav' ? cleanWav(source) : undefined;
    const copy = clean ? { bytes: clean, ext } : await convert(source, ext, kind, work());
    check(copy.bytes.length && copy.bytes.length <= limit[kind], '副本体积超限');
    let localPath: string | undefined;
    if (input.asFile) {
      localPath = path.join(work(), 'share' + copy.ext);
      fs.writeFileSync(localPath, copy.bytes, { flag: 'wx' });
    }
    return { version, localPath, base64: localPath ? undefined : copy.bytes.toString('base64'), cleanup };
  } catch (err) {
    cleanup();
    if (err instanceof MediaRejected) throw err;
    if ((err as NodeJS.ErrnoException).code === 'ENOENT' && (err as NodeJS.ErrnoException).syscall?.startsWith('spawn'))
      throw new MediaRejected('本机缺少 FFmpeg 或 FFprobe，未外发');
    throw new MediaRejected('未能核实文件、格式和音轨，未外发');
  }
}
