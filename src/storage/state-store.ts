import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type {
  AccountConfig,
  CreativeTask,
  HostSessionBinding,
  LocalDshProfileInfo,
  SessionConfig,
  StickerItem,
} from '../types/protocol.js';

export interface PersistedBridgeState {
  version: 1;
  globalEnabled: boolean;
  timezone: string;
  liveStreamEnabled: boolean;
  asrFallbackConfig?: {
    enabled: boolean;
    endpointUrl: string;
    model: string;
  };
  stickerSearchConfig?: {
    localFolderPath: string;
    customEndpointUrl: string;
  };
  realDriverConfigs: {
    dshConnector?: { endpointUrl: string; hasToken: boolean };
    dsh: { command: string; profile: string; cwd: string };
    codex: { command: string; cwd: string };
  };
  accounts: AccountConfig[];
  sessions: SessionConfig[];
  hostBindings: HostSessionBinding[];
  stickers: StickerItem[];
}

export interface LocalCredentialsMap {
  onebotTokens: Record<string, string>; // accountId -> accessToken
  officialSecrets: Record<string, string>; // accountId -> appSecret
  dshConnectorToken?: string;
  asrApiKey?: string;
}

export interface PersistedDedupeReceipts {
  withdrawn?: Record<string, number>;
  /** 只记投递关联信息，重启后不恢复原投递权或创作正文。 */
  tasks?: Array<Omit<CreativeTask, 'prompt' | 'outputSummary'>>;
  /** key: accountId:eventId -> timestamp(ms)，保留 24 小时防止重启后重复处理 */
  seenEvents: Record<string, number>;
  /** 最近 24 小时投递回执记录（不存聊天正文） */
  receipts: Array<{
    sessionId: string;
    accountId?: string;
    botSelfId?: string;
    adapterKind?: AccountConfig['adapterKind'];
    attemptId?: string;
    taskId?: string;
    messageId?: string;
    status: string;
    timestamp: number;
  }>;
}

export function scanLocalDshProfiles(): LocalDshProfileInfo[] {
  const dshHome = process.env.DSH_HOME || path.join(os.homedir(), '.dsh');
  const profilesDir = path.join(dshHome, 'profiles');
  try {
    if (!fs.existsSync(profilesDir)) return [];
    const entries = fs.readdirSync(profilesDir, { withFileTypes: true });
    return entries
      .filter((e) => e.isDirectory())
      .map((e) => ({
        name: e.name,
        path: path.join(profilesDir, e.name),
        exists: true,
      }))
      .sort((a, b) => a.name.localeCompare(b.name));
  } catch {
    return [];
  }
}

export class LocalStateStore {
  private readonly credFilePath: string;
  private readonly dedupeFilePath: string;

  constructor(private readonly filePath: string) {
    this.credFilePath = path.join(path.dirname(filePath), 'credentials.local.json');
    this.dedupeFilePath = path.join(path.dirname(filePath), 'dedupe-receipts.json');
  }

  load(): PersistedBridgeState | null {
    try {
      if (!fs.existsSync(this.filePath)) return null;
      const raw = fs.readFileSync(this.filePath, 'utf8');
      const parsed = JSON.parse(raw) as PersistedBridgeState;
      if (parsed && parsed.version === 1) return parsed;
      return null;
    } catch {
      return null;
    }
  }

  save(state: PersistedBridgeState): void {
    try {
      const dir = path.dirname(this.filePath);
      if (!fs.existsSync(dir)) {
        fs.mkdirSync(dir, { recursive: true });
      }
      const tmp = `${this.filePath}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify(state, null, 2), 'utf8');
      fs.renameSync(tmp, this.filePath);
    } catch {
      // 忽略单次写盘失败
    }
  }

  /** 凭据单独保存在本机专用文件，绝不混入普通状态、API 快照或日志 */
  loadCredentials(): LocalCredentialsMap {
    const empty: LocalCredentialsMap = { onebotTokens: {}, officialSecrets: {} };
    try {
      if (!fs.existsSync(this.credFilePath)) return empty;
      const parsed = JSON.parse(fs.readFileSync(this.credFilePath, 'utf8')) as Partial<LocalCredentialsMap>;
      return {
        onebotTokens: parsed.onebotTokens ?? {},
        officialSecrets: parsed.officialSecrets ?? {},
        dshConnectorToken: parsed.dshConnectorToken,
        asrApiKey: parsed.asrApiKey,
      };
    } catch {
      return empty;
    }
  }

  saveCredentials(creds: LocalCredentialsMap): void {
    try {
      const dir = path.dirname(this.credFilePath);
      if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
      const tmp = `${this.credFilePath}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify(creds, null, 2), 'utf8');
      fs.renameSync(tmp, this.credFilePath);
    } catch {
      // 忽略
    }
  }

  /** 读取 24 小时内去重键与投递回执（自动清理过期条目） */
  loadDedupeReceipts(ttlMs = 86_400_000): PersistedDedupeReceipts {
    const empty: PersistedDedupeReceipts = { seenEvents: {}, receipts: [] };
    try {
      if (!fs.existsSync(this.dedupeFilePath)) return empty;
      const parsed = JSON.parse(fs.readFileSync(this.dedupeFilePath, 'utf8')) as Partial<PersistedDedupeReceipts>;
      const cutoff = Date.now() - ttlMs;
      const seenEvents: Record<string, number> = {};
      for (const [k, ts] of Object.entries(parsed.seenEvents ?? {})) {
        if (typeof ts === 'number' && ts >= cutoff) seenEvents[k] = ts;
      }
      const receipts = Array.isArray(parsed.receipts)
        ? parsed.receipts.filter((r) => typeof r?.timestamp === 'number' && r.timestamp >= cutoff).slice(-500)
        : [];
      const tasks = Array.isArray(parsed.tasks)
        ? parsed.tasks.filter(t => t?.origin === 'delegated' && t.updatedAt >= cutoff).slice(-500)
        : [];
      return { seenEvents, receipts, tasks, withdrawn: parsed.withdrawn };
    } catch {
      return empty;
    }
  }

  saveDedupeReceipts(data: PersistedDedupeReceipts, ttlMs = 86_400_000): boolean {
    try {
      const dir = path.dirname(this.dedupeFilePath);
      if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
      const cutoff = Date.now() - ttlMs;
      const seenEvents: Record<string, number> = {};
      for (const [k, ts] of Object.entries(data.seenEvents)) {
        if (ts >= cutoff) seenEvents[k] = ts;
      }
      const payload: PersistedDedupeReceipts = {
        seenEvents,
        withdrawn: Object.fromEntries(Object.entries(data.withdrawn ?? {}).filter(([, until]) => until > Date.now())),
        tasks: data.tasks?.filter(t => t.updatedAt >= cutoff).slice(-500),
        receipts: data.receipts.filter((r) => r.timestamp >= cutoff).slice(-500),
      };
      const tmp = `${this.dedupeFilePath}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify(payload), 'utf8');
      fs.renameSync(tmp, this.dedupeFilePath);
      return true;
    } catch {
      return false;
    }
  }
}
