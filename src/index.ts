import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DSSQQBridgeEngine } from './core/bridge-engine.js';
import { createBridgeHttpServer } from './server/http-server.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT || 3789);
const HOST = process.env.HOST || '127.0.0.1';

const engine = new DSSQQBridgeEngine({
  pacingTimeScale: 0.4, // 演示模式略微加快连发合并节奏，方便交互体验
  taskRunDurationMs: 4200,
  stateFilePath: path.resolve(__dirname, '../../data/bridge-state.json'),
});

const server = createBridgeHttpServer(engine);

server.listen(PORT, HOST, () => {
  console.log(`\n  ✦ DSS-QQ-Bridge 已启动`);
  console.log(`  ✦ 深海观测台工作台：http://${HOST}:${PORT}`);
  console.log(`  ✦ 按 Ctrl+C 停止服务\n`);
  void engine.restoreSavedConnections();
});
