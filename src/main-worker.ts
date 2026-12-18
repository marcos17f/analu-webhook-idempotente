import { config } from './config.js';
import { createPool, migrate } from './db.js';
import { createRedis } from './queue.js';
import { startWorker } from './worker.js';

const db = createPool(config.databaseUrl);
await migrate(db);

const connection = createRedis(config.redisUrl);
const worker = startWorker({
  queueName: config.queueName,
  connection,
  db,
  providerUrl: config.providerUrl,
  concurrency: config.workerConcurrency,
  replyTimeoutMs: config.replyTimeoutMs,
});

worker.on('failed', (job, err) => {
  console.warn(`job ${job?.id} falhou (tentativa ${job?.attemptsMade}): ${err.message}`);
});

const shutdown = async () => {
  await worker.close();
  connection.disconnect();
  await db.end();
  process.exit(0);
};
process.once('SIGINT', shutdown);
process.once('SIGTERM', shutdown);

console.log('worker rodando');
