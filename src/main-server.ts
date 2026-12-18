import { config } from './config.js';
import { createRedis, createQueue } from './queue.js';
import { buildServer } from './server.js';

const connection = createRedis(config.redisUrl);
const queue = createQueue(config.queueName, connection, {
  attempts: config.retryAttempts,
  backoffMs: config.retryBackoffMs,
});

const app = buildServer({
  queue,
  webhookSecret: config.webhookSecret,
  adminToken: config.adminToken,
  logger: true,
});

const shutdown = async () => {
  await app.close();
  await queue.close();
  connection.disconnect();
  process.exit(0);
};
process.once('SIGINT', shutdown);
process.once('SIGTERM', shutdown);

await app.listen({ port: config.port, host: '0.0.0.0' });
console.log(`server ouvindo na porta ${config.port}`);
