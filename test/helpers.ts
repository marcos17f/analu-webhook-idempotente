import { randomUUID } from 'node:crypto';
import type { Queue, Worker } from 'bullmq';
import type { Redis } from 'ioredis';
import type pg from 'pg';
import { config } from '../src/config.js';
import { createPool, migrate } from '../src/db.js';
import { buildProvider } from '../src/provider.js';
import { createQueue, createRedis } from '../src/queue.js';
import type { WebhookPayload } from '../src/schema.js';
import { buildServer } from '../src/server.js';
import { startWorker } from '../src/worker.js';

export interface Stack {
  serverUrl: string;
  providerUrl: string;
  db: pg.Pool;
  queue: Queue<WebhookPayload>;
  stop: () => Promise<void>;
}

export interface StackOptions {
  secret?: string;
  providerFailRate?: number;
  honorIdempotencyKey?: boolean;
  crashAfterSendRate?: number;
  retryAttempts?: number;
}

// Sobe tudo dentro do processo de teste: servidor, worker e provedor falso.
// Redis e Postgres precisam estar rodando (docker compose up redis postgres).
export async function startStack(opts: StackOptions = {}): Promise<Stack> {
  const db = createPool(config.databaseUrl);
  await migrate(db);
  await db.query('TRUNCATE messages');

  const queueName = `test-${randomUUID()}`; // uma fila nova por teste, sem sobras de outros testes
  const queueConn: Redis = createRedis(config.redisUrl);
  const workerConn: Redis = createRedis(config.redisUrl);
  const queue = createQueue(queueName, queueConn, { attempts: opts.retryAttempts ?? 15, backoffMs: 50 });

  const provider = buildProvider({
    failRate: opts.providerFailRate ?? 0.1,
    honorIdempotencyKey: opts.honorIdempotencyKey ?? true,
  });
  const providerUrl = await provider.listen({ port: 0, host: '127.0.0.1' });

  const worker: Worker<WebhookPayload> = startWorker({
    queueName,
    connection: workerConn,
    db,
    providerUrl,
    concurrency: 20,
    faults: { crashAfterSendRate: opts.crashAfterSendRate ?? 0 },
  });

  const app = buildServer({ queue, webhookSecret: opts.secret, adminToken: 'test-admin' });
  const serverUrl = await app.listen({ port: 0, host: '127.0.0.1' });

  return {
    serverUrl,
    providerUrl,
    db,
    queue,
    stop: async () => {
      await app.close();
      await worker.close();
      await provider.close();
      await queue.obliterate({ force: true });
      await queue.close();
      await Promise.all([queueConn.quit(), workerConn.quit()]);
      await db.end();
    },
  };
}

export async function waitFor(check: () => Promise<boolean>, timeoutMs = 60_000, everyMs = 200): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await new Promise((r) => setTimeout(r, everyMs));
  }
  throw new Error('timeout esperando a condição');
}

export async function providerStats(providerUrl: string) {
  const res = await fetch(`${providerUrl}/stats`);
  return (await res.json()) as {
    uniqueMessagesSent: number;
    webhookRequests: number;
    repliesDelivered: number;
    replyRequestsReceived: number;
    failedBeforeStore: number;
    failedAfterStore: number;
    suppressedDuplicates: number;
    repliesPerMessage: Record<string, number>;
  };
}

export async function sentCount(db: pg.Pool): Promise<number> {
  const { rows } = await db.query<{ n: string }>("SELECT count(*) AS n FROM messages WHERE reply_status = 'sent'");
  return Number(rows[0].n);
}

export function samplePayload(id: string) {
  return {
    event: 'message.received',
    message: {
      id,
      from: '+5511999990000',
      to: '+551140000000',
      text: 'Oi, quero marcar uma consulta',
      timestamp: new Date().toISOString(),
    },
  };
}
