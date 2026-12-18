import { createHmac, timingSafeEqual } from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';
import type { Queue } from 'bullmq';
import { jobIdFor, webhookSchema, type WebhookPayload } from './schema.js';

export interface ServerDeps {
  queue: Queue<WebhookPayload>;
  webhookSecret?: string;
  adminToken?: string;
  logger?: boolean;
}

// timingSafeEqual evita vazar informação pelo tempo da comparação.
function safeEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a, 'utf8');
  const bufB = Buffer.from(b, 'utf8');
  return bufA.length === bufB.length && timingSafeEqual(bufA, bufB);
}

function validSignature(secret: string, rawBody: Buffer, header: unknown): boolean {
  if (typeof header !== 'string') return false;
  const expected = createHmac('sha256', secret).update(rawBody).digest('hex');
  return safeEqual(header, expected);
}

export function buildServer({ queue, webhookSecret, adminToken, logger = false }: ServerDeps): FastifyInstance {
  const app = Fastify({ logger });

  // Guardamos o corpo bruto: a assinatura HMAC é calculada sobre os bytes originais.
  app.addContentTypeParser('application/json', { parseAs: 'buffer' }, (_req, body, done) => done(null, body));

  // O webhook NÃO processa nada: valida, coloca na fila e responde 200 rápido.
  app.post('/webhook', async (req, reply) => {
    const raw = req.body as Buffer;

    if (webhookSecret && !validSignature(webhookSecret, raw, req.headers['x-signature'])) {
      return reply.code(401).send({ error: 'invalid signature' });
    }

    let json: unknown;
    try {
      json = JSON.parse(raw.toString('utf8'));
    } catch {
      return reply.code(400).send({ error: 'invalid json' });
    }

    const parsed = webhookSchema.safeParse(json);
    if (!parsed.success) {
      return reply.code(400).send({ error: 'invalid payload', details: parsed.error.flatten() });
    }

    // Mesmo jobId = o BullMQ ignora o segundo job (operação atômica no Redis).
    // Isso barra duplicatas que chegam ao mesmo tempo, sem precisar de lock na aplicação.
    await queue.add('reply-to-message', parsed.data, { jobId: jobIdFor(parsed.data.message.id) });

    return reply.code(200).send({ status: 'queued' });
  });

  // ---- Bônus: dead letter queue (jobs que esgotaram as tentativas) ----
  const isAdmin = (header: unknown) =>
    Boolean(adminToken) && typeof header === 'string' && safeEqual(header, adminToken!);

  app.get('/dlq', async (req, reply) => {
    if (!isAdmin(req.headers['x-admin-token'])) return reply.code(401).send({ error: 'unauthorized' });
    const failed = await queue.getFailed(0, 99);
    return failed.map((job) => ({
      jobId: job.id,
      messageId: job.data.message.id,
      attemptsMade: job.attemptsMade,
      failedReason: job.failedReason,
    }));
  });

  app.post('/dlq/retry-all', async (req, reply) => {
    if (!isAdmin(req.headers['x-admin-token'])) return reply.code(401).send({ error: 'unauthorized' });
    const { failed: failedCount = 0 } = await queue.getJobCounts('failed');
    if (failedCount > 0) {
      await queue.retryJobs({ state: 'failed' });
    }
    return { retried: failedCount };
  });

  app.get('/health', async (_req, reply) => {
    try {
      await queue.getJobCounts('waiting');
      return { ok: true };
    } catch {
      return reply.code(503).send({ ok: false, error: 'redis unavailable' });
    }
  });

  return app;
}
