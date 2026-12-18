import { z } from 'zod';

const emptyToUndefined = (val: unknown) => (val === '' ? undefined : val);

const intFromEnv = (defaultValue: number, min = 1) =>
  z.preprocess(emptyToUndefined, z.coerce.number().int().min(min).default(defaultValue));

const stringFromEnv = (defaultValue: string) =>
  z.preprocess(emptyToUndefined, z.string().min(1).default(defaultValue));

const envSchema = z.object({
  PORT: intFromEnv(3000),
  PROVIDER_PORT: intFromEnv(4000),
  REDIS_URL: stringFromEnv('redis://localhost:6379'),
  DATABASE_URL: stringFromEnv('postgres://postgres:postgres@localhost:5432/analu'),
  PROVIDER_URL: stringFromEnv('http://localhost:4000'),
  QUEUE_NAME: stringFromEnv('incoming-messages'),
  WEBHOOK_SECRET: z.string().default(''),
  ADMIN_TOKEN: z.string().default(''),
  RETRY_ATTEMPTS: intFromEnv(10),
  RETRY_BACKOFF_MS: intFromEnv(1000, 0),
  WORKER_CONCURRENCY: intFromEnv(20),
  REPLY_TIMEOUT_MS: intFromEnv(3000),
});

const env = envSchema.parse(process.env);

// Configuração lida e validada do ambiente. Tudo tem um valor padrão para rodar local.
export const config = {
  port: env.PORT,
  providerPort: env.PROVIDER_PORT,
  redisUrl: env.REDIS_URL,
  databaseUrl: env.DATABASE_URL,
  providerUrl: env.PROVIDER_URL,
  queueName: env.QUEUE_NAME,
  webhookSecret: env.WEBHOOK_SECRET,
  adminToken: env.ADMIN_TOKEN,
  retryAttempts: env.RETRY_ATTEMPTS,
  retryBackoffMs: env.RETRY_BACKOFF_MS,
  workerConcurrency: env.WORKER_CONCURRENCY,
  replyTimeoutMs: env.REPLY_TIMEOUT_MS,
};
