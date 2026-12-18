import { Queue } from 'bullmq';
import { Redis } from 'ioredis';
import type { WebhookPayload } from './schema.js';

export function createRedis(url: string): Redis {
  // O BullMQ exige maxRetriesPerRequest = null nas conexões do Worker.
  return new Redis(url, { maxRetriesPerRequest: null });
}

export interface RetryOptions {
  attempts: number;
  backoffMs: number;
}

export function createQueue(name: string, connection: Redis, retry: RetryOptions): Queue<WebhookPayload> {
  return new Queue<WebhookPayload>(name, {
    connection,
    defaultJobOptions: {
      attempts: retry.attempts,
      // Backoff exponencial: espera 1x, 2x, 4x, 8x... o valor base entre as tentativas.
      backoff: { type: 'exponential', delay: retry.backoffMs },
      // Mantém os jobs concluídos por 1h só para o BullMQ também barrar reenvios rápidos.
      // Depois disso, quem barra é o banco de dados (chave primária + reply_status).
      removeOnComplete: { age: 3600 },
      // Jobs que esgotaram as tentativas ficam guardados: é a nossa dead letter queue.
      removeOnFail: false,
    },
  });
}
