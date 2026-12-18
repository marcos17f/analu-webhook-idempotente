import { Worker, type Job } from 'bullmq';
import type { Redis } from 'ioredis';
import type pg from 'pg';
import type { WebhookPayload } from './schema.js';

export interface WorkerDeps {
  queueName: string;
  connection: Redis;
  db: pg.Pool;
  providerUrl: string;
  concurrency?: number;
  replyTimeoutMs?: number;
  // Só para teste: simula o worker morrendo DEPOIS de enviar a resposta e ANTES de gravar que enviou.
  faults?: { crashAfterSendRate: number };
}

// Envia a resposta ao paciente. Qualquer falha (500, timeout, rede) vira exceção,
// e o BullMQ faz a nova tentativa com backoff.
async function sendReply(deps: WorkerDeps, payload: WebhookPayload): Promise<void> {
  const { message } = payload;
  const res = await fetch(`${deps.providerUrl}/messages`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      // A chave de idempotência é o id da mensagem recebida: o provedor entrega a resposta
      // uma única vez, mesmo que a gente envie o mesmo pedido de novo.
      'idempotency-key': message.id,
    },
    body: JSON.stringify({
      to: message.from,
      text: 'Olá! Recebemos sua mensagem e já vamos te atender.',
      in_reply_to: message.id,
    }),
    signal: AbortSignal.timeout(deps.replyTimeoutMs ?? 3000),
  });
  if (!res.ok) throw new Error(`provider responded ${res.status}`);
}

export async function processMessage(deps: WorkerDeps, payload: WebhookPayload): Promise<string> {
  const { message } = payload;

  // 1) Salva a mensagem (ou incrementa tentativas se ainda pendente) em uma única query.
  const { rows } = await deps.db.query<{ reply_status: string }>(
    `INSERT INTO messages (id, from_number, to_number, body, provider_timestamp, reply_attempts)
     VALUES ($1, $2, $3, $4, $5, 1)
     ON CONFLICT (id) DO UPDATE
       SET reply_attempts = messages.reply_attempts + CASE WHEN messages.reply_status = 'pending' THEN 1 ELSE 0 END
     RETURNING reply_status`,
    [message.id, message.from, message.to, message.text, message.timestamp],
  );

  // 2) Se já respondemos antes (ex.: mensagem reenviada depois de 1h), não responde de novo.
  if (rows[0]?.reply_status === 'sent') return 'already-replied';

  // 3) Envia a resposta (com Idempotency-Key). Se falhar, lança erro e o BullMQ tenta de novo.
  await sendReply(deps, payload);

  // Falha injetada (só nos testes): o worker "morre" aqui, depois de enviar e antes de gravar.
  if (deps.faults && Math.random() < deps.faults.crashAfterSendRate) {
    throw new Error('simulated crash after send');
  }

  // 4) Só agora marca como enviada. O "AND reply_status = 'pending'" mantém o update seguro se dois
  // workers chegarem aqui ao mesmo tempo.
  await deps.db.query(
    `UPDATE messages SET reply_status = 'sent', replied_at = now()
     WHERE id = $1 AND reply_status = 'pending'`,
    [message.id],
  );
  return 'replied';
}

export function startWorker(deps: WorkerDeps): Worker<WebhookPayload> {
  return new Worker<WebhookPayload>(
    deps.queueName,
    (job: Job<WebhookPayload>) => processMessage(deps, job.data),
    { connection: deps.connection, concurrency: deps.concurrency ?? 20 },
  );
}
