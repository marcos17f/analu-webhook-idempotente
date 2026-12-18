import { createHmac } from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';

// Provedor de WhatsApp FALSO, só para desenvolvimento e testes. Ele:
//  - dispara webhooks para o nosso servidor, reenviando uma parte deles;
//  - recebe as respostas em POST /messages e falha com 500 em uma parte delas;
//  - guarda tudo que recebe, para conferirmos se alguma resposta foi duplicada.

export interface ProviderOptions {
  failRate: number; // chance de uma resposta falhar com 500 (ex.: 0.1)
  honorIdempotencyKey: boolean; // se false, o provedor NÃO deduplica (simula um provedor ruim)
}

interface StoredReply {
  key: string | null;
  to: string;
  inReplyTo: string;
  text: string;
}

export function buildProvider(options: ProviderOptions): FastifyInstance {
  const app = Fastify({ logger: false });

  const replies: StoredReply[] = []; // respostas efetivamente entregues ao paciente
  const rawRequests: { key: string | null; inReplyTo: string }[] = []; // tudo que chegou em POST /messages
  const byKey = new Map<string, StoredReply>();
  const counters = { failedBeforeStore: 0, failedAfterStore: 0, suppressedDuplicates: 0 };
  const sentIds = new Set<string>();
  let webhookRequests = 0;

  app.post('/messages', async (req, reply) => {
    const body = req.body as { to: string; text: string; in_reply_to: string };
    const key = (req.headers['idempotency-key'] as string | undefined) ?? null;
    rawRequests.push({ key, inReplyTo: body.in_reply_to });

    // Pedido repetido com a mesma chave: devolve o resultado anterior e NÃO entrega de novo.
    if (options.honorIdempotencyKey && key && byKey.has(key)) {
      counters.suppressedDuplicates++;
      return reply.code(200).send({ status: 'sent', duplicate: true });
    }

    const store = () => {
      const entry: StoredReply = { key, to: body.to, inReplyTo: body.in_reply_to, text: body.text };
      replies.push(entry);
      if (key) byKey.set(key, entry);
    };

    if (Math.random() < options.failRate) {
      // Metade das falhas acontece ANTES de guardar (nada foi entregue).
      // A outra metade acontece DEPOIS de guardar: a resposta foi entregue, mas quem chamou só vê o 500.
      // Esse é o caso difícil: se tentarmos de novo sem chave de idempotência, duplicamos a resposta.
      if (Math.random() < 0.5) {
        counters.failedBeforeStore++;
      } else {
        store();
        counters.failedAfterStore++;
      }
      return reply.code(500).send({ error: 'provider unavailable' });
    }

    store();
    return reply.code(200).send({ status: 'sent' });
  });

  // Dispara `count` mensagens para o nosso webhook. Uma parte delas é reenviada,
  // metade das vezes no mesmo instante (duplicata simultânea).
  app.post('/simulate', async (req) => {
    const { targetUrl, count, resendRate = 0.2, concurrency = 50, secret } = req.body as {
      targetUrl: string;
      count: number;
      resendRate?: number;
      concurrency?: number;
      secret?: string;
    };

    const post = async (payload: unknown) => {
      const raw = JSON.stringify(payload);
      const headers: Record<string, string> = { 'content-type': 'application/json' };
      if (secret) headers['x-signature'] = createHmac('sha256', secret).update(raw).digest('hex');
      webhookRequests++;
      const res = await fetch(targetUrl, { method: 'POST', headers, body: raw });
      return res.status;
    };

    const makePayload = (n: number) => ({
      event: 'message.received',
      message: {
        id: `msg_${String(n).padStart(6, '0')}`,
        from: `+55119${String(10000000 + (n % 500)).slice(-8)}`,
        to: '+551140000000',
        text: `Mensagem de teste ${n}`,
        timestamp: new Date().toISOString(),
      },
    });

    const tasks: (() => Promise<void>)[] = [];
    for (let n = 1; n <= count; n++) {
      const payload = makePayload(n);
      sentIds.add(payload.message.id);
      const resend = Math.random() < resendRate;
      const simultaneous = resend && Math.random() < 0.5;
      tasks.push(async () => {
        if (simultaneous) {
          await Promise.all([post(payload), post(payload)]); // duas iguais ao mesmo tempo
        } else {
          await post(payload);
          if (resend) await post(payload); // reenvio logo depois
        }
      });
    }

    // Executa com no máximo `concurrency` tarefas ao mesmo tempo.
    let next = 0;
    const runners = Array.from({ length: concurrency }, async () => {
      while (next < tasks.length) {
        const task = tasks[next++];
        await task();
      }
    });
    await Promise.all(runners);

    return { uniqueMessages: count, webhookRequests };
  });

  app.get('/stats', async () => ({
    uniqueMessagesSent: sentIds.size,
    webhookRequests,
    repliesDelivered: replies.length,
    replyRequestsReceived: rawRequests.length,
    ...counters,
    // Quantas respostas cada mensagem recebeu (o correto é 1 para todas).
    repliesPerMessage: Object.fromEntries(
      replies.reduce((acc, r) => acc.set(r.inReplyTo, (acc.get(r.inReplyTo) ?? 0) + 1), new Map<string, number>()),
    ),
  }));

  app.post('/reset', async () => {
    replies.length = 0;
    rawRequests.length = 0;
    byKey.clear();
    sentIds.clear();
    webhookRequests = 0;
    counters.failedBeforeStore = counters.failedAfterStore = counters.suppressedDuplicates = 0;
    return { ok: true };
  });

  return app;
}
