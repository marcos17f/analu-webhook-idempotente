import { createHmac } from 'node:crypto';
import { afterEach, describe, expect, it } from 'vitest';
import { providerStats, samplePayload, sentCount, startStack, waitFor, type Stack } from './helpers.js';

let stack: Stack | undefined;
afterEach(async () => {
  await stack?.stop();
  stack = undefined;
});

const post = (url: string, body: unknown, headers: Record<string, string> = {}) =>
  fetch(`${url}/webhook`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: typeof body === 'string' ? body : JSON.stringify(body),
  });

describe('validação do webhook', () => {
  it('rejeita JSON inválido e payload fora do formato com 400', async () => {
    stack = await startStack();
    expect((await post(stack.serverUrl, '{nao e json')).status).toBe(400);
    expect((await post(stack.serverUrl, { event: 'message.received' })).status).toBe(400);
    expect((await post(stack.serverUrl, { ...samplePayload('x'), event: 'outro.evento' })).status).toBe(400);
  });

  it('bônus HMAC: rejeita assinatura errada e aceita a correta', async () => {
    stack = await startStack({ secret: 'segredo' });
    const body = JSON.stringify(samplePayload('msg_hmac'));
    const good = createHmac('sha256', 'segredo').update(body).digest('hex');

    expect((await post(stack.serverUrl, body)).status).toBe(401); // sem assinatura
    expect((await post(stack.serverUrl, body, { 'x-signature': 'errada' })).status).toBe(401);
    expect((await post(stack.serverUrl, body, { 'x-signature': good })).status).toBe(200);
  });
});

describe('idempotência', () => {
  it('50 webhooks idênticos ao mesmo tempo geram 1 mensagem e 1 resposta', async () => {
    stack = await startStack({ providerFailRate: 0 });
    const payload = samplePayload('msg_simultanea');

    const responses = await Promise.all(Array.from({ length: 50 }, () => post(stack!.serverUrl, payload)));
    expect(responses.every((r) => r.status === 200)).toBe(true);

    await waitFor(async () => (await sentCount(stack!.db)) === 1);
    const { rows } = await stack.db.query('SELECT id FROM messages');
    expect(rows).toHaveLength(1);
    const stats = await providerStats(stack.providerUrl);
    expect(stats.repliesDelivered).toBe(1);
    expect(stats.repliesPerMessage).toEqual({ msg_simultanea: 1 });
  });

  it('um reenvio tardio, depois que o job saiu da fila, não gera nova resposta', async () => {
    stack = await startStack({ providerFailRate: 0 });
    const payload = samplePayload('msg_tardia');

    await post(stack.serverUrl, payload);
    await waitFor(async () => (await sentCount(stack!.db)) === 1);

    // Simula a passagem do tempo: o BullMQ já esqueceu o job concluído.
    await stack.queue.clean(0, 100, 'completed');
    expect(await stack.queue.getJobCounts('completed')).toEqual({ completed: 0 });

    // O provedor reenvia a mesma mensagem. O job entra na fila de novo, mas o banco barra.
    await post(stack.serverUrl, payload);
    await new Promise((r) => setTimeout(r, 1000));

    const stats = await providerStats(stack.providerUrl);
    expect(stats.replyRequestsReceived).toBe(1); // nem tentou responder de novo
    expect(stats.repliesDelivered).toBe(1);
    const { rows } = await stack.db.query('SELECT id FROM messages');
    expect(rows).toHaveLength(1);
  });
});

describe('teste de carga: 1000 webhooks com reenvios e falhas', () => {
  it('cada mensagem é salva uma vez e respondida uma vez', async () => {
    // 10% das respostas falham com 500 (metade já entregou a mensagem!) e
    // 5% dos jobs "morrem" depois de enviar e antes de registrar o envio.
    stack = await startStack({ providerFailRate: 0.1, crashAfterSendRate: 0.05 });

    const res = await fetch(`${stack.providerUrl}/simulate`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ targetUrl: `${stack.serverUrl}/webhook`, count: 1000, resendRate: 0.2 }),
    });
    expect(res.status).toBe(200);

    await waitFor(async () => (await sentCount(stack!.db)) === 1000, 90_000);

    // 1) Banco: 1000 mensagens, nenhuma repetida (a chave primária também garante isso).
    const { rows } = await stack.db.query<{ n: string; d: string }>(
      'SELECT count(*) AS n, count(DISTINCT id) AS d FROM messages',
    );
    expect(Number(rows[0].n)).toBe(1000);
    expect(Number(rows[0].d)).toBe(1000);

    // 2) Provedor: 1000 respostas entregues, exatamente 1 por mensagem.
    const stats = await providerStats(stack.providerUrl);
    expect(stats.uniqueMessagesSent).toBe(1000);
    expect(stats.repliesDelivered).toBe(1000);
    const counts = Object.values(stats.repliesPerMessage);
    expect(counts).toHaveLength(1000);
    expect(counts.every((c) => c === 1)).toBe(true);

    // 3) O teste só vale se os cenários ruins aconteceram de verdade.
    expect(stats.webhookRequests).toBeGreaterThan(1000); // houve reenvios de webhook
    expect(stats.failedBeforeStore).toBeGreaterThan(0); // houve falha antes de entregar
    expect(stats.failedAfterStore).toBeGreaterThan(0); // houve "entregou mas deu 500"
    expect(stats.suppressedDuplicates).toBeGreaterThan(0); // as tentativas repetidas foram barradas pela chave
    console.log('estatísticas do provedor:', { ...stats, repliesPerMessage: '(omitido)' });
  });
});

describe('health e DLQ', () => {
  it('GET /health responde 200 quando Redis está acessível', async () => {
    stack = await startStack();
    const res = await fetch(`${stack.serverUrl}/health`);
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ ok: true });
  });

  it('DLQ exige token de admin e lista jobs que esgotaram tentativas', async () => {
    stack = await startStack({ providerFailRate: 0, crashAfterSendRate: 1, retryAttempts: 2 });

    expect((await fetch(`${stack.serverUrl}/dlq`)).status).toBe(401);
    expect((await fetch(`${stack.serverUrl}/dlq`, { headers: { 'x-admin-token': 'errado' } })).status).toBe(401);
    expect((await fetch(`${stack.serverUrl}/dlq/retry-all`, { method: 'POST' })).status).toBe(401);

    const res = await post(stack.serverUrl, samplePayload('msg_dlq'));
    expect(res.status).toBe(200);
    await waitFor(async () => (await stack!.queue.getJobCounts('failed')).failed === 1, 10_000);

    const dlqRes = await fetch(`${stack.serverUrl}/dlq`, { headers: { 'x-admin-token': 'test-admin' } });
    expect(dlqRes.status).toBe(200);
    const failed = (await dlqRes.json()) as { messageId: string; attemptsMade: number }[];
    expect(failed).toHaveLength(1);
    expect(failed[0].messageId).toBe('msg_dlq');
    expect(failed[0].attemptsMade).toBe(2);

    const retryRes = await fetch(`${stack.serverUrl}/dlq/retry-all`, {
      method: 'POST',
      headers: { 'x-admin-token': 'test-admin' },
    });
    expect(retryRes.status).toBe(200);
    expect(await retryRes.json()).toEqual({ retried: 1 });
  });
});
