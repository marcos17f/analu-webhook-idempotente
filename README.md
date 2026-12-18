# Webhook de WhatsApp idempotente com fila

Solução do desafio "Webhook de WhatsApp idempotente com fila" (Analu).

Um provedor de WhatsApp (falso, aqui) envia mensagens recebidas por webhook. Ele **reenvia** parte delas, e a API de resposta dele **falha** parte das vezes. O sistema precisa **salvar cada mensagem uma vez** e **responder uma vez**, mesmo assim.

## Como rodar

```bash
docker compose up --build
```

Sobe: `redis`, `postgres`, `provider` (provedor falso, porta 4000), `server` (webhook, porta 3000) e `worker`.

Para disparar 1.000 mensagens (20% reenviadas, 10% das respostas falhando) e conferir:

```bash
curl -X POST localhost:4000/simulate -H 'content-type: application/json' \
  -d '{"targetUrl":"http://server:3000/webhook","count":1000}'
curl localhost:4000/stats                     # respostas entregues por mensagem
docker compose exec postgres psql -U postgres -d analu -c "select reply_status, count(*) from messages group by 1"
```

> `server` é o nome do serviço na rede do compose, porque o provedor roda dentro dele.

### Testes automatizados

Precisam de Redis e Postgres rodando (`docker compose up -d redis postgres`):

```bash
npm install
npm test
```

O teste principal sobe servidor, worker e provedor falso dentro do processo, manda **1.000 webhooks** com reenvios (inclusive simultâneos), falhas de resposta e "crash" do worker, e confere:

- 1.000 linhas no banco, nenhuma repetida;
- o provedor entregou **exatamente 1 resposta por mensagem**;
- os cenários ruins aconteceram de verdade (reenvios, falhas antes e depois de entregar, tentativas repetidas barradas).

Outros testes: validação de payload, HMAC, 50 webhooks idênticos ao mesmo tempo, e reenvio tardio depois que o job saiu da fila.

## Arquitetura

```
provedor ──POST /webhook──▶ server ──add(jobId)──▶ Redis (BullMQ) ──▶ worker ──▶ Postgres
                              │ 200 rápido                              │
                              └─ valida (zod + HMAC)                    └─ POST /messages (Idempotency-Key)
```

- **server** (`src/server.ts`): valida o payload, coloca na fila e responde 200. Não processa nada.
- **worker** (`src/worker.ts`): salva a mensagem, responde ao paciente e marca como enviada.
- **Fila**: BullMQ + Redis. Escolhi por trazer retry com backoff, concorrência e jobs falhos guardados prontos, e eu já conhecia a API. O custo é depender do Redis.
- **Banco**: Postgres, tabela `messages` com `id` como chave primária.

## Idempotência: três camadas

1. **Fila** (`jobId` = hash do id da mensagem): se duas cópias chegam ao mesmo tempo, o BullMQ cria só um job (a operação é atômica no Redis). Barra a maioria dos duplicados barato.
2. **Banco** (`INSERT ... ON CONFLICT DO NOTHING` + `reply_status`): é a fonte da verdade. Os jobs concluídos somem da fila depois de 1h; se o provedor reenviar depois disso, o job entra de novo, mas o worker vê `reply_status = 'sent'` e não responde. Só a fila não bastaria.
3. **Provedor** (`Idempotency-Key` = id da mensagem): ver abaixo.

## Falhas parciais: o caso difícil

O pior caso é a resposta ter sido **entregue**, mas a chamada devolver erro (500/timeout), ou o worker **morrer depois de enviar e antes de gravar** `sent`. Quando o job é tentado de novo, o worker não sabe se a primeira tentativa funcionou.

Não existe "exatamente uma vez" sem ajuda do outro lado. O que fazemos é **entrega pelo menos uma vez + chave de idempotência**: toda tentativa para a mesma mensagem manda o mesmo `Idempotency-Key`, e o provedor entrega só a primeira. Assim, repetir é seguro.

Fluxo no worker: salvar → (já `sent`? para) → enviar com chave → marcar `sent`. Se morrer entre o envio e a marcação, o retry reenvia com a mesma chave, o provedor ignora o duplicado e o worker marca `sent`. O teste simula esse crash (`crashAfterSendRate`).

**Premissa:** o provedor respeita `Idempotency-Key`. O provedor falso daqui respeita. Se o real não respeitar, essa garantia não existe, e seria preciso consultar o status da mensagem enviada antes de repetir, ou aceitar um duplicado raro. Dá para desligar a deduplicação do provedor falso (`PROVIDER_HONOR_IDEMPOTENCY=false`) e ver o sistema duplicar.

## Retry

Backoff exponencial do BullMQ (base 1s, 10 tentativas, configurável por `RETRY_ATTEMPTS` e `RETRY_BACKOFF_MS`). Quem lança o erro é o `sendReply`.

## Bônus feitos

- **HMAC**: se `WEBHOOK_SECRET` estiver definido, o header `x-signature` (HMAC-SHA256 do corpo bruto) é exigido, com comparação em tempo constante.
- **Dead letter queue**: jobs que esgotam as tentativas ficam guardados. `GET /dlq` lista e `POST /dlq/retry-all` reprocessa (header `x-admin-token`). Reprocessar é seguro pela idempotência.

## O que ficou de fora (de propósito)

- **Debounce por paciente** e **indicador de digitando**: não fiz.
- **Ordem por paciente com workers em paralelo** (o "núcleo difícil"): não fiz. Hoje duas mensagens do mesmo paciente podem ser processadas fora de ordem. Como resolver: usar o número do paciente como chave de grupo (BullMQ Pro tem grupos; no open source dá para um lock por paciente com `SET NX`, ou uma fila por hash do paciente com 1 worker por fila).
- Nada de métricas, tracing ou autenticação além do HMAC e do token de admin.

## Variáveis de ambiente

Veja `.env.example`.
