import { createHash } from 'node:crypto';
import { z } from 'zod';

// Formato do webhook enviado pelo provedor.
export const webhookSchema = z.object({
  event: z.literal('message.received'),
  message: z.object({
    id: z.string().min(1).max(200),
    from: z.string().min(1),
    to: z.string().min(1),
    text: z.string(),
    timestamp: z.string().datetime({ offset: true }),
  }),
});

export type WebhookPayload = z.infer<typeof webhookSchema>;

// O BullMQ usa o jobId para impedir jobs repetidos na fila. Como o id da mensagem vem
// de fora (pode ter ":" ou outros caracteres que o BullMQ não aceita), usamos um hash.
export function jobIdFor(messageId: string): string {
  return createHash('sha256').update(messageId).digest('hex');
}
