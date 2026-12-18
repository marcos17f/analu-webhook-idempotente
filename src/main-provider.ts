import { config } from './config.js';
import { buildProvider } from './provider.js';

const app = buildProvider({
  failRate: Number(process.env.PROVIDER_FAIL_RATE ?? 0.1),
  honorIdempotencyKey: process.env.PROVIDER_HONOR_IDEMPOTENCY !== 'false',
});
await app.listen({ port: config.providerPort, host: '0.0.0.0' });
console.log(`provedor falso na porta ${config.providerPort}`);
