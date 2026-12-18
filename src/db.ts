import pg from 'pg';

const MIGRATION_LOCK_ID = 8421001;

export function createPool(connectionString: string): pg.Pool {
  return new pg.Pool({ connectionString, max: 20 });
}

// A chave primária (id) é a garantia final de que a mesma mensagem nunca é salva duas vezes.
// reply_status: 'pending' (ainda não respondemos) ou 'sent' (resposta confirmada pelo provedor).
export async function migrate(pool: pg.Pool): Promise<void> {
  const client = await pool.connect();
  try {
    // Advisory lock evita race condition de CREATE TABLE IF NOT EXISTS ao escalar vários workers.
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_ID]);
    await client.query(`
      CREATE TABLE IF NOT EXISTS messages (
        id                 TEXT PRIMARY KEY,
        from_number        TEXT NOT NULL,
        to_number          TEXT NOT NULL,
        body               TEXT NOT NULL,
        provider_timestamp TIMESTAMPTZ NOT NULL,
        received_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
        reply_status       TEXT NOT NULL DEFAULT 'pending' CHECK (reply_status IN ('pending', 'sent')),
        reply_attempts     INTEGER NOT NULL DEFAULT 0,
        replied_at         TIMESTAMPTZ
      )
    `);
  } finally {
    await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_ID]).catch(() => {});
    client.release();
  }
}
