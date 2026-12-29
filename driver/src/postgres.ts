import type { RemoteConfig } from '@getdory/app-protocol';
import pg from 'pg';
import Cursor from 'pg-cursor';
import { address, checked } from './shared.ts';
import { sqlDriver } from './sql.ts';

const types = new Map<number, string>(Object.entries(pg.types.builtins).map(([name, oid]) => [Number(oid), name]));
export async function connect({ remote }: RemoteConfig, signal: AbortSignal) {
    const { host, port, tls } = address(remote);
    const database = checked(remote.database);
    const user = checked(remote.username);
    return sqlDriver(
        'postgres',
        'public',
        async (sql, limit, s, schema) => {
            const client = new pg.Client({
                host,
                port,
                user,
                password: remote.password || '',
                database,
                ssl: tls ?? false,
                application_name: 'Dory',
                connectionTimeoutMillis: 10000,
                statement_timeout: 120000,
            });
            client.on('error', () => {
                /* The pending operation reports its failure through the driver boundary. */
            });
            const cancel = () => {
                void client.end().catch(() => {});
            };
            s.addEventListener('abort', cancel, { once: true });
            try {
                await client.connect();
                s.throwIfAborted();
                await client.query('BEGIN READ ONLY');
                await client.query("SELECT set_config('search_path',quote_ident($1),true)", [schema]);
                const cursor = client.query(new Cursor<unknown[]>(sql, [], { rowMode: 'array' }));
                try {
                    return await new Promise<import('@getdory/app-protocol').RemoteSqlResult>((resolve, reject) => {
                        cursor.read(limit + 1, (error, values, result) => {
                            if (error) return reject(error);
                            const columns = result.fields.map(field => ({
                                name: field.name,
                                type: types.get(field.dataTypeID) ?? 'OID ' + field.dataTypeID,
                            }));
                            const rows = values
                                .slice(0, limit)
                                .map(row =>
                                    row.map(value =>
                                        value instanceof Date ? value.toISOString() : Buffer.isBuffer(value) ? value.toString('base64') : value,
                                    ),
                                );
                            resolve({ rows, columns, truncated: values.length > limit });
                        });
                    });
                } finally {
                    if (!s.aborted) await cursor.close();
                }
            } finally {
                s.removeEventListener('abort', cancel);
                await client.end().catch(() => {});
            }
        },
        signal,
    );
}
