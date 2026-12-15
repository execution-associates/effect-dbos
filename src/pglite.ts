import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { PGlite } from '@electric-sql/pglite'
import { PGLiteSocketServer } from '@electric-sql/pglite-socket'
import { Effect } from 'effect'
import pg from 'pg'
import { attempt } from './boundary.js'
import { type Definition, makeLayer } from './durable.js'

/** One worker per data directory. Requires Unix domain sockets. */
export function pglite<R>(options: {
  dataDir: string
  name: string
  applicationVersion: string
}, workflows: readonly Definition<R>[]) {
  return makeLayer(Effect.gen(function* () {
    const host = yield* Effect.acquireRelease(
      attempt('socket directory', () => mkdtemp(join(tmpdir(), 'effect-dbos-'))),
      path => Effect.promise(() => rm(path, { recursive: true, force: true })),
    )
    const db = yield* Effect.acquireRelease(
      attempt('open PGlite', () => PGlite.create(options.dataDir)),
      db => Effect.promise(() => db.close()),
    )
    const server = new PGLiteSocketServer({ db, path: join(host, '.s.PGSQL.5432') })
    yield* Effect.acquireRelease(
      attempt('start socket', () => server.start()),
      () => Effect.promise(() => server.stop()),
    )
    const pool = yield* Effect.acquireRelease(
      Effect.sync(() => new pg.Pool({ host, user: 'postgres', port: 5432, database: 'postgres',
        max: 1, idleTimeoutMillis: 0, connectionTimeoutMillis: 10_000 })),
      pool => Effect.promise(() => pool.end()),
    )
    return { name: options.name, applicationVersion: options.applicationVersion,
      systemDatabasePool: pool, useListenNotify: false }
  }), workflows)
}
