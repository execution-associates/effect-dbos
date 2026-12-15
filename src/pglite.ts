import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { PGlite, type PGliteOptions } from '@electric-sql/pglite'
import { PGLiteSocketServer } from '@electric-sql/pglite-socket'
import { Effect } from 'effect'
import pg from 'pg'
import { attempt } from './boundary.js'
import { type Definition, makeLayer, type WorkerOptions } from './durable.js'

/** One worker per data directory. Requires Unix domain sockets. */
export function pglite<R>(config: {
  readonly dataDir: string
  readonly name: string
  readonly applicationVersion: string
  readonly enablePatching?: boolean
  readonly schedulerPollingIntervalMs?: number
  /**
   * Passed to `PGlite.create`. A compiled binary (`bun build --compile`) has no
   * PGlite files on disk, so it hands over `pgliteWasmModule`,
   * `initdbWasmModule` and `fsBundle` here.
   */
  readonly pglite?: Omit<PGliteOptions, 'dataDir'>
}, workflows: readonly Definition<R>[], options?: WorkerOptions) {
  return makeLayer(Effect.gen(function* () {
    const host = yield* Effect.acquireRelease(
      attempt('socket directory', () => mkdtemp(join(tmpdir(), 'effect-dbos-'))),
      path => Effect.promise(() => rm(path, { recursive: true, force: true })),
    )
    const db = yield* Effect.acquireRelease(
      attempt('open PGlite', () => PGlite.create(config.dataDir, config.pglite)),
      db => Effect.promise(() => db.close()),
    )
    yield* Effect.acquireRelease(
      attempt('start socket', async () => {
        const server = new PGLiteSocketServer({ db, path: join(host, '.s.PGSQL.5432') })
        await server.start()
        return server
      }),
      server => Effect.promise(() => server.stop()),
    )
    const pool = yield* Effect.acquireRelease(
      Effect.sync(() => new pg.Pool({ host, user: 'postgres', port: 5432, database: 'postgres',
        max: 1, idleTimeoutMillis: 0, connectionTimeoutMillis: 10_000 })),
      pool => Effect.promise(() => pool.end()),
    )
    return { name: config.name, applicationVersion: config.applicationVersion,
      enablePatching: config.enablePatching, schedulerPollingIntervalMs: config.schedulerPollingIntervalMs,
      systemDatabasePool: pool, useListenNotify: false }
  }), workflows, options)
}
