import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs'
import { setTimeout as delay } from 'node:timers/promises'
import { DBOS } from '@dbos-inc/dbos-sdk'
import { Deferred, Effect, type Layer, Result, Schema } from 'effect'
import * as Durable from 'effect-dbos'
import pg from 'pg'

export function faults(dir: string, phase: string) {
  const charge = Durable.workflow('charge', {
    input: Schema.Void, success: Schema.String,
    execute: () => Durable.step('debit', Effect.gen(function* () {
      const { workflowId, idempotencyKey } = yield* Durable.StepContext
      assert.equal(workflowId, 'payment')
      assert(idempotencyKey)
      appendFileSync(`${dir}/attempts`, `${idempotencyKey}\n`)
      // Model an external store with a unique constraint on the caller-supplied key.
      const digest = createHash('sha256').update(idempotencyKey).digest('hex')
      const receipt = `${dir}/receipt-${digest}`
      try {
        writeFileSync(receipt, idempotencyKey, { flag: 'wx' })
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error
        assert.equal(readFileSync(receipt, 'utf8'), idempotencyKey)
      }
      if (phase === 'before') process.kill(process.pid, 'SIGKILL')
      return idempotencyKey
    }), { success: Schema.String }),
  })

  async function rendezvous(stage: string) {
    const deadline = Date.now() + 30_000
    while (!existsSync(`${dir}/left-${stage}`) || !existsSync(`${dir}/right-${stage}`)) {
      assert(Date.now() < deadline, `Missing contender at ${stage}`)
      await delay(10)
    }
  }
  const contend = Durable.workflow('contend', {
    input: Schema.Void, success: Schema.String,
    execute: () => Durable.step('write', Effect.promise(async () => {
      // Neither submission can possibly observe a completed workflow at start time.
      await rendezvous('submitted')
      appendFileSync(`${dir}/contended`, 'once\n')
      return 'done'
    }), { success: Schema.String }),
  })

  const started = Effect.runSync(Deferred.make<AbortSignal>())
  let finalized = false
  const drain = Durable.workflow('drain', {
    input: Schema.Void, success: Schema.String,
    execute: () => Durable.step('slow', Effect.promise(async signal => {
      if (finalized) return 'recovered'
      Effect.runSync(Deferred.succeed(started, signal))
      await delay(30_000, undefined, { signal })
      return 'uninterrupted'
    }).pipe(Effect.ensuring(Effect.sync(() => { finalized = true }))), { success: Schema.String }),
  })

  function exercise() {
    return Effect.gen(function* () {
      if (phase === 'before' || phase === 'after') {
        const handle = phase === 'before'
          ? yield* charge.start(undefined, { id: 'payment' })
          : yield* charge.get('payment')
        assert.equal(yield* handle.result, readFileSync(`${dir}/attempts`, 'utf8').split('\n')[0])
        const steps = yield* Effect.promise(() => DBOS.listWorkflowSteps(handle.id))
        assert.deepEqual(steps?.map(step => step.name), ['debit'])
        return
      }
      const sides = phase === 'both' ? ['left', 'right'] : [phase]
      yield* Effect.forEach(sides, side => Effect.gen(function* () {
        writeFileSync(`${dir}/${side}-ready`, '')
        yield* Effect.promise(() => rendezvous('ready'))
        const handle = yield* contend.start(undefined, { id: 'contended' })
        writeFileSync(`${dir}/${side}-submitted`, '')
        assert.equal(yield* handle.result, 'done')
        assert.equal((yield* handle.status).status, 'SUCCESS')
        const steps = yield* Effect.promise(() => DBOS.listWorkflowSteps(handle.id))
        assert.deepEqual(steps?.map(step => step.name), ['write'])
      }), { concurrency: 2 })
    })
  }

  async function lifecycle(live: Layer.Layer<Durable.Client, Durable.DurableError>) {
    const stale = await Effect.runPromise(Effect.provide(Effect.gen(function* () {
      const client = yield* Durable.Client
      const handle = yield* drain.start(undefined, { id: 'drain' })
      const signal = yield* Deferred.await(started)
      return { client, handle, signal, at: Date.now() }
    }), live))
    assert(Date.now() - stale.at < 5_000, 'Configured short shutdown did not drain promptly')
    assert(stale.signal.aborted && finalized)
    assert(!DBOS.isInitialized())
    const staleCalls = [Effect.asVoid(stale.client.get('drain')), Effect.asVoid(stale.handle.status),
      Effect.asVoid(stale.handle.result)]
    const checkStale = Effect.forEach(staleCalls, call => Effect.gen(function* () {
      const result = yield* Effect.result(call)
      assert(Result.isFailure(result) && result.failure instanceof Durable.RuntimeError)
    }))
    await Effect.runPromise(checkStale)
    await Effect.runPromise(Effect.provide(Effect.gen(function* () {
      yield* checkStale
      const current = yield* drain.get('drain')
      assert.equal(yield* current.result, 'recovered')
      assert.equal((yield* current.status).status, 'SUCCESS')
    }), live))
  }

  return { workflows: [charge, contend, drain] as const, exercise, lifecycle }
}

/** Kill only this test worker's backend, precisely while its workflow INSERT is blocked. */
export async function disconnect<A>(url: string, schema: string, submit: () => Promise<A>) {
  assert(/^ed_[0-9a-f]{32}$/.test(schema))
  const admin = new pg.Client({ connectionString: url, connectionTimeoutMillis: 10_000 })
  async function terminate() {
    const deadline = Date.now() + 10_000
    while (Date.now() < deadline) {
      await admin.query('SELECT pg_stat_clear_snapshot()')
      const { rows } = await admin.query(`
        SELECT pg_terminate_backend(pid, 5000) AS killed FROM pg_stat_activity
        WHERE datname = current_database() AND application_name = $1
          AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
          AND query ILIKE '%INSERT%workflow_status%'`, [schema])
      if (rows.length) {
        assert.deepEqual(rows, [{ killed: true }])
        await admin.query('ROLLBACK')
        return
      }
      await delay(10)
    }
    assert.fail('No blocked DBOS submission found')
  }
  await admin.connect()
  try {
    await admin.query('BEGIN')
    await admin.query(`LOCK TABLE "${schema}".workflow_status IN SHARE MODE`)
    const [handle] = await Promise.all([submit(), terminate()])
    return handle
  } finally {
    await admin.end()
  }
}
