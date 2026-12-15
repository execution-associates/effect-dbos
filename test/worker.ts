import assert from 'node:assert/strict'
import { appendFileSync } from 'node:fs'
import { setTimeout as delay } from 'node:timers/promises'
import pg from 'pg'
import { DBOS } from '@dbos-inc/dbos-sdk'
import { Context, Effect, Layer, Result, Schema } from 'effect'
import * as Durable from 'effect-dbos'
import { pglite } from 'effect-dbos/pglite'
import { benchmark, sample } from './bench.ts'
import { disconnect, faults } from './faults.ts'

const [dir, phase, schema, started] = process.argv.slice(2)
assert(dir && /^ed_[0-9a-f]{32}$/.test(schema))
const url = process.env.EFFECT_DBOS_TEST_URL
const options = { name: 'effect-test', applicationVersion: 'v1' }
const local = { ...options, dataDir: `${dir}/pg` }
const postgres = { ...options, systemDatabaseUrl: url, systemDatabaseSchemaName: schema }

class Rejected extends Schema.TaggedError<Rejected>()('Rejected', { code: Schema.Number }) {}
class Recorder extends Context.Service<Recorder, { record: (text: string) => void }>()('Recorder') {}
const recorder = Layer.succeed(Recorder, {
  record: text => appendFileSync(`${dir}/effects`, text + '\n'),
})

const reject = Durable.step('reject', Effect.gen(function* () {
  const log = yield* Recorder
  log.record('reject')
  return yield* Effect.fail(new Rejected({ code: 409 }))
}), { success: Schema.Void, error: Rejected })

const demo = Durable.workflow('demo', {
  input: Schema.DateFromString,
  success: Schema.Number,
  execute: date => Effect.gen(function* () {
    const first = yield* Durable.step('first', Effect.gen(function* () {
      const log = yield* Recorder
      yield* Effect.promise(() => delay(2))
      assert(DBOS.isInStep())
      log.record('first')
      return date
    }), { success: Schema.DateFromString })
    const rejected = yield* Effect.result(reject)
    assert(Result.isFailure(rejected) && rejected.failure instanceof Rejected)
    assert.equal(rejected.failure.code, 409)
    yield* Durable.sleep('25 millis')
    // Kill only this child, after both step outcomes and the timer are durable.
    if (phase === 'interrupt') process.kill(process.pid, 'SIGKILL')
    return yield* Durable.step('second', Effect.gen(function* () {
      const log = yield* Recorder
      log.record('second')
      return first.getTime() * 2
    }), { success: Schema.Number })
  }),
})
const denied = Durable.workflow('denied', {
  input: Schema.Void, success: Schema.Void, error: Rejected,
  execute: () => reject,
})
const crash = Durable.workflow('defect', {
  input: Schema.Void, success: Schema.Void, error: Rejected,
  execute: () => Effect.die(new Error('unexpected defect')),
})

const pause = Durable.workflow('pause', {
  input: Schema.String, success: Schema.String,
  execute: value => Effect.gen(function* () {
    yield* Durable.sleep('500 millis')
    return yield* Durable.step('echo', Effect.sync(() => `${DBOS.workflowID}/${value}`), { success: Schema.String })
  }),
})

const recovery = Effect.gen(function* () {
  const client = yield* Durable.Client
  const handle = phase === 'recover' || phase === 'benchmark'
    ? yield* demo.get('job')
    : yield* demo.start(new Date(21), { id: 'job' })
  assert.equal(yield* handle.result, 42)
  if (phase === 'benchmark') return yield* benchmark(dir, Date.now() - Number(started))
  assert.equal((yield* handle.status).status, 'SUCCESS')
  const steps = yield* Effect.promise(() => DBOS.listWorkflowSteps('job'))
  assert.deepEqual(steps?.map(s => s.name), ['first', 'reject', 'DBOS.sleep', 'second'])
  assert(steps?.[1].error)
  const failed = phase === 'recover' ? yield* denied.start(undefined, { id: 'bad' }) : yield* denied.get('bad')
  const outcome = yield* Effect.result(failed.result)
  assert(Result.isFailure(outcome) && outcome.failure instanceof Rejected)
  assert.equal(outcome.failure.code, 409)
  const control = yield* client.get('bad')
  assert.equal((yield* control.status).status, 'ERROR')
  const mismatch = yield* Effect.result(demo.get('bad'))
  assert(Result.isFailure(mismatch) && mismatch.failure instanceof Durable.WorkflowConflict)
  const missing = yield* Effect.result(client.get('missing'))
  assert(Result.isFailure(missing) && missing.failure instanceof Durable.WorkflowNotFound)
  if (phase === 'recover') {
    const broken = yield* crash.start(undefined, { id: 'defect' })
    const failure = yield* Effect.result(broken.result)
    assert(Result.isFailure(failure) && failure.failure instanceof Durable.DurableError)
    assert.equal((yield* broken.status).status, 'ERROR')
    const other = url ? Durable.layer(postgres, [pause]) : pglite(local, [pause])
    const collision = yield* Effect.result(Effect.provide(Effect.void, other))
    assert(Result.isFailure(collision) && collision.failure.operation === 'configure')
    const invalid = yield* Effect.result(pause.start(42 as unknown as string, { id: 'invalid' }))
    assert(Result.isFailure(invalid) && invalid.failure instanceof Durable.SerializationError)
    assert(Result.isFailure(yield* Effect.result(client.get('invalid'))))
    const paused = yield* pause.start('once', { id: 'cancel-me' })
    const controls = yield* client.get(paused.id)
    yield* controls.cancel
    assert.equal((yield* paused.status).status, 'CANCELLED')
    // Let the original execution observe cancellation before resuming it.
    yield* Effect.sleep('750 millis')
    yield* controls.resume
    assert.equal(yield* paused.result, 'cancel-me/once')
    assert.equal((yield* paused.status).status, 'SUCCESS')
    const parallel = yield* Effect.forEach(['a', 'b', 'c'], id => Effect.gen(function* () {
      const h = yield* pause.start(id.toUpperCase(), { id })
      return yield* h.result
    }), { concurrency: 3 })
    assert.deepEqual(parallel, ['a/A', 'b/B', 'c/C'])
  } else if (url) {
    const submission = Effect.provideService(pause.start('retry', { id: 'disconnect' }), Durable.Client, client)
    const retried = yield* Effect.promise(() => disconnect(url, schema, () => Effect.runPromise(submission)))
    assert.equal(yield* retried.result, 'disconnect/retry')
    assert.equal((yield* retried.status).status, 'SUCCESS')
  }
})

// Tag the fault-injection pool uniquely. No other session is eligible for termination.
const pool = url && phase === 'replay' ? new pg.Pool({ connectionString: url, application_name: schema }) : undefined
const fault = faults(dir, phase)
const definitions = [demo, denied, crash, pause, sample, ...fault.workflows]
const settings = { shutdownTimeout: phase === 'lifecycle' ? 75 : 5_000 }
const contenders = phase === 'left' || phase === 'right'
const config = contenders ? { ...postgres, executorID: phase, runMigrations: false } : postgres
const live = (url
  ? Durable.layer({ ...config, systemDatabasePool: pool }, definitions, settings)
  : pglite(local, definitions, settings)).pipe(Layer.provide(recorder))
try {
  if (phase === 'lifecycle') await fault.lifecycle(live)
  else if (contenders || ['before', 'after', 'both'].includes(phase)) {
    await Effect.runPromise(Effect.provide(fault.exercise(), live))
  } else {
    assert(['interrupt', 'recover', 'replay', 'benchmark'].includes(phase))
    await Effect.runPromise(Effect.provide(recovery, live))
  }
} finally {
  await pool?.end()
}
assert(!DBOS.isInitialized())
console.log(`Verified ${phase}`)
