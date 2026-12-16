import assert from 'node:assert/strict'
import { appendFileSync, existsSync, writeFileSync } from 'node:fs'
import { setTimeout as delay } from 'node:timers/promises'
import { Effect, Result, Schema } from 'effect'
import * as Durable from 'effect-dbos'
import pg from 'pg'

const [dir, schema, id] = process.argv.slice(2)
const url = process.env.EFFECT_DBOS_TEST_URL
assert(url && /^ed_[0-9a-f]{32}$/.test(schema))
const mark = (file: string, value = id) => appendFileSync(`${dir}/${file}`, `${value}\n`)
const wait = (file: string) => Effect.promise(async () => {
  while (!existsSync(`${dir}/${file}`)) await delay(20)
})
const backlog = Durable.queue('backlog', { workerConcurrency: 1, minPollingIntervalMs: 30 })
const limited = Durable.queue('limited', { globalConcurrency: 2, workerConcurrency: 1,
  rateLimit: { limitPerPeriod: 3, periodSec: 1 }, minPollingIntervalMs: 30 })
const hosts = Durable.queue('hosts', { partitionConcurrency: 1,
  partitionRateLimit: { limitPerPeriod: 1, periodSec: 1 }, minPollingIntervalMs: 30 })
const job = Durable.workflow('work', {
  input: Schema.String, success: Schema.String,
  execute: key => Effect.gen(function* () {
    yield* Durable.step('checkpoint', Effect.sync(() => mark(`first-${key}`)), { success: Schema.Void })
    return yield* Durable.step('finish', Effect.gen(function* () {
      mark(`second-${key}`)
      if (key.startsWith('other')) yield* Effect.never
      if (key.startsWith('block')) yield* wait('release')
      else if (key === 'outage') yield* wait('offline')
      else yield* Effect.sleep('180 millis')
      return id
    }), { success: Schema.String })
  }),
})
const cron = Durable.schedule('clock', {
  context: Schema.String, success: Schema.Void,
  execute: ({ scheduledDate }) => Durable.step('tick', Effect.sync(() => {
    mark('ticks', `${scheduledDate.getTime()} ${id}`)
  }), { success: Schema.Void }),
})
const pool = id === 'c' ? undefined : new pg.Pool({ connectionString: url, max: 12,
  keepAlive: true, keepAliveInitialDelayMillis: 5000, connectionTimeoutMillis: 3000 })
const live = Durable.layer({ name: 'fleet', systemDatabasePool: pool, systemDatabaseUrl: url, systemDatabaseSchemaName: schema,
  executorID: id, applicationVersion: 'v1', schedulerPollingIntervalMs: 100, runMigrations: id === 'a',
}, [job, cron], {
  queues: [backlog, limited, hosts], fleet: { heartbeat: 200, deadAfter: 2000, node: `node-${id}`, metadata: { id } },
  onEvent: event => { if (event.type === 'recovered') mark('recovered', event.workflowId) },
})
await Effect.runPromise(Effect.provide(Effect.gen(function* () {
  if (id === 'a') {
    yield* cron.apply('every-second', { cron: '* * * * * *', context: 'test', cronTimezone: 'UTC' })
  }
  mark(`ready-${id}`)
  yield* wait('go')
  yield* job.start(`other-${id}`, { id: `other-${id}` })
  yield* job.start(`block-${id}`, { id: `block-${id}` })
  if (id === 'a') {
    for (let i = 0; i < 12; i++) {
      const key = i < 3 ? `block-q${i}` : `tail-${i}`
      yield* job.start(key, { id: key, queue: backlog.name, deduplicationID: key })
    }
    for (let i = 0; i < 8; i++) {
      yield* job.start(`limit-${i}`, { id: `limit-${i}`, queue: limited.name })
      yield* job.start(`host-${i}`, { id: `host-${i}`, queue: hosts.name, partitionKey: String(i % 2) })
    }
    const duplicate = yield* Effect.result(job.start('duplicate', { queue: backlog.name, deduplicationID: 'tail-11' }))
    assert(Result.isFailure(duplicate) && duplicate.failure instanceof Durable.WorkflowConflict)
    mark('submitted')
  }
  yield* wait('inspect')
  const workers = yield* Durable.listExecutors
  assert.equal(workers.filter(worker => worker.alive).length, 2)
  assert(workers.some(worker => !worker.alive && worker.metadata?.id === worker.executorId))
  mark(`checked-${id}`)
  yield* wait(`outage-${id}`)
  const handle = yield* job.start('outage', { id: 'outage' })
  for (let i = 0; i < 12; i++) yield* job.start(`offline-${i}`, { id: `offline-${i}`, queue: backlog.name })
  writeFileSync(`${dir}/outage-ready`, '')
  assert.equal(yield* handle.result, id)
  mark('outage-complete')
  yield* Effect.never
}), live))
