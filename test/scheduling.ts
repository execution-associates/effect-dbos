import assert from 'node:assert/strict'
import { setTimeout as delay } from 'node:timers/promises'
import { DBOS } from '@dbos-inc/dbos-sdk'
import { Effect, Result, Schema } from 'effect'
import * as Durable from 'effect-dbos'

const serial = Durable.queue('scheduling-serial', {
  globalConcurrency: 1,
  workerConcurrency: 1,
  rateLimit: { limitPerPeriod: 2, periodSec: 1 },
  minPollingIntervalMs: 50,
})

let active = 0
const queued = Durable.workflow('scheduling-work', {
  input: Schema.Number,
  success: Schema.Number,
  execute: n => Durable.step('serial-work', Effect.promise(async () => {
    active++
    try {
      assert.equal(active, 1, 'serial jobs must not overlap')
      return await delay(100, n * 2)
    } finally {
      active--
    }
  }), { success: Schema.Number }),
})

const recurring = Durable.schedule('scheduling-recurring', {
  version: '1',
  context: Schema.DateFromString,
  success: Schema.Number,
  execute: ({ scheduledDate, context }) => Effect.succeed(scheduledDate.getTime() - context.getTime()),
})

const partitioned = Durable.queue('partitioned', { partitionConcurrency: 1, minPollingIntervalMs: 50 })
export const schedulingQueues = [serial, partitioned] as const
export const schedulingWorkflows = [queued, recurring] as const

export function scheduling() {
  return Effect.gen(function* () {
    const missing = yield* Effect.result(queued.start(0, { queue: partitioned.name }))
    assert(Result.isFailure(missing))
    const partition = yield* queued.start(0, { queue: partitioned.name, partitionKey: 'example', priority: 4 })
    assert.equal(yield* partition.result, 0)
    assert.equal((yield* partition.status).queuePartitionKey, 'example')
    assert.equal((yield* partition.status).priority, 4)
    const jobs = yield* Effect.forEach([1, 2, 3], n =>
      queued.start(n, { id: `scheduling-job-${n}`, queue: serial.name }))
    const depth = (yield* Durable.queueDepth).find(row => row.queue === serial.name)
    assert(depth && depth.enqueued > 0 && depth.pending <= 1)
    const results = yield* Effect.forEach(jobs, job => job.result, { concurrency: 3 })
    assert.deepEqual(results, [2, 4, 6])
    const claims = yield* Effect.forEach(jobs, job => Effect.gen(function* () {
      const status = yield* job.status
      assert.equal(status.queueName, serial.name)
      assert(status.dequeuedAt !== undefined)
      return status.dequeuedAt
    }))
    // Compare DBOS's database timestamps, not wall time spent waiting for results.
    assert(Math.max(...claims) - Math.min(...claims) >= 1000, 'at most two starts per second')

    const scheduleName = 'scheduling-every-second'
    const options = {
      cron: '* * * * * *',
      cronTimezone: 'UTC',
      context: new Date(123),
      queue: serial.name,
    }
    const invalid = yield* Effect.result(recurring.apply(scheduleName, { ...options, cron: 'invalid' }))
    assert(Result.isFailure(invalid) && invalid.failure instanceof Durable.DurableError)
    yield* Effect.acquireUseRelease(
      recurring.apply(scheduleName, options),
      () => Effect.gen(function* () {
        // Re-applying on startup must not collide with an existing schedule.
        yield* recurring.apply(scheduleName, options)
        // Observe an actual cron tick rather than manually invoking the workflow.
        while (true) {
          const [run] = yield* Effect.promise(() => DBOS.listWorkflows({
            scheduleName,
            status: ['PENDING', 'SUCCESS', 'ERROR'],
            sortDesc: false,
            limit: 1,
            loadOutput: false,
          }))
          if (run) {
            assert.equal(run.queueName, serial.name)
            const date = run.input?.[0]
            assert(date instanceof Date)
            assert.equal(date.getMilliseconds(), 0)
            const handle = yield* recurring.get(run.workflowID)
            assert.equal(yield* handle.result, date.getTime() - options.context.getTime())
            break
          }
          yield* Effect.sleep('100 millis')
        }
      }),
      () => Effect.promise(() => DBOS.deleteSchedule(scheduleName)),
    )
  }).pipe(Effect.timeout('12 seconds'))
}
