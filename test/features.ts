import assert from 'node:assert/strict'
import { DBOS } from '@dbos-inc/dbos-sdk'
import { Effect, Layer } from 'effect'
import * as Durable from 'effect-dbos'
import { pglite } from 'effect-dbos/pglite'
import { core, coreWorkflows, coreServices } from './core.ts'
import { messaging, messagingWorkflows } from './messaging.ts'
import { scheduling, schedulingWorkflows, schedulingQueues } from './scheduling.ts'
import { telemetry, telemetryWorkflows, telemetryOptions } from './telemetry.ts'

const [dir, , schema] = process.argv.slice(2)
assert(dir && /^ed_[0-9a-f]{32}$/.test(schema))
const url = process.env.EFFECT_DBOS_TEST_URL
const definitions = [...coreWorkflows, ...messagingWorkflows, ...schedulingWorkflows, ...telemetryWorkflows]
const config = { name: 'effect-test', applicationVersion: 'v1', enablePatching: true, schedulerPollingIntervalMs: 100 }
const events: Durable.LifecycleEvent[] = []
const settings = { queues: schedulingQueues, telemetry: telemetryOptions,
  async onEvent(event: Durable.LifecycleEvent) {
    assert(!DBOS.isWithinWorkflow())
    events.push(event)
    throw new Error('unavailable')
  },
}
const live = url
  ? Durable.layer({ ...config, systemDatabaseUrl: url, systemDatabaseSchemaName: schema }, definitions, settings)
  : pglite({ ...config, dataDir: `${dir}/pg` }, definitions, settings)
await Effect.runPromise(Effect.provide(Effect.gen(function* () {
  yield* core()
  yield* messaging()
  yield* scheduling()
  yield* telemetry()
  const jobs = yield* Durable.listWorkflows({ status: 'SUCCESS', workflowName: 'scheduling-work',
    queueName: 'scheduling-serial', startTime: new Date(0).toISOString(), endTime: new Date().toISOString() })
  assert.equal(jobs.length, 3)
  assert(jobs.every(job => job.durationMs >= 100 && job.input === undefined && job.output === undefined))
  const [step] = yield* Durable.listWorkflowSteps('scheduling-job-1')
  assert.equal(step.name, 'serial-work')
  assert(!step.failed && step.durationMs !== undefined && step.durationMs >= 95)
  assert.deepEqual(yield* Durable.listExecutors, [])
  yield* Effect.promise(() => new Promise<void>(resolve => setImmediate(resolve)))
  const observed = events.filter(e => e.workflowId === 'scheduling-job-1')
  assert.deepEqual(observed.map(e => e.type), ['enqueued', 'started', 'stepCompleted', 'completed'])
  assert(observed.every(e => e.queue === 'scheduling-serial' && e.executorId === DBOS.executorID))
  assert(events.some(e => e.workflowId === 'telemetry-error' && e.type === 'failed'))
  assert(events.some(e => e.type === 'stepCompleted' && e.attempt === 2 && e.success && e.durationMs >= 0))
}), live.pipe(Layer.provide(coreServices))))
assert(!DBOS.isInitialized())
console.log('Verified features')
