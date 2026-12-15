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
const settings = { queues: schedulingQueues, telemetry: telemetryOptions }
const live = url
  ? Durable.layer({ ...config, systemDatabaseUrl: url, systemDatabaseSchemaName: schema }, definitions, settings)
  : pglite({ ...config, dataDir: `${dir}/pg` }, definitions, settings)
await Effect.runPromise(Effect.provide(Effect.gen(function* () {
  yield* core()
  yield* messaging()
  yield* scheduling()
  yield* telemetry()
}), live.pipe(Layer.provide(coreServices))))
assert(!DBOS.isInitialized())
console.log('Verified features')
