import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Error as SDK } from '@dbos-inc/dbos-sdk'
import { DBOSJSON, deserializeResError, serializeResErrorWithSerializer } from '@dbos-inc/dbos-sdk/internal/serialization'
import { Cause, Context, Effect, Exit, Schema } from 'effect'
import {
  DatabaseError, DurableError, ReplayError, RuntimeError, SerializationError,
  WorkflowCancelled, WorkflowConflict, WorkflowNotFound, WorkflowTimeout,
} from 'effect-dbos'
import { attempt, boundary, classify, wire } from '../dist/boundary.js'

// Exercise DBOS's actual error serializer, including plain-object retry entries.
async function persisted(error: Error) {
  const { serializedValue, serialization } = await serializeResErrorWithSerializer(error, DBOSJSON, DBOSJSON.name())
  return deserializeResError(serializedValue, serialization, DBOSJSON)
}

async function rejection(promise: Promise<unknown>): Promise<Error> {
  try { await promise }
  catch (error) {
    assert(error instanceof Error)
    return error
  }
  assert.fail('Expected a rejected DBOS operation')
}

class Denied extends Schema.TaggedError<Denied>()('Denied', { at: Schema.DateFromString }) {}
const output = boundary({ success: Schema.Void, error: Denied })
const context = Context.empty()

test('native SDK failures retain their classification on replay', async () => {
  for (const [source, Expected] of [
    [new SDK.DBOSNonExistentWorkflowError('missing'), WorkflowNotFound],
    [new SDK.DBOSWorkflowCancelledError('self'), WorkflowCancelled],
    [new SDK.DBOSAwaitedWorkflowCancelledError('child'), WorkflowCancelled],
    [new SDK.DBOSConflictingWorkflowError('id', 'different workflow'), WorkflowConflict],
    [new SDK.DBOSQueueDuplicatedError('id', 'queue', 'key'), WorkflowConflict],
    [new SDK.DBOSStepTimeoutError('step', 5), WorkflowTimeout],
    [new SDK.DBOSStreamTimeoutError('id', 'events', 10), WorkflowTimeout],
    [new SDK.DBOSUnexpectedStepError('id', 2, 'expected', 'recorded'), ReplayError],
    [new SDK.DBOSStepNondeterminismError('id', 2), ReplayError],
    [new SDK.DBOSAwaitedWorkflowExceededMaxRecoveryAttempts('id'), ReplayError],
    [new SDK.DBOSInvalidWorkflowInputError('job', 'invalid'), SerializationError],
  ] as const) {
    for (const cause of [source, await persisted(source)]) {
      const error = await Effect.runPromise(Effect.flip(attempt('submit', () => Promise.reject(cause))))
      assert(error instanceof DurableError && error instanceof Expected, source.message)
      assert.equal(error.operation, 'submit')
      assert.equal(error.cause, cause)
    }
  }
})

test('database failures keep the outer diagnostic and do not swallow unrelated errors', async () => {
  const pg = Object.assign(new Error('deadlock'), { code: '40P01' })
  const network = Object.assign(new Error('refused'), { code: 'ECONNREFUSED' })
  for (const cause of [pg, await persisted(pg), new AggregateError([network]), new SDK.DBOSInitializationError('launch', network)]) {
    const error = classify('query', cause)
    assert(error instanceof DatabaseError)
    assert.equal(error.cause, cause)
  }
  const unrelated = new Error('unknown')
  unrelated.cause = unrelated
  assert(classify('query', unrelated) instanceof RuntimeError)
})

test('only the final retry determines the typed failure, live and persisted', async () => {
  const denied = await rejection(output.run(Effect.fail(new Denied({ at: new Date(42) })), context))
  const timeout = new SDK.DBOSStepTimeoutError('fetch', 50)
  const retries = new SDK.DBOSMaxStepRetriesError('fetch', 2, [timeout, denied])
  for (const cause of [denied, await persisted(denied), retries, await persisted(retries)]) {
    const result = await Effect.runPromise(Effect.flip(output.read('fetch', () => Promise.reject(cause))))
    assert(result instanceof Denied)
    assert.equal(result.at.getTime(), 42)
  }
  const expired = await persisted(new SDK.DBOSMaxStepRetriesError('fetch', 2, [denied, timeout]))
  const timedOut = output.read('fetch', () => Promise.reject(expired))
  assert.equal(await Effect.runPromise(Effect.catchTag(timedOut, 'WorkflowTimeout', () => Effect.succeed('expired'))), 'expired')
  const unrelated = new AggregateError([denied])
  assert(await Effect.runPromise(Effect.flip(output.read('fetch', () => Promise.reject(unrelated)))) instanceof RuntimeError)
})

test('adapter failures preserve their class and original operation through DBOS retries', async () => {
  const source = new ReplayError({ operation: 'charge', cause: new Error('step order changed') })
  const saved = await persisted(new SDK.DBOSMaxStepRetriesError('child', 1, [source]))
  const error = await Effect.runPromise(Effect.flip(output.read('parent', () => Promise.reject(saved))))
  assert(error instanceof ReplayError)
  assert.equal(error.operation, 'charge')
  assert(error.cause instanceof Error)
  assert.equal(error.cause.message, 'step order changed')
})

test('DBOS control exceptions return to the executor without losing identity', async () => {
  for (const signal of [new SDK.DBOSWorkflowCancelledError('self'), new SDK.DBOSWorkflowConflictError('self')]) {
    const operation = attempt('step', () => Promise.reject(signal))
    assert.equal(await rejection(output.run(operation, context)), signal)
  }
  const controller = new AbortController()
  const timeout = new SDK.DBOSStepTimeoutError('step', 5)
  controller.abort(timeout)
  let started = false
  const program = Effect.sync(() => { started = true })
  assert.equal(await rejection(output.run(program, context, controller.signal)), timeout)
  assert.equal(started, false)
})

test('a remote defect is not decoded as a domain failure and a remote interruption is not a local interrupt', async () => {
  const domain = new Denied({ at: new Date(0) })
  for (const [program, kind] of [[Effect.die(domain), 'defect'], [Effect.interrupt, 'interruption']] as const) {
    const saved = await persisted(await rejection(output.run(program, context)))
    const error = await Effect.runPromise(Effect.flip(output.read('result', () => Promise.reject(saved))))
    assert(error instanceof RuntimeError)
    assert.equal(error.kind, kind)
  }
})

test('interrupting a read aborts the running step and runs its finalizers', async () => {
  const controller = new AbortController()
  let finalized = false
  const program = Effect.ensuring(Effect.never, Effect.sync(() => { finalized = true }))
  let running: Promise<unknown> | undefined
  const waiting = Effect.runPromiseExit(output.read('step', signal => {
    running = output.run(program, context, signal)
    return running
  }), { signal: controller.signal })
  controller.abort()
  const exit = await waiting
  assert(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause))
  assert(running)
  const error = await rejection(running)
  assert(error instanceof RuntimeError && error.kind === 'interruption')
  assert(finalized)
})

test('evolving a schema reads old checkpoints and writes the new shape, without defaulting invalid values', async () => {
  const previous = wire(Schema.Struct({ id: Schema.String }))
  const current = Schema.Struct({
    id: Schema.String,
    currency: Schema.String.pipe(Schema.withDecodingDefaultKey(Effect.succeed('USD'))),
  })
  const old = previous.encode({ id: 'invoice' })
  const invoice = boundary({ success: current, error: Denied })
  const migrated = await Effect.runPromise(invoice.read('invoice', async () => old))
  assert.deepEqual(migrated, { id: 'invoice', currency: 'USD' })
  const updated = { ...migrated, currency: 'EUR' }
  assert.deepEqual(await invoice.run(Effect.succeed(updated), context), updated)
  const invalid = invoice.read('invoice', async () => ({ ...updated, currency: 42 }))
  assert(await Effect.runPromise(Effect.flip(invalid)) instanceof SerializationError)
  assert.throws(() => previous.encode({ id: false as unknown as string }), SerializationError)
})

test('a persisted v1 domain error with an incompatible schema is a serialization failure', async () => {
  const old = boundary({ success: Schema.Void, error: Schema.Number })
  const cause = await persisted(await rejection(old.run(Effect.fail(0), context)))
  const read = output.read('result', () => Promise.reject(cause))
  const error = await Effect.runPromise(Effect.flip(read))
  assert(error instanceof SerializationError)
  assert.equal(error.operation, 'result')
})
