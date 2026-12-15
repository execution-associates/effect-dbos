import assert from 'node:assert/strict'
import { DBOS } from '@dbos-inc/dbos-sdk'
import { Context, Deferred, Effect, Exit, Fiber, Layer, Result, Schema } from 'effect'
import * as Durable from 'effect-dbos'

class Store extends Context.Service<Store, { account: string }>()('core/Store') {}
export const coreServices = Layer.succeed(Store, { account: 'ledger' })

class Rejected extends Schema.TaggedError<Rejected>()('CoreRejected', { account: Schema.String }) {}
const lookup = Durable.workflow('core-lookup', {
  version: 'v1', input: Schema.String, success: Schema.String, error: Rejected,
  execute: key => Effect.gen(function* () {
    const { account } = yield* Store
    return yield* Durable.step('lookup', Effect.gen(function* () {
      const store = yield* Store
      if (key === 'deny') return yield* Effect.fail(new Rejected({ account: store.account }))
      return `${account}/${store.account}/${key}`
    }), { success: Schema.String, error: Rejected })
  }),
})
const replacement = Durable.workflow('core-lookup', {
  version: 'v2', input: Schema.String, success: Schema.Null, execute: () => Effect.succeed(null),
})
const parent = Durable.workflow('core-parent', {
  input: Schema.Void, success: Schema.String, error: Rejected,
  execute: () => Effect.gen(function* () {
    const { account } = yield* Store
    const value = yield* Durable.child(lookup, account, { id: 'core-found' })
    const rejected = yield* Effect.result(Durable.child(lookup, 'deny'))
    assert(Result.isFailure(rejected) && rejected.failure instanceof Rejected)
    assert.equal(rejected.failure.account, account)
    assert.equal(yield* Durable.child(replacement, account, { id: 'core-null' }), null)
    return value
  }),
})

// Change just the code path between runs, as a deployment would. Rewinding only the
// last step forces the SDK to replay the actual earlier history under the new code.
let revision: 'legacy' | 'patch' | 'deprecate' | 'retired' = 'legacy'
const attempts: Array<{ id: string, step: number, key: string, attempt: number }> = []
const receipts: string[] = []
const migrated = Durable.workflow('core-migration', {
  input: Schema.Void, error: Schema.String,
  success: Schema.Struct({ id: Schema.String, time: Schema.Number, token: Schema.String, charge: Schema.String }),
  execute: () => Effect.gen(function* () {
    const id = yield* Durable.workflowId
    const time = yield* Durable.now
    const token = yield* Durable.uuid
    const upgraded = revision === 'legacy' ? false
      : revision === 'patch' ? yield* Durable.patch('fee')
      : revision === 'deprecate' ? yield* Durable.deprecatePatch('fee') : true
    const charge = yield* Durable.step(upgraded ? 'with-fee' : 'original', Effect.gen(function* () {
      const ctx = yield* Durable.StepContext
      assert.equal(ctx.workflowId, id)
      assert.equal(ctx.stepId, DBOS.stepID)
      assert.equal(ctx.maxAttempts, 2)
      attempts.push({ id, step: ctx.stepId, key: ctx.idempotencyKey, attempt: ctx.attempt })
      if (ctx.attempt === 1) return yield* Effect.fail('retry')
      return ctx.name
    }), { success: Schema.String, error: Schema.String, retry: { maxAttempts: 2, intervalSeconds: 0, backoffRate: 2 } })
    yield* Durable.step('receipt', Effect.gen(function* () {
      receipts.push((yield* Durable.StepContext).idempotencyKey)
    }), { success: Schema.Void })
    return { id, time, token, charge }
  }),
})

const entered = Deferred.makeUnsafe<void>()
const cancelled = Deferred.makeUnsafe<void>()
const timedOut = Deferred.makeUnsafe<void>()
const stalled = Durable.workflow('core-stalled', {
  input: Schema.String, success: Schema.Void,
  execute: mode => Durable.step('block', Effect.gen(function* () {
    if (mode === 'cancel') yield* Deferred.succeed(entered, undefined)
    yield* Effect.never.pipe(Effect.onInterrupt(() =>
      Effect.asVoid(Deferred.succeed(mode === 'cancel' ? cancelled : timedOut, undefined))))
  }), { success: Schema.Void, timeout: mode === 'step-timeout' ? '50 millis' : undefined }),
})
const empty = Durable.workflow('core-void', {
  input: Schema.Void, success: Schema.Void, execute: () => Effect.void,
})

export const coreWorkflows = [lookup, replacement, parent, migrated, stalled, empty] as const

export function core() {
  return Effect.gen(function* () {
    const composition = yield* parent.start(undefined, { id: 'core-parent-id' })
    assert.equal(yield* composition.result, 'ledger/ledger/ledger')
    const found = yield* lookup.get('core-found')
    const status = yield* found.status
    assert.equal(status.workflowName, 'core-lookup@v1')
    assert.equal(status.parentWorkflowID, composition.id)
    const wrong = yield* Effect.result(replacement.get(found.id))
    assert(Result.isFailure(wrong) && wrong.failure instanceof Durable.WorkflowConflict)
    assert.equal(yield* (yield* replacement.get('core-null')).wait('2 seconds'), null)
    assert.equal(yield* (yield* empty.start(undefined, { id: 'core-void-id' })).result, undefined)

    for (const [before, after, charge] of [
      ['legacy', 'patch', 'original'], ['patch', 'deprecate', 'with-fee'], ['deprecate', 'retired', 'with-fee'],
    ] as const) {
      revision = before
      const job = yield* migrated.start(undefined, { id: `core-history-${before}` })
      const original = yield* job.result
      assert.equal(original.id, job.id)
      assert.equal(original.charge, charge)
      assert.match(original.token, /^[0-9a-f-]{36}$/)
      assert(original.time > 0)
      const history = yield* Effect.promise(() => DBOS.listWorkflowSteps(job.id))
      const cut = history?.find(item => item.name === 'receipt')
      assert(cut)
      revision = after
      yield* Effect.promise(() => DBOS.rewindWorkflow(job.id, { startStep: cut.functionID }))
      assert.deepEqual(yield* job.result, original)
      const recorded = attempts.filter(item => item.id === job.id)
      assert.deepEqual(recorded.map(item => item.attempt), [1, 2])
      assert.equal(recorded[0].key, recorded[1].key)
      assert.equal(receipts.at(-1), receipts.at(-2))
      assert.notEqual(receipts.at(-1), recorded[0].key)
    }
    assert.equal(new Set(attempts.map(item => item.key)).size, 3)

    const held = yield* stalled.start('cancel', { id: 'core-cancel' })
    yield* Deferred.await(entered).pipe(Effect.timeout('5 seconds'))
    const waiting = yield* Effect.forkChild(held.result, { startImmediately: true })
    yield* Fiber.interrupt(waiting)
    assert(Exit.hasInterrupts(yield* Fiber.await(waiting)))
    const expired = yield* Effect.result(held.wait('20 millis'))
    assert(Result.isFailure(expired) && expired.failure instanceof Durable.WorkflowTimeout)
    assert.equal((yield* held.status).status, 'PENDING')
    assert.equal(yield* Deferred.isDone(cancelled), false)
    yield* held.cancel
    yield* Deferred.await(cancelled).pipe(Effect.timeout('5 seconds'))
    const stopped = yield* Effect.result(held.result)
    assert(Result.isFailure(stopped) && stopped.failure instanceof Durable.WorkflowCancelled)

    const attempt = yield* stalled.start('step-timeout', { id: 'core-step-timeout' })
    const failed = yield* Effect.result(attempt.result)
    assert(Result.isFailure(failed) && failed.failure instanceof Durable.WorkflowTimeout)
    yield* Deferred.await(timedOut).pipe(Effect.timeout('5 seconds'))
    assert.equal((yield* attempt.status).status, 'ERROR')
    const deadline = yield* stalled.start('deadline', { id: 'core-deadline', timeout: '50 millis' })
    const outcome = yield* Effect.result(deadline.result)
    assert(Result.isFailure(outcome) && outcome.failure instanceof Durable.WorkflowTimeout)
    assert.equal((yield* deadline.status).status, 'CANCELLED')
  })
}
