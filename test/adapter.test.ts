import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Effect, Result, Schema } from 'effect'
import * as Durable from 'effect-dbos'

const item = Durable.workflow('item', {
  input: Schema.String, success: Schema.String, execute: value => Effect.succeed(value),
})

test('durable operations outside a workflow fail without executing the body', async () => {
  let calls = 0
  const work = Durable.step('count', Effect.sync(() => ++calls), { success: Schema.Number })
  for (const program of [Effect.asVoid(work), Durable.sleep('1 hour')]) {
    const outcome = await Effect.runPromise(Effect.result(program))
    assert(Result.isFailure(outcome) && outcome.failure instanceof Durable.DurableError)
    assert(outcome.failure instanceof Durable.RuntimeError)
  }
  assert.equal(calls, 0)
})

test('the generic layer rejects duplicate registrations before opening a connection', async () => {
  const live = Durable.layer({ name: 'duplicate' }, [item, item])
  const result = await Effect.runPromise(Effect.result(Effect.provide(Durable.Client, live)))
  assert(Result.isFailure(result) && result.failure instanceof Durable.RuntimeError)
  assert.equal(result.failure.operation, 'configure')
})
