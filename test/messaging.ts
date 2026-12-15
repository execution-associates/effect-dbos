import assert from 'node:assert/strict'
import { Deferred, Effect, Fiber, Option, Result, Schema, Stream } from 'effect'
import * as Durable from 'effect-dbos'

const date = Schema.NullOr(Schema.DateFromString)
const receiver = Durable.workflow('messaging-receiver', {
  input: Schema.Void,
  success: Schema.DateFromString,
  execute: () => Effect.gen(function* () {
    const absent = yield* Durable.receive(date, { topic: 'missing', timeout: '10 millis' })
    assert(Option.isNone(absent))
    yield* Durable.writeStream('dates', date, null)
    yield* Durable.setEvent('ready', date, null)

    const first = yield* Durable.receive(date, { topic: 'dates', timeout: '10 seconds' })
    assert(Option.isSome(first) && first.value === null)
    const second = yield* Durable.receive(date, { topic: 'dates', timeout: '10 seconds' })
    assert(Option.isSome(second) && second.value instanceof Date)
    yield* Durable.setEvent('ready', date, second.value)
    yield* Durable.writeStream('dates', date, second.value)
    yield* Durable.writeStream('dates', date, new Date(second.value.getTime() + 1))
    yield* Durable.closeStream('dates')
    return second.value
  }),
})

const sender = Durable.workflow('messaging-sender', {
  input: Schema.String,
  success: Schema.Void,
  execute: id => Effect.gen(function* () {
    const nested = yield* Effect.result(Stream.runCollect(Durable.readStream(id, 'dates', date)))
    assert(Result.isFailure(nested) && nested.failure instanceof Durable.RuntimeError)
    yield* Durable.step('messaging-guard', Effect.gen(function* () {
      const result = yield* Effect.result(Durable.writeStream('dates', date, null))
      assert(Result.isFailure(result) && result.failure instanceof Durable.RuntimeError)
    }), { success: Schema.Void })
    const ready = yield* Durable.getEvent(id, 'ready', date, { timeout: '1 second' })
    assert(Option.isSome(ready) && ready.value === null)
    yield* Durable.send(id, date, new Date(123), { topic: 'dates' })
  }),
})

export const messagingWorkflows = [receiver, sender] as const

export function messaging() {
  return Effect.gen(function* () {
    const outside = yield* Effect.result(Durable.receive(date, { timeout: 0 }))
    assert(Result.isFailure(outside) && outside.failure instanceof Durable.RuntimeError)
    const handle = yield* receiver.start(undefined, { id: 'messaging-receiver-1' })
    const id = handle.id
    const ready = yield* Durable.getEvent(id, 'ready', date, { timeout: '5 seconds' })
    assert(Option.isSome(ready) && ready.value === null)
    assert(Option.isNone(yield* Durable.getEvent(id, 'missing', date, { timeout: '10 millis' })))
    const invalid = yield* Effect.result(Durable.getEvent(id, 'ready', Schema.Number))
    assert(Result.isFailure(invalid) && invalid.failure instanceof Durable.SerializationError)

    const first = yield* Deferred.make<void>()
    const live = Durable.readStream(id, 'dates', date)
    const reader = yield* live.pipe(
      Stream.runForEach(value => {
        assert.equal(value, null)
        return Deferred.succeed(first, undefined)
      }),
      Effect.forkChild,
    )
    yield* Deferred.await(first).pipe(Effect.timeout('2 seconds'))
    yield* Fiber.interrupt(reader).pipe(Effect.timeout('2 seconds'))
    const timedOut = yield* Effect.result(Stream.runCollect(
      Durable.readStream(id, 'dates', date, { offset: 1, timeout: '10 millis' }),
    ))
    assert(Result.isFailure(timedOut) && timedOut.failure instanceof Durable.WorkflowTimeout)

    const badMessage = yield* Effect.result(Durable.send(id, Schema.String, 42 as unknown as string, { topic: 'dates' }))
    assert(Result.isFailure(badMessage) && badMessage.failure instanceof Durable.SerializationError)
    const options = { topic: 'dates', idempotencyKey: 'messaging-null' }
    yield* Durable.send(id, date, null, options)
    yield* Durable.send(id, date, null, options)
    const sent = yield* sender.start(id, { id: 'messaging-sender-1' })
    yield* sent.result
    assert.deepEqual(yield* handle.result, new Date(123))
    assert.deepEqual(yield* Durable.getEvent(id, 'ready', date), Option.some(new Date(123)))
    const resumed = Durable.readStream(id, 'dates', date, { offset: 1 })
    assert.deepEqual(yield* Stream.runCollect(resumed), [new Date(123), new Date(124)])
    assert.deepEqual(yield* Stream.runCollect(live), [null, new Date(123), new Date(124)])
    const mismatch = yield* Effect.result(Stream.runCollect(Durable.readStream(id, 'dates', Schema.Number)))
    assert(Result.isFailure(mismatch) && mismatch.failure instanceof Durable.SerializationError)
    const badOffset = yield* Effect.result(Stream.runCollect(Durable.readStream(id, 'dates', date, { offset: -1 })))
    assert(Result.isFailure(badOffset) && badOffset.failure instanceof Durable.RuntimeError)
  })
}
