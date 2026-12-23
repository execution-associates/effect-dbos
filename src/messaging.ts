import { DBOS, Error as DBOSError } from '@dbos-inc/dbos-sdk'
import { Cause, Duration, Effect, Option, Stream } from 'effect'
import {
  attempt, classify, type Codec, type DurableError, RuntimeError, SerializationError, wire, WorkflowTimeout,
} from './boundary.js'
import { Client, inWorkflow } from './durable.js'
import { enter, inScope, scope } from './scope.js'

// DBOS reserves null for a timed-out wait and a sentinel for end of stream.
// Never pass a user payload directly, even when its codec is non-nullable.
function payload<A>(codec: Codec<A>) {
  const value = wire(codec)
  return {
    encode: (a: A) => ({ value: value.encode(a) }),
    decode(raw: unknown) {
      if (typeof raw !== 'object' || raw === null || !('value' in raw) || !Object.hasOwn(raw, 'value')) {
        throw new SerializationError({ operation: 'decode', cause: 'Expected a message envelope' })
      }
      return value.decode(raw.value)
    },
  }
}

function timeoutMillis(timeout: Duration.Input | undefined) {
  if (timeout === undefined) return undefined
  const ms = Duration.toMillis(timeout)
  if (!Number.isFinite(ms) || ms < 0) throw new RangeError('Expected a finite non-negative timeout')
  return Math.ceil(ms)
}

function timeoutSeconds(timeout: Duration.Input | undefined) {
  const ms = timeoutMillis(timeout)
  return ms === undefined ? undefined : ms / 1000
}

const waitSliceMs = 250

function clientOperation<A>(operation: string, run: (signal: AbortSignal, shutdown: AbortSignal) => Promise<A>) {
  return Effect.gen(function* () {
    const client = yield* Client
    yield* client.ensureOpen
    if (yield* inScope(() => DBOS.isWithinWorkflow() && !DBOS.isInWorkflow())) {
      return yield* Effect.fail(new RuntimeError({ operation, cause: 'Not allowed inside a step or transaction' }))
    }
    const store = yield* scope
    return yield* Effect.tryPromise({
      try: signal => enter(() => run(signal, client.signal), store),
      catch: cause => classify(operation, cause),
    })
  })
}

/** Send to a workflow, optionally deduplicating repeated submissions with the same key. */
export function send<A>(id: string, codec: Codec<A>, value: NoInfer<A>, options?: {
  readonly topic?: string
  readonly idempotencyKey?: string
}) {
  const message = payload(codec)
  return clientOperation('send', async () => {
    if (options?.idempotencyKey !== undefined && !options.idempotencyKey.trim()) {
      throw new RangeError('Expected a nonempty idempotency key')
    }
    return DBOS.send(id, message.encode(value), options?.topic, options?.idempotencyKey)
  })
}

/** Workflow only. None means timeout (DBOS default: 60 seconds); Some(null) is a delivered value. */
export function receive<A>(codec: Codec<A>, options?: { readonly topic?: string; readonly timeout?: Duration.Input }) {
  const message = payload(codec)
  return inWorkflow('receive', () => attempt('receive', async () => {
    const raw = await DBOS.recv(options?.topic, timeoutSeconds(options?.timeout))
    return raw === null ? Option.none<A>() : Option.some(message.decode(raw))
  }))
}

/** Replace the current workflow's event at key. */
export function setEvent<A>(key: string, codec: Codec<A>, value: NoInfer<A>) {
  const event = payload(codec)
  return inWorkflow('setEvent', () => attempt('setEvent', async () => DBOS.setEvent(key, event.encode(value))))
}

/** Wait for a workflow event. None means timeout (DBOS default: 60 seconds). */
export function getEvent<A>(id: string, key: string, codec: Codec<A>, options?: { readonly timeout?: Duration.Input }) {
  const event = payload(codec)
  return clientOperation('getEvent', async (signal, shutdown) => {
    // A durable wait must occupy exactly one DBOS operation. Only external
    // readers can safely split their wait to release listeners on interruption.
    if (DBOS.isInWorkflow()) {
      const raw = await DBOS.getEvent(id, key, timeoutSeconds(options?.timeout))
      return raw === null ? Option.none<A>() : Option.some(event.decode(raw))
    }
    let remaining = timeoutMillis(options?.timeout) ?? 60_000
    const deadline = performance.now() + remaining
    do {
      const raw = await DBOS.getEvent(id, key, Math.min(remaining, waitSliceMs) / 1000)
      shutdown.throwIfAborted()
      if (raw !== null) return Option.some(event.decode(raw))
      remaining = deadline - performance.now()
    } while (remaining > 0 && !signal.aborted)
    return Option.none<A>()
  })
}

/** Append a checkpointed value from the workflow body, not from a retryable step. */
export function writeStream<A>(key: string, codec: Codec<A>, value: NoInfer<A>) {
  const item = payload(codec)
  return inWorkflow('writeStream', () => attempt('writeStream', async () => DBOS.writeStream(key, item.encode(value))))
}

export function closeStream(key: string) {
  return inWorkflow('closeStream', () => attempt('closeStream', () => DBOS.closeStream(key)))
}

/**
 * External consumer only. Resume at an inclusive, zero-based offset. The optional
 * timeout applies per item (WorkflowTimeout); close or writer completion ends the stream.
 */
export function readStream<A>(id: string, key: string, codec: Codec<A>, options?: {
  readonly offset?: number
  readonly timeout?: Duration.Input
}): Stream.Stream<A, DurableError, Client> {
  const item = payload(codec)
  return Stream.unwrap(Effect.gen(function* () {
    const client = yield* Client
    yield* client.ensureOpen
    if (yield* inScope(() => DBOS.isWithinWorkflow())) {
      return yield* Effect.fail(new RuntimeError({ operation: 'readStream', cause: 'Requires an external consumer' }))
    }
    let offset = options?.offset ?? 0
    const timeout = yield* Effect.try({
      try: () => {
        if (!Number.isSafeInteger(offset) || offset < 0) throw new RangeError('Expected a non-negative integer offset')
        return timeoutMillis(options?.timeout)
      },
      catch: cause => classify('readStream', cause),
    })
    // The SDK has no AbortSignal. Bound each pending next() so return() can
    // release its listener even if the writer never sends or closes the stream.
    const open = (remaining: number) => DBOS.readStream(id, key, {
      offset, timeoutSeconds: Math.min(remaining, waitSliceMs) / 1000,
    })
    let reader = open(timeout ?? Infinity)
    yield* Effect.addFinalizer(() => Effect.promise(async () => { await reader.return() }))
    const next = Effect.tryPromise({
      try: async signal => {
        const deadline = timeout === undefined ? Infinity : performance.now() + timeout
        while (true) {
          try {
            const result = await reader.next()
            client.signal.throwIfAborted()
            if (result.done) return Option.none<A>()
            offset++
            return Option.some(item.decode(result.value))
          } catch (cause) {
            if (!DBOSError.isStreamTimeoutError(cause) || signal.aborted) throw cause
            client.signal.throwIfAborted()
            const remaining = deadline - performance.now()
            if (remaining <= 0) throw new WorkflowTimeout({ operation: 'readStream', cause })
            reader = open(remaining)
          }
        }
      },
      catch: cause => classify('readStream', cause),
    })
    return Stream.fromEffectRepeat(Effect.gen(function* () {
      yield* client.ensureOpen
      const value = yield* next
      return Option.isSome(value) ? value.value : yield* Cause.done()
    }))
  }))
}
