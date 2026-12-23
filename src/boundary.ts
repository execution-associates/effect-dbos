import { Error as SDK } from '@dbos-inc/dbos-sdk'
import { Cause, type Context, Data, Effect, Exit, Predicate, Result, Schema } from 'effect'
import { enter, scope } from './scope.js'

type Details = { readonly operation: string; readonly cause: unknown }

abstract class DurableFailure extends Data.Error<Details> {
  abstract readonly _tag: string
  override get name() { return this._tag }
  override get message() { return `${this.operation}: ${String(this.cause)}` }

  // The SDK honors toJSON, but reconstructs an ordinary Error, not this class.
  override toJSON(): unknown {
    return {
      ...this, effectDbosErrorV1: true, cause: this.cause,
      name: this.name, message: this.message, stack: this.stack,
    }
  }
}

export class WorkflowNotFound extends DurableFailure { readonly _tag = 'WorkflowNotFound' }
export class WorkflowCancelled extends DurableFailure { readonly _tag = 'WorkflowCancelled' }
export class WorkflowTimeout extends DurableFailure { readonly _tag = 'WorkflowTimeout' }
export class WorkflowConflict extends DurableFailure { readonly _tag = 'WorkflowConflict' }
export class SerializationError extends DurableFailure { readonly _tag = 'SerializationError' }
export class DatabaseError extends DurableFailure { readonly _tag = 'DatabaseError' }
export class ReplayError extends DurableFailure { readonly _tag = 'ReplayError' }
export class RuntimeError extends DurableFailure {
  readonly _tag = 'RuntimeError'
  readonly kind: 'runtime' | 'defect' | 'interruption'
  constructor(details: Details & { readonly kind?: RuntimeError['kind'] }) {
    super(details)
    this.kind = details.kind ?? 'runtime'
  }
}

const classes = {
  WorkflowNotFound, WorkflowCancelled, WorkflowTimeout, WorkflowConflict,
  SerializationError, DatabaseError, ReplayError, RuntimeError,
}
export type DurableError = InstanceType<(typeof classes)[keyof typeof classes]>
/** Runtime base for `instanceof`; construct one of the tagged subclasses. */
export const DurableError = DurableFailure as abstract new (details: Details) => DurableError

export function isDurableError(value: unknown): value is DurableError {
  return value instanceof DurableError
}

function restore(error: Record<string, unknown>): DurableError | undefined {
  const { _tag, operation, cause, kind } = error
  if (typeof operation !== 'string') return
  // The original adapter persisted its one unclassified infrastructure error this way.
  if (_tag === 'DurableError') return new RuntimeError({ operation, cause })
  if (error.effectDbosErrorV1 !== true || typeof _tag !== 'string' || !Object.hasOwn(classes, _tag)) return
  if (_tag === 'RuntimeError' && (kind === 'interruption' || kind === 'defect')) {
    return new RuntimeError({ operation, cause, kind })
  }
  const Failure = classes[_tag as keyof typeof classes]
  return new Failure({ operation, cause })
}

// Native DBOS errors keep dbosErrorCode across serialization, even when their
// name is just "Error". Not all codes have public constants in the SDK.
function nativeFailure(error: Record<string, unknown>) {
  switch (error.dbosErrorCode) {
    case 3: return DatabaseError // system database initialization
    case 16: return WorkflowNotFound
    case 24: // current workflow
    case 27: return WorkflowCancelled // awaited workflow
    case 5: // ownership lost
    case 22: // conflicting invocation
    case 25: // conflicting registration
    case SDK.QueueDedupIDDuplicated:
    case SDK.WorkflowIDInUse: return WorkflowConflict
    case 18: // recovery exhausted
    case 30: // awaited workflow recovery exhausted
    case SDK.UnexpectedStep:
    case SDK.StepNondeterminism:
    case SDK.StreamNondeterminism: return ReplayError
    case 31: // step timeout
    case SDK.StreamTimeout:
    case SDK.QueryTimeout: return WorkflowTimeout
    case 32: return SerializationError // invalid workflow arguments
  }
  // Portable DBOS errors can retain only the original type name.
  switch (error.name) {
    case 'DBOSStreamTimeoutError':
    case 'DBOSQueryTimeoutError': return WorkflowTimeout
    case 'DBOSWorkflowIDInUseError':
    case 'DBOSQueueDuplicatedError': return WorkflowConflict
    case 'DBOSStepNondeterminismError':
    case 'DBOSStreamNondeterminismError': return ReplayError
  }
}

// pg may come from the caller's pool, a different copy of pg, or PGlite.
const databaseCode = /^(?:(?:[0-9][0-9A-Z]|F0|HV|P0|XX)[0-9A-Z]{3}|ECONNRESET|ECONNREFUSED|ECONNABORTED|EHOSTUNREACH|ENETUNREACH|ETIMEDOUT|EAI_AGAIN|ENOTFOUND|EPIPE)$/
const connectionFailure = /connection terminated|server closed the connection|client has encountered a connection error|timeout exceeded when trying to connect|cannot use a pool after calling end/i

function isDatabaseError(error: unknown, seen?: Set<object>): boolean {
  if (!Predicate.isObject(error)) return false
  if (typeof error.code === 'string' && databaseCode.test(error.code)) return true
  if (typeof error.message === 'string' && connectionFailure.test(error.message)) return true
  if (!error.cause && !Array.isArray(error.errors)) return false
  if (seen?.has(error)) return false
  seen ??= new Set()
  seen.add(error)
  return isDatabaseError(error.cause, seen) ||
    (Array.isArray(error.errors) && error.errors.some(item => isDatabaseError(item, seen)))
}

function finalAttempt(cause: unknown): unknown {
  // DBOSMaxStepRetriesError.errors contains plain records on replay. Only the
  // final attempt determines the outcome; unrelated AggregateErrors stay intact.
  return Predicate.isObject(cause) && cause.dbosErrorCode === 23 && Array.isArray(cause.errors) && cause.errors.length
    ? cause.errors.at(-1) : cause
}

export function classify(operation: string, cause: unknown): DurableError {
  const error = finalAttempt(cause)
  if (error instanceof DurableError) return error
  if (Predicate.isObject(error)) {
    const restored = restore(error)
    if (restored) return restored
    const Failure = nativeFailure(error)
    if (Failure) return new Failure({ operation, cause })
    if (Schema.isSchemaError(error)) return new SerializationError({ operation, cause })
    if (isDatabaseError(error)) return new DatabaseError({ operation, cause })
  }
  return new RuntimeError({ operation, cause })
}

type Run<A> = (signal: AbortSignal) => Promise<A>
export const attempt = <A>(operation: string, run: Run<A>) =>
  Effect.flatMap(scope, store => Effect.tryPromise({
    try: signal => enter(() => run(signal), store), catch: cause => classify(operation, cause),
  }))

export type Codec<A> = Schema.Codec<A, unknown>
export interface Output<A, E> {
  readonly success: Codec<A>
  readonly error?: Codec<E>
}

function checked<I, A>(action: string, transform: (input: I) => A) {
  return (input: I, operation = action): A => {
    try { return transform(input) }
    catch (cause) { throw new SerializationError({ operation, cause }) }
  }
}

export function wire<A>(schema: Codec<A>) {
  const json = Schema.toCodecJson(schema)
  return {
    encode: checked('encode', Schema.encodeSync(json)),
    decode: checked('decode', Schema.decodeUnknownSync(json)),
  }
}

// DBOS parks executions on these native exceptions. Wrapping them before
// returning to the executor would record a terminal failure instead.
export function parked(error: DurableError): Error | undefined {
  const { cause } = error
  if (cause instanceof SDK.DBOSError && (
    (error instanceof WorkflowCancelled && cause.dbosErrorCode === 24) ||
    (error instanceof WorkflowConflict && cause.dbosErrorCode === 5) ||
    (error instanceof RuntimeError && error.kind === 'runtime' && cause.dbosErrorCode === 38) // SDK 5.7 suspension
  )) return cause
}

const toSDK = (error: DurableError): Error => parked(error) ?? error

function interrupted(operation: string, signal?: AbortSignal): Error {
  const reason: unknown = signal?.reason
  if (reason instanceof SDK.DBOSError) return reason
  if (reason instanceof DurableError) return toSDK(reason)
  return new RuntimeError({ operation, kind: 'interruption', cause: reason ?? 'Effect interrupted' })
}

export function boundary<A, E>({ success, error }: Output<A, E>) {
  const value = wire(success)
  const failure = wire<E>(error ?? Schema.Never)
  return {
    async run<R>(program: Effect.Effect<A, E | DurableError, R>, context: Context.Context<R>,
      signal?: AbortSignal, operation = 'execute') {
      // Effect starts synchronous work before installing its abort listener.
      if (signal?.aborted) throw interrupted(operation, signal)
      const exit = await Effect.runPromiseExitWith(context)(program, signal ? { signal } : undefined)
      if (Exit.isSuccess(exit)) return value.encode(exit.value, operation)
      const defect = Cause.findDefect(exit.cause)
      if (Result.isSuccess(defect)) throw new RuntimeError({ operation, kind: 'defect', cause: defect.success })
      const result = Cause.findError(exit.cause)
      if (Result.isFailure(result)) throw interrupted(operation, signal)
      if (isDurableError(result.success)) throw toSDK(result.success)
      // Keep the v1 envelope so existing checkpoints still decode and domain
      // failures remain native DBOS failures (ERROR rather than SUCCESS).
      throw Object.assign(new Error('Effect domain failure'), {
        effectDbosFailureV1: failure.encode(result.success, operation),
      })
    },
    read(operation: string, run: Run<unknown>): Effect.Effect<A, E | DurableError> {
      return Effect.flatMap(scope, store => Effect.tryPromise({
        try: async signal => value.decode(await enter(() => run(signal), store), operation),
        catch: cause => {
          const last = finalAttempt(cause)
          if (Predicate.isObject(last) && Object.hasOwn(last, 'effectDbosFailureV1')) {
            try { return failure.decode(last.effectDbosFailureV1, operation) }
            catch (invalid) { return classify(operation, invalid) }
          }
          return classify(operation, cause)
        },
      }))
    },
  }
}
