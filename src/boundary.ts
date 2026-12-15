import { type Context, Data, Effect, Result, Schema } from 'effect'

export class DurableError extends Data.TaggedError('DurableError')<{
  operation: string
  cause: unknown
}> {
  override get message() { return `${this.operation}: ${String(this.cause)}` }
}

export const attempt = <A>(operation: string, run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: cause => new DurableError({ operation, cause }) })

export type Codec<A> = Schema.Codec<A, unknown>
export interface Output<A, E> {
  readonly success: Codec<A>
  readonly error?: Codec<E>
}

export function wire<A>(schema: Codec<A>) {
  const json = Schema.toCodecJson(schema)
  return { encode: Schema.encodeSync(json), decode: Schema.decodeUnknownSync(json) }
}

// DBOS persists Error's enumerable fields, but does not retain its prototype.
// Keep domain failures as native DBOS failures, including on replay.
export function boundary<A, E>({ success, error }: Output<A, E>) {
  const value = wire(success)
  const failure = wire<E>(error ?? Schema.Never)
  return {
    async run<R>(program: Effect.Effect<A, E | DurableError, R>, context: Context.Context<R>) {
      const result = await Effect.runPromiseWith(context)(Effect.result(program))
      if (Result.isSuccess(result)) return value.encode(result.success)
      if (result.failure instanceof DurableError) throw result.failure
      throw Object.assign(new Error('Effect domain failure'), {
        effectDbosFailureV1: failure.encode(result.failure),
      })
    },
    read(operation: string, run: () => Promise<unknown>): Effect.Effect<A, E | DurableError> {
      return Effect.tryPromise({
        try: async () => value.decode(await run()),
        catch: cause => {
          if (cause instanceof Error && Object.hasOwn(cause, 'effectDbosFailureV1')) {
            try { return failure.decode(Reflect.get(cause, 'effectDbosFailureV1')) }
            catch (invalid) { return new DurableError({ operation, cause: invalid }) }
          }
          return new DurableError({ operation, cause })
        },
      })
    },
  }
}
