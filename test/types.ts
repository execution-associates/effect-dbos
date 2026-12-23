import { Context, Effect, Layer, Schema } from 'effect'
import * as Durable from 'effect-dbos'
import { pglite } from 'effect-dbos/pglite'

class Store extends Context.Service<Store, { read: (key: string) => number }>()('Store') {}
class Missing extends Schema.TaggedError<Missing>()('Missing', { key: Schema.String }) {}

const lookup = Durable.workflow('lookup', {
  input: Schema.String, success: Schema.Number, error: Missing,
  execute: key => Durable.step('read', Effect.gen(function* () {
    const store = yield* Store
    if (!key) return yield* Effect.fail(new Missing({ key }))
    return store.read(key)
  }), { success: Schema.Number, error: Missing }),
})
const live = Durable.layer({ name: 'type-check' }, [lookup])
const typed: Layer.Layer<Durable.Client, Durable.DurableError, Store> = live
const program = Effect.flatMap(lookup.start('key'), h => h.result)
const checked: Effect.Effect<number, Missing | Durable.DurableError, Durable.Client> = program

// Branches keep their own results, and their errors and services add up.
const branches: Effect.Effect<[number, string], Missing | Durable.DurableError, Store> = Durable.all([
  Durable.step('read', Effect.gen(function* () {
    const store = yield* Store
    if (!store) return yield* Effect.fail(new Missing({ key: '' }))
    return store.read('key')
  }), { success: Schema.Number, error: Missing }),
  Durable.uuid,
], { concurrency: 2 })
const each: Effect.Effect<number[], Durable.DurableError> = Durable.forEach(new Set([1, 2]), n => Effect.succeed(n))
// @ts-expect-error a branch's domain error stays in the type
const lost: Effect.Effect<[number], Durable.DurableError> = Durable.all([Effect.fail('domain')])

// StepContext is supplied by the adapter, not by the caller of the step.
const key: Effect.Effect<string, Durable.DurableError> = Durable.step('key',
  Effect.map(Durable.StepContext, context => context.idempotencyKey),
  { success: Schema.String, retry: { maxAttempts: 2 } })
const queued: Effect.Effect<Durable.Handle<number, Missing>, Durable.DurableError, Durable.Client> =
  lookup.start('key', { queue: 'jobs' })

// @ts-expect-error a queue name, not a queue declaration, identifies the destination
lookup.start('key', { queue: Durable.queue('jobs') })

// @ts-expect-error the workflow layer needs Store
const noServices: Layer.Layer<Durable.Client, Durable.DurableError> = live
// @ts-expect-error the result retains the declared domain error
const noDomainError: Effect.Effect<number, Durable.DurableError, Durable.Client> = program
// @ts-expect-error workflow input is a string
lookup.start(5)
// @ts-expect-error the error schema is required for fallible steps
Durable.step('unchecked', Effect.fail('error'), { success: Schema.Number })
// @ts-expect-error the step result has to match its schema
Durable.step('wrong', Effect.succeed(true), { success: Schema.Number })

// PGlite's own options pass through, as a compiled binary needs for its embedded files.
declare const wasm: WebAssembly.Module
pglite({ dataDir: '.data', name: 'embedded', applicationVersion: '1', pglite: { pgliteWasmModule: wasm } }, [])
// @ts-expect-error the data directory is the adapter's own option
pglite({ dataDir: '.data', name: 'embedded', applicationVersion: '1', pglite: { dataDir: 'other' } }, [])
