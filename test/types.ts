import { Context, Effect, Layer, Schema } from 'effect'
import * as Durable from 'effect-dbos'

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
