import { Effect, Schema } from 'effect'
import * as Durable from 'effect-dbos'
import { pglite } from 'effect-dbos/pglite'

const double = Durable.workflow('double', {
  input: Schema.Number,
  success: Schema.Number,
  execute: n => Effect.gen(function* () {
    const value = yield* Durable.step('compute', Effect.sync(() => {
      console.log('Computing the answer')
      return n * 2
    }), { success: Schema.Number })
    yield* Durable.sleep('100 millis')
    return value
  }),
})

const live = pglite({ dataDir: './.data', name: 'demo', applicationVersion: '1' }, [double])
const main = Effect.gen(function* () {
  const job = yield* double.start(21, { id: 'double-21' })
  console.log('Answer', yield* job.result)
})
await Effect.runPromise(Effect.provide(main, live))
