# effect-dbos

Run Effect 4 programs as DBOS workflows. DBOS stores checkpoints, timers and workflow status. Effect supplies services, typed failures and resource cleanup. The prototype runs on Bun 1.4.5 with Effect 4.2.1 and DBOS SDK 5.3.0. The included demo uses embedded PGlite, so you can try it without a PostgreSQL server.

## Run it

Use a Linux environment with Bun installed. Clone the source to build and run the example.

```sh
git clone https://github.com/execution-associates/effect-dbos.git
cd effect-dbos
bun install --frozen-lockfile --ignore-scripts
bun run verify
bun examples/demo.ts
bun examples/demo.ts
```

Both runs print `Answer 42`. Only the first prints `Computing the answer`. The example reuses workflow ID `double-21` and stores its database in `.data/`. Use a new ID for new work. The test suite uses temporary databases and sends SIGKILL only to its own worker process.

`bun run verify` builds the ESM package and declarations, checks the examples and type tests, and runs the tests against the built exports. Run `bun run build` before using `bun test` directly after a source change.

## Define and run a workflow

```ts
import { Effect, Schema } from 'effect'
import * as Durable from 'effect-dbos'
import { pglite } from 'effect-dbos/pglite'

class Missing extends Schema.TaggedError<Missing>()('Missing', { id: Schema.String }) {}

const find = Durable.workflow('find', {
  input: Schema.String,
  success: Schema.Number,
  error: Missing,
  execute: id => Durable.step('lookup',
    id === 'answer' ? Effect.succeed(42) : Effect.fail(new Missing({ id })),
    { success: Schema.Number, error: Missing }),
})

const live = pglite({ dataDir: './.data', name: 'lookup', applicationVersion: '1' }, [find])
const program = Effect.gen(function* () {
  const handle = yield* find.start('answer', { id: 'lookup-1' })
  const result = yield* handle.result
  yield* Effect.log(result)
})
await Effect.runPromise(Effect.provide(program, live))
```

Declare all workflows up front so DBOS can recover them during launch. Supply workflow services to the worker layer with `live.pipe(Layer.provide(services))`. Recovery runs with those services, independently of the caller that submitted the work. See `test/worker.ts` for an injected service, typed failures and cancellation.

- `workflow.start(input, { id })` submits work. Omit the options for a generated ID. `workflow.get(id)` checks the stored workflow name before returning a typed handle.
- `yield* handle.result` returns the decoded value or fails with the declared error or `DurableError`. Use `Effect.catchTag` to handle a particular error. `handle.status`, `handle.cancel` and `handle.resume` are effects. `yield* Durable.Client` provides `client.get(id)` for control by ID without a result schema.
- `Durable.step(name, effect, { success, error })` checkpoints a named operation. Use a lazy effect for external work. Declare an error schema for fallible steps and for any domain error that can escape the workflow. Use synchronous JSON-compatible Effect codecs. The adapter stores domain failures on a DBOS error, so unhandled failures retain DBOS status `ERROR`. Defects, SDK errors and schema failures surface as `DurableError` at the boundary.
- `Durable.sleep('2 seconds')` uses the DBOS timer. Both sleep and step reject calls outside a workflow body or inside a step.
- `Durable.layer(dbosConfig, [find])` accepts a native DBOS config, including `systemDatabaseUrl` or a caller-owned `systemDatabasePool`. Standalone PostgreSQL has not been verified here. The optional PGlite entry point owns a private Unix socket and a single-connection pool with LISTEN/NOTIFY disabled. Pin DBOS 5.3.0 for this setup. DBOS 5.7.0 stalled on a background lock in the underlying integration test.

## Operational limits

Keep one worker layer alive per process and one process per PGlite directory. The layer owns DBOS registration and shutdown, waits up to five seconds for workflows at shutdown, and clears the global registry. Keep handles inside that lifetime. Interrupting the waiting Effect does not cancel persisted work. Use `handle.cancel` explicitly. A hard kill can leave a temporary socket directory behind. Each launch uses a fresh one.

Keep checkpoint order deterministic and sequential within a workflow. Put I/O, time and randomness inside steps. Separate workflows can run concurrently. Use stable application versions for recovery and plan migrations when changing checkpoint order or codecs. DBOS can warn about `_dbos_internal_queue` when resubmitting an ID after recovery.

A crash between an external side effect and its checkpoint can repeat the side effect. Use idempotency keys. The recovery test covers a kill after checkpointing and checks an independent side-effect log. It does not cover a mid-write crash, multi-worker coordination or power loss.
