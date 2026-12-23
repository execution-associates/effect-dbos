# effect-dbos

Run [Effect 4](https://effect.website/) programs as [DBOS](https://docs.dbos.dev/) workflows. DBOS stores checkpoints, workflow outcomes, messages and timers in PostgreSQL. Effect provides services, typed failures and scoped cleanup. The optional PGlite adapter runs the database in the worker process.

**Use PostgreSQL for multiple workers.** Use PGlite for a single local worker with an exclusive data directory. Neither backend can make a call to an unrelated external system exactly once.

## Quick start

From a clean checkout on Linux:

```sh
git clone https://github.com/execution-associates/effect-dbos.git
cd effect-dbos
bun install --frozen-lockfile --ignore-scripts
bun run verify
bun examples/demo.ts
bun examples/demo.ts
```

Both runs print `Answer 42`. Only the first prints `Computing the answer`. The example reuses workflow ID `double-21` and the `.data/` database. Use a new ID for new work, even if the workflow input changes.

To consume the build before it is published, run `npm pack` in the checkout, then install the resulting `effect-dbos-1.2.0.tgz` alongside `effect@4.2.1` and `@dbos-inc/dbos-sdk@5.3.0` in your application. For `effect-dbos/pglite` also install `@electric-sql/pglite@0.6.3`, `@electric-sql/pglite-socket@0.3.4` and `pg@8.23.1`.

## A PostgreSQL worker

```ts
import { Effect, Schema } from 'effect'
import * as Durable from 'effect-dbos'

class Missing extends Schema.TaggedError<Missing>()('Missing', { id: Schema.String }) {}

const find = Durable.workflow('find', {
  input: Schema.String,
  success: Schema.Number,
  error: Missing,
  execute: id => Durable.step('lookup',
    id === 'answer' ? Effect.succeed(42) : Effect.fail(new Missing({ id })),
    { success: Schema.Number, error: Missing }),
})

const url = process.env.DATABASE_URL
if (!url) throw new Error('Set DATABASE_URL to your PostgreSQL database')
const jobs = Durable.queue('lookups', {
  globalConcurrency: 8, workerConcurrency: 2,
  rateLimit: { limitPerPeriod: 20, periodSec: 10 },
})
const live = Durable.layer({
  name: 'lookup', systemDatabaseUrl: url, applicationVersion: '1',
  executorID: process.env.WORKER_ID ?? 'local',
}, [find], { queues: [jobs], shutdownTimeout: '15 seconds' })

const program = Effect.gen(function* () {
  const handle = yield* find.start('answer', { id: 'lookup-1', queue: jobs.name })
  yield* Effect.log(yield* handle.result)
})
await Effect.runPromise(Effect.provide(program, live))
```

Declare workflows before launch so DBOS can recover them. Provide application dependencies to the **worker** with `live.pipe(Layer.provide(services))`. A recovered workflow does not have the submitting request's services. In a server, provide the layer once around the server lifetime, not once per request. The [local demo](examples/demo.ts) uses `pglite({ dataDir, name, applicationVersion }, workflows, options)` instead of `Durable.layer`.

## Execution contract

- `workflow.start(input, { id, queue, timeout })` submits work. The options are optional. Omit `id` to generate a new ID. A repeated ID can return the original result. `workflow.get(id)` verifies the registered workflow name before decoding a stored result.
- `yield* handle.result` waits for completion. `handle.wait(duration)` bounds the caller's wait. Interrupting a wait does not cancel persisted work. `handle.cancel`, `handle.resume` and `handle.status` are effects. For control by ID, use `const client = yield* Durable.Client` and `yield* client.get(id)`.
- Inside a workflow, `yield* Durable.child(definition, input, options)` starts a durable child and returns its decoded result. For time, randomness and timers use `yield* Durable.now` (epoch milliseconds), `yield* Durable.uuid`, `yield* Durable.workflowId` and `yield* Durable.sleep('2 seconds')`.
- Keep checkpoint order deterministic **within** a workflow. Use `Durable.all` or `Durable.forEach` for [parallel branches](#parallel-branches), never plain `Effect.all` with concurrency. Run independent workflows concurrently. Put I/O and nondeterminism inside lazy step bodies. Work performed while constructing the effect runs again on replay.
- `Durable.step(name, effect, { success, error, retry, timeout })` uses DBOS retry policy. For example, `retry: { maxAttempts: 3, intervalSeconds: 1, backoffRate: 2 }` limits attempts with exponential backoff. The timeout applies per attempt. Avoid layering an independent `Effect.retry` on top unless the multiplied attempt count is deliberate.

### Parallel branches

```ts
const [user, orders] = yield* Durable.all([
  Effect.flatMap(fetchUser, cleanUser), // two steps, one branch
  fetchOrders,
], { concurrency: 4 })
const pages = yield* Durable.forEach(urls, url => fetchPage(url), { concurrency: 8 })
```

DBOS numbers checkpoints in the order they start. With plain `Effect.all`, that order depends on which branch is faster, so a recovered workflow can fail, repeat finished steps or hand one branch another's result. `Durable.all` and `Durable.forEach` give each branch its own block of checkpoint IDs. Any durable operation works inside a branch, including sleeps, messages, child workflows and nested branches.

- Every branch runs to its end, even after another fails. The result is then the first failure by position, not by time. Cancellation still stops all of them.
- `concurrency` limits the branches running at once. The default is all of them.
- `stepsPerBranch` is the size of a branch's block: 100,000 IDs, or 1,000 inside another branch. Exceeding it is a `RuntimeError`. Waiting for a child uses about two IDs every five seconds, so raise it for a long wait in a nested branch.
- The number of branches and `stepsPerBranch` are recorded. Changing either under a pending workflow is a `ReplayError`, so derive the list from input or a step's result, and use `Durable.patch` for a code change.
- Two branches must not `receive` on the same topic. Which one gets a message would be a race.
- DBOS forks and rewinds at a checkpoint ID. Going back to a step in one branch keeps the branches before it and reruns the ones after it, finished or not.

### The crash window

A worker can die after a downstream system commits and before DBOS checkpoints the step. On recovery DBOS may run the step again. Inside a step, `const { workflowId, stepId, name, idempotencyKey } = yield* Durable.StepContext` supplies a stable key for that logical operation. Send the key to an API that honors it or enforce a unique constraint in the same transaction as your business write. Retain deduplication records for the full replay horizon. Treat workflow IDs as globally unique within each downstream namespace.

Use `StepContext.attempt` (one-based) and `StepContext.maxAttempts` for diagnostics, not as part of the idempotency key. Use abort-aware Effect operations for interruptible I/O. An abort signal cannot stop code that ignores it or roll back a completed charge. A timed-out attempt can overlap a retry.

### Errors and schemas

Use synchronous JSON-compatible Effect codecs for persisted values. Declare `error` on each fallible step and each workflow that can propagate the domain error. A schema-backed error is restored through the declared codec. An unhandled domain failure records native DBOS status `ERROR`, not a successful result containing an error. Use `Effect.catchTag` to distinguish domain failures from `WorkflowNotFound`, `WorkflowCancelled`, `WorkflowTimeout`, `WorkflowConflict`, `SerializationError`, `DatabaseError`, `ReplayError` and `RuntimeError`. Infrastructure failures carry `operation` and `cause`. Avoid logging raw causes, workflow inputs or DBOS status objects when they can contain customer data.

`RuntimeError.kind` distinguishes `runtime`, `defect` and `interruption`. An interruption recorded by a remote worker is different from an interrupt on the local waiting fiber. If a DBOS step exhausts retries, the last attempt determines the typed failure.

For example, a new field `currency: Schema.String.pipe(Schema.withDecodingDefaultKey(Effect.succeed('USD')))` reads old records without the field and writes the current shape. Invalid values still fail decoding. See [the migration and error round-trip tests](test/boundary.test.ts).

## Coordination

- Register queues with the layer. Worker concurrency is per process, global concurrency is across workers, and a rate limit controls starts in a period. A workflow awaiting a child can occupy a queue slot. Use a separate queue for the child.
- Both SDK versions support partitions. For example, register `Durable.queue('fetch', { globalConcurrency: 40, workerConcurrency: 8, partitionConcurrency: 2, partitionWorkerConcurrency: 1, partitionRateLimit: { limitPerPeriod: 5, periodSec: 10 } })`. Submit with `fetchPage.start(url, { queue: 'fetch', partitionKey: new URL(url).hostname, priority: 10, deduplicationID: url })`. Any partition limit requires a nonempty key on every submission. Queue-wide limits still apply. The SDK scheduler cannot supply a partition key, so schedule a workflow that submits partitioned children.
- Lower priority numbers run first (0 to 2147483647, default 0). An active duplicate `deduplicationID` on the same queue fails with `WorkflowConflict`. Include the host in the ID for per-host deduplication. Use a workflow ID for durable replay after completion.
- `Durable.send(id, codec, value, { topic, idempotencyKey })` sends a message. In the destination workflow use `Durable.receive(codec, { topic, timeout })`. `Durable.setEvent(key, codec, value)` publishes a named value; `Durable.getEvent(id, key, codec, { timeout })` reads it. Receive and get-event return `Option`, distinguishing timeout from a present nullable value.
- Messages, events and stream items use `{ value: encodedPayload }` on the wire. Use this envelope when interoperating with native DBOS clients. Sending and reading events require a live `Client`; workflows receive it automatically.
- `Durable.writeStream(key, codec, value)` appends an item. `Durable.closeStream(key)` signals completion. Outside workflows consume `Durable.readStream(id, key, codec, { offset, timeout })` as an Effect `Stream`. The offset is zero-based and inclusive. Save the next offset after processing an item. For consumers that can crash between handling and saving, make processing idempotent too.
- `Durable.schedule(name, { context, success, execute })` defines a scheduled workflow; `execute` receives `{ scheduledDate, context }`. Register it with the worker, then `yield* digest.apply('daily', { cron: '0 9 * * *', cronTimezone: 'UTC', context: 'org' })` for a definition named `digest` using `Schema.String` context. Schedules persist in DBOS. Five-field cron has minute resolution. Six fields include seconds (`*/10 * * * * *` runs every ten seconds). Workers sharing a schedule name and database use the same workflow ID for each scheduled instant. The other workers keep scheduling after a worker exits. A tick can be missed during downtime. Choose the time zone explicitly and review the amount of missed work before enabling automatic backfill.

## Operations

### PostgreSQL fleets

Set a stable application name and explicit `applicationVersion`. Give each live worker a unique `executorID`. Without fleet recovery, restart failed workers with their previous IDs and compatible versions. With fleet recovery a replacement can use a fresh ID, such as a Kubernetes pod name.

```ts
const live = Durable.layer({
  name: 'lookup', applicationVersion: '1', executorID: process.env.HOSTNAME,
  systemDatabaseUrl: url, systemDatabasePoolSize: 12,
}, [find], {
  queues: [jobs], shutdownTimeout: '15 seconds',
  fleet: { heartbeat: '5 seconds', deadAfter: '30 seconds', node: process.env.NODE_NAME,
    metadata: { region: 'west' } },
  onEvent: event => console.info(JSON.stringify(event)),
})
```

Enable `fleet` on every worker. Its defaults are a 5-second heartbeat, a 30-second `deadAfter` and the hostname. Set `deadAfter` to at least two heartbeats and allow for database failover, event loop pauses and graceful drain. A database lease elects one worker per application and version. It expires after `deadAfter`. The leader asks the DBOS executor to recover stale workers' `PENDING` jobs of the same version. DBOS re-enqueues them on their original queue or its internal queue. Takeover time includes the next heartbeat, polling and queue limits. Keep compatible workers and queue registrations running until old work drains.

The layer creates `effect_dbos_executors` and `effect_dbos_leases` in the DBOS schema. With `runMigrations: false`, first launch a migration-enabled fleet worker and grant the serving role select, insert and update on both tables. Retain executor rows while they own pending work. Back up the system schema with the data it references.

**Split brain.** An isolated worker can still be running when its lease or heartbeat expires. DBOS checks ownership on durable writes and reuses completed checkpoints. A step in flight on both workers can still perform the same external write twice. Enforce `StepContext.idempotencyKey` downstream, including concurrent requests, as described under [the crash window](#the-crash-window).

**Primary failover.** Point `systemDatabaseUrl` at the CloudNativePG `-rw` service and set `connect_timeout=5` in the URL. Budget connections across all replicas, leaving capacity for DBOS background tasks and administration. For a caller-owned `pg.Pool`, start with `max: 12`, `connectionTimeoutMillis: 5000`, `keepAlive: true`, `keepAliveInitialDelayMillis: 5000` and an idle connection error listener. The layer guards unhandled pool errors while open. Keep statement timeouts above normal checkpoint and migration times. A cancelled statement can fail the operation. DBOS retries transient connection failures with backoff, and the fleet retries on the next heartbeat. Retry application I/O separately using idempotent steps.

**Deployment.** Keep one DBOS owner per process. Let the Effect scope close on termination before the orchestrator kills the process. Budget extra time beyond `shutdownTimeout` for database cleanup. Handles belong to their worker lifetime; retrieve them by ID after relaunch. Caller-supplied `systemDatabasePool` instances remain caller-owned. With restricted database roles, migrate separately using the matching DBOS SDK and set `runMigrations: false` for serving processes.

The drain timeout bounds graceful waiting, not process lifetime. A native DBOS sleep or retry backoff can keep a timer alive until its original wake time. Set an outer termination deadline in the supervisor. On forced exit, let DBOS recover pending work rather than marking the workflow cancelled.

**Version changes.** A definition's `version` changes its registered name to `name@version`. Keep old definitions available until their pending workflows, queued jobs and schedules have drained. Do not assume changing `applicationVersion` migrates pending work. For an in-place control-flow change, enable `enablePatching: true` and branch on `yield* Durable.patch('add-validation-v2')` at the changed checkpoint. Old histories can follow the old branch. Once no unpatched run can replay, switch to `Durable.deprecatePatch` and the new branch; remove the marker only after all runs using the original patch have retired. Decode old and new wire formats during a schema transition. A patch marker does not transform persisted data.

### Monitoring

`onEvent` receives `enqueued` for adapter queue submissions, `started`, `completed` and `failed` for workflow execution attempts, `recovered` when the leader re-enqueues work, and `stepCompleted` for each executed attempt. Events carry `workflowId`, `workflowName`, optional `queue` and `executorId`. Recovery includes `previousExecutorId`. Step events include `stepId`, `stepName`, `durationMs`, `attempt` and `success`. Hooks run asynchronously outside the workflow. Keep them short. Failures are ignored, submissions can repeat and a process exit may lose events. Execution events can precede the database commit.

For persisted state, run these effects outside workflows with a live `Client`.

- `yield* Durable.listWorkflows({ status: 'SUCCESS', workflowName: 'find', queueName: 'lookups', startTime, endTime, limit: 100 })` accepts ISO timestamps and returns DBOS statuses without inputs or outputs. `durationMs` includes queue time and runs to completion or the current time.
- `yield* Durable.queueDepth` returns `{ queue, enqueued, pending }` for nonempty queues.
- `yield* Durable.listExecutors` returns worker IDs, versions, nodes, metadata, start and last-seen dates and `alive` by database time. Without the fleet table it returns an empty array.
- `yield* Durable.listWorkflowSteps(id)` returns checkpoint IDs, names, timing, failure flags and child IDs.

**Tracing.** Configure `telemetry: { log: event => console.info(JSON.stringify(event)) }` in the third layer argument. Configure an OpenTelemetry provider before launch or pass its `tracer`; use `tracer: false` for logs only. The adapter records execution attempts, not skipped checkpoint reads. Step spans are children of workflow spans, and the Effect parent span carries the trace context. Events include workflow and step identifiers and status, not payloads. Do not put secrets in names or IDs. The application owns exporter shutdown and DBOS's own logger configuration.

**PGlite.** Pin DBOS **5.3.0**. DBOS 5.7.0 can stall on the single session because a background lock holds a connection. PGlite uses a private Unix socket and one pool connection with LISTEN/NOTIFY disabled. A hard kill can leave a temporary socket directory; a restart uses a fresh one. `pglite({ …, pglite: options })` passes `options` to `PGlite.create`: a `bun build --compile` binary, which has no PGlite files on disk, supplies `pgliteWasmModule`, `initdbWasmModule` and `fsBundle` there. Do not use a shared PGlite directory across replicas.

## Compatibility and verification

The v1 public surface is the ESM exports of `effect-dbos` and `effect-dbos/pglite`. Do not import `dist` internals. Minor releases may add APIs; breaking public signatures or incompatible changes to the adapter's stored representation require a major release. Application-owned schemas, step order and upstream DBOS database migrations remain the application's responsibility.

| Linux runtime | PostgreSQL 17 | PGlite 0.6.3 + socket 0.3.4 |
| --- | --- | --- |
| Bun 1.4.5 | DBOS 5.3.0, 5.7.0 | DBOS 5.3.0 |
| Node 24 | DBOS 5.3.0, 5.7.0 | DBOS 5.3.0 |

Build with `bun run build` before exercising the compiled exports. `bun run check` covers type inference and invalid usage. Run `bun run test:integration` or `bun run test:node` for the corresponding runtime, and `bun test/parallel.ts` or `node test/parallel.ts` to kill and recover parallel branches. Without an environment override the harness uses PGlite. For PostgreSQL set `EFFECT_DBOS_TEST_URL` to a **disposable test database**, never production. The role needs permission to create schemas and terminate its own backends. The harness kills its worker processes, terminates a blocked connection and drops the generated schema afterward.

Run `EFFECT_DBOS_TEST_URL=postgres://localhost/test bun run test:postgres` for verification plus the three-process fleet suite. Use `node test/fleet.ts` with the same variable for Node. Run `bun run test:failover` as an unprivileged user with PostgreSQL 17 `initdb`, `postgres` and `pg_ctl` on `PATH`. It creates a private temporary cluster on a free loopback port, stops it immediately during a step, then restarts and removes it. It ignores `EFFECT_DBOS_TEST_URL`.

`bun run bench` and `bun run bench:node` measure a cold recovery and 40 one-step workflows at concurrency four. The JSON output includes throughput, baseline RSS, and sampled peak RSS and heap usage. These are smoke benchmarks, not capacity guarantees. Measure your actual payloads, database latency and concurrency before sizing production workers.

## Releases

A push to `main` does not publish to npm. Maintainers must claim the npm name, configure trusted publishing for `execution-associates/effect-dbos` using `publish.yml` and environment `npm`, and publish a GitHub release whose stable `vX.Y.Z` tag matches `package.json`. Verify the package contents with `npm pack --dry-run` before releasing. See [the publishing workflow](.github/workflows/publish.yml).

[MIT](LICENSE)
