import { createHash } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { DBOS, type DBOSConfig, DBOSWorkflowConflictError, Error as SDKError, type WorkflowStatus } from '@dbos-inc/dbos-sdk'
import { Context, Duration, Effect, Layer, type Schema, type Scope } from 'effect'
import {
  attempt, boundary, classify, type Codec, type DurableError, type Output, ReplayError, RuntimeError,
  wire, WorkflowCancelled, WorkflowConflict, WorkflowNotFound, WorkflowTimeout,
} from './boundary.js'
import { type Queue, registerQueues } from './scheduling.js'
import { inScope, withScope } from './scope.js'
import { registerFleet, type FleetOptions } from './fleet.js'
import { notify, type LifecycleHook, observe, type Telemetry, withTelemetry } from './telemetry.js'

const maxTimer = 2_147_483_647

function milliseconds(duration: Duration.Input, minimum = 0, maximum = Number.MAX_SAFE_INTEGER) {
  const ms = Math.ceil(Duration.toMillis(duration))
  if (!Number.isFinite(ms) || ms < minimum || ms > maximum) {
    throw new RangeError(`Expected a duration between ${minimum} and ${maximum} milliseconds`)
  }
  return ms
}

export function inWorkflow<A, E, R>(operation: string, run: () => Effect.Effect<A, E, R>) {
  return Effect.flatMap(inScope(() => DBOS.isInWorkflow()), (inside): Effect.Effect<A, E | DurableError, R> => inside
    ? run()
    : Effect.fail(new RuntimeError({ operation, cause: 'Requires a workflow body, outside any step' })))
}

export const now = inWorkflow('now', () => attempt('now', () => DBOS.now()))
export const uuid = inWorkflow('uuid', () => attempt('uuid', () => DBOS.randomUUID()))
export const workflowId = inWorkflow('workflowId', () => inScope(() => DBOS.workflowID!))

export function sleep(duration: Duration.Input): Effect.Effect<void, DurableError> {
  return inWorkflow('sleep', () => attempt('sleep', () => DBOS.sleep(milliseconds(duration))))
}

export function patch(id: string) {
  return inWorkflow('patch', () => attempt('patch', () => DBOS.patch(id)))
}

export function deprecatePatch(id: string) {
  return inWorkflow('deprecatePatch', () => attempt('deprecatePatch', () => DBOS.deprecatePatch(id)))
}

export class StepContext extends Context.Service<StepContext, {
  readonly workflowId: string
  readonly stepId: number
  readonly name: string
  readonly attempt: number
  readonly maxAttempts: number
  readonly idempotencyKey: string
}>()('effect-dbos/StepContext') {}

export interface StepOptions {
  readonly retry?: {
    readonly maxAttempts: number
    readonly backoffRate?: number
    readonly intervalSeconds?: number
  }
  /** Per attempt, including the first one. */
  readonly timeout?: Duration.Input
}

function stepConfig(name: string, { retry, timeout }: StepOptions) {
  if (!name.trim()) throw new RangeError('Expected a nonempty step name')
  if (retry) {
    const { maxAttempts, intervalSeconds = 1, backoffRate = 2 } = retry
    if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1 ||
        !Number.isFinite(intervalSeconds) || intervalSeconds < 0 ||
        !Number.isFinite(backoffRate) || backoffRate <= 0) {
      throw new RangeError('Expected positive integer maxAttempts, nonnegative intervalSeconds and positive backoffRate')
    }
  }
  return { name, retriesAllowed: !!retry, ...retry,
    timeoutMS: timeout === undefined ? undefined : milliseconds(timeout, 1, maxTimer) }
}

// A step used in an ordinary SDK workflow has no Effect worker supervising it.
type Run = (body: (signal?: AbortSignal) => Promise<Schema.Json>) => Promise<Schema.Json>
const Run = Context.Reference<Run>('effect-dbos/Run', { defaultValue: () => body => body() })

export function step<A, E = never, R = never>(
  name: string,
  program: Effect.Effect<NoInfer<A>, NoInfer<E> | DurableError, R>,
  options: Output<A, E> & StepOptions,
): Effect.Effect<A, E | DurableError, Exclude<R, StepContext>> {
  const output = boundary(options)
  return inWorkflow(name, () => Effect.contextWith<Exclude<R, StepContext>, A, E | DurableError, never>(context =>
    output.read(name, signal => DBOS.runStep(() => Context.get(context, Run)(workerSignal => {
      const workflowId = DBOS.workflowID!
      const stepId = DBOS.stepID!
      const status = DBOS.stepStatus!
      const signals = [signal, status.cancelSignal]
      if (workerSignal) signals.push(workerSignal)
      if (status.timeoutSignal) signals.push(status.timeoutSignal)
      let key: string | undefined
      const body = Effect.provideService(program, StepContext, {
        workflowId, stepId, name, attempt: status.currentAttempt ?? 1,
        maxAttempts: options.retry?.maxAttempts ?? 1,
        get idempotencyKey() {
          return key ??= createHash('sha256').update(JSON.stringify([workflowId, stepId])).digest('hex')
        },
      })
      return observe('step', name, withScope(context), ctx => output.run(body, ctx, AbortSignal.any(signals), name))
    }), stepConfig(name, options)))))
}

type Runner = (input: Schema.Json | Date, context?: Schema.Json) => Promise<Schema.Json>
export interface Definition<R> {
  readonly name: string
  readonly register: (context: Context.Context<R>, client: typeof Client.Service) => Runner
}

export interface Control {
  readonly id: string
  readonly status: Effect.Effect<WorkflowStatus, DurableError>
  readonly cancel: Effect.Effect<void, DurableError>
  readonly resume: Effect.Effect<void, DurableError>
}
export interface Handle<A, E> extends Control {
  readonly result: Effect.Effect<A, E | DurableError>
  /** Limit this wait without cancelling the workflow. */
  readonly wait: (timeout: Duration.Input) => Effect.Effect<A, E | DurableError>
}
export interface StartOptions {
  readonly id?: string
  readonly queue?: string
  readonly partitionKey?: string
  readonly priority?: number
  readonly deduplicationID?: string
  /** DBOS workflow deadline, independent of the calling fiber. */
  readonly timeout?: Duration.Input
}
export interface Workflow<I, A, E, R> extends Definition<R> {
  readonly start: (input: I, options?: StartOptions) => Effect.Effect<Handle<A, E>, DurableError, Client>
  readonly get: (id: string) => Effect.Effect<Handle<A, E>, DurableError, Client>
}

export class Client extends Context.Service<Client, {
  readonly get: (id: string) => Effect.Effect<Control, DurableError>
  readonly cancel: (id: string) => Effect.Effect<void, DurableError>
  readonly runner: (definition: Definition<unknown>) => Effect.Effect<Runner, DurableError>
  readonly ensureOpen: Effect.Effect<void, DurableError>
  readonly signal: AbortSignal
  readonly onEvent?: LifecycleHook
  readonly validateQueue?: (queue: string, partitionKey?: string) => void
}>()('effect-dbos/Client') {}

async function statusOf(id: string, loadInput: boolean) {
  // listWorkflows records the read inside a workflow without requiring a second pool connection.
  const [status] = await DBOS.listWorkflows({ workflowIDs: [id], loadInput })
  if (!status) throw new WorkflowNotFound({ operation: 'status', cause: `Unknown workflow ID ${id}` })
  return status
}

function control(id: string, client: typeof Client.Service): Control {
  return {
    id,
    status: Effect.andThen(client.ensureOpen, attempt('status', () => statusOf(id, true))),
    cancel: client.cancel(id),
    resume: Effect.andThen(client.ensureOpen, attempt('resume', async () => { await DBOS.resumeWorkflow(id) })),
  }
}

function timedOut(id: string) {
  return new WorkflowTimeout({ operation: 'result', cause: `Timed out waiting for ${id}` })
}

// External waiters use single reads and an abortable delay, not a detached SDK getResult loop.
// Inside a workflow DBOS must checkpoint the wait. Bound each SDK poll in case its fiber exits.
async function waitFor(id: string, signal: AbortSignal, remaining = Infinity): Promise<unknown> {
  const durable = DBOS.isInWorkflow()
  for (;;) {
    signal.throwIfAborted()
    if (durable) {
      const slice = Math.min(remaining, 5_000)
      try {
        const value = await DBOS.getResult(id, { timeoutSeconds: slice / 1000, pollingIntervalMs: 50 })
        if (value !== null) return value
        // DBOS uses null for both a timeout and a successful null result.
        remaining -= slice
      } catch (cause) {
        if (!(classify('result', cause) instanceof WorkflowCancelled) ||
            !(cause instanceof Error) || Reflect.get(cause, 'workflowID') !== id) throw cause
      }
      signal.throwIfAborted()
    }
    const status = await statusOf(id, false)
    switch (status.status) {
      case 'SUCCESS': return status.output
      case 'ERROR': throw status.error
      case 'CANCELLED':
        if (status.deadlineEpochMS !== undefined && (status.completedAt ?? status.updatedAt)! >= status.deadlineEpochMS) {
          throw timedOut(id)
        }
        throw new WorkflowCancelled({ operation: 'result', cause: `Workflow ${id} was cancelled` })
      case 'MAX_RECOVERY_ATTEMPTS_EXCEEDED':
        throw new ReplayError({ operation: 'result', cause: `Recovery attempts exhausted for ${id}` })
    }
    if (remaining <= 0) throw timedOut(id)
    if (!durable) await delay(50, undefined, { signal })
  }
}

export function workflow<I, A, E = never, R = never>(name: string, config: Output<A, E> & {
  readonly input: Codec<I>
  readonly version?: string
  readonly execute: (input: I) => Effect.Effect<NoInfer<A>, NoInfer<E> | DurableError, R>
}): Workflow<I, A, E, Exclude<R, Client>> {
  const input = wire(config.input)
  const output = boundary(config)
  const registered = config.version === undefined ? name : `${name}@${config.version}`
  function handle(id: string, client: typeof Client.Service): Handle<A, E> {
    const read = (ms?: number) => Effect.andThen(client.ensureOpen, output.read(`result ${registered}`, signal =>
      waitFor(id, AbortSignal.any([signal, client.signal]), ms)))
    const result = read()
    return {
      ...control(id, client), result,
      wait: duration => Effect.flatMap(Effect.try({
        try: () => milliseconds(duration, 0, maxTimer), catch: cause => classify('wait', cause),
      }), ms => Effect.flatMap(inScope(() => DBOS.isInWorkflow()), inside => inside
        ? read(ms)
        : Effect.timeoutOrElse(result, { duration: ms, orElse: () => Effect.fail(timedOut(id)) }))),
    }
  }
  const definition: Workflow<I, A, E, Exclude<R, Client>> = {
    name: registered,
    register: (context, client) => {
      if (!name.trim() || config.version?.trim() === '') throw new RangeError('Expected a nonempty workflow name and version')
      return DBOS.registerWorkflow(async (raw: Schema.Json | Date, scheduleContext?: Schema.Json) =>
        Context.get(context, Run)(signal => observe('workflow', registered, withScope(context), ctx => {
          const value = input.decode(raw instanceof Date
            ? { scheduledDate: raw.toISOString(), context: scheduleContext }
            : raw)
          const body = Effect.provideService(Effect.suspend(() => config.execute(value)), Client, client)
          return output.run(body, ctx, signal, registered)
        })), { name: registered })
    },
    start: (value, options) => Effect.gen(function* () {
      const client = yield* Client
      const runner = yield* client.runner(definition)
      const started = yield* attempt(`start ${registered}`, async () => {
        if (options?.id?.trim() === '' || options?.queue?.trim() === '') throw new RangeError('Expected a nonempty workflow ID and queue')
        if (options?.queue) client.validateQueue?.(options.queue, options.partitionKey)
        if (options?.priority !== undefined && !Number.isSafeInteger(options.priority)) throw new RangeError('Expected integer priority')
        if (options?.deduplicationID?.trim() === '') throw new RangeError('Expected nonempty deduplication ID')
        return DBOS.startWorkflow(runner, {
          enqueueOptions: { queuePartitionKey: options?.partitionKey, priority: options?.priority,
            deduplicationID: options?.deduplicationID },
          workflowID: options?.id, queueName: options?.queue,
          timeoutMS: options?.timeout === undefined ? undefined : milliseconds(options.timeout, 1),
        })(input.encode(value))
      })
      if (client.onEvent && options?.queue) notify(client.onEvent, { type: 'enqueued', workflowId: started.workflowID,
        workflowName: registered, queue: options.queue, executorId: DBOS.executorID })
      return handle(started.workflowID, client)
    }),
    get: id => Effect.gen(function* () {
      const client = yield* Client
      yield* client.runner(definition)
      const found = handle(id, client)
      const status = yield* found.status
      if (status.workflowName !== registered) {
        return yield* Effect.fail(new WorkflowConflict({ operation: 'get', cause: `Expected ${registered}, found ${status.workflowName}` }))
      }
      return found
    }),
  }
  return definition
}

export function child<I, A, E, R>(definition: Workflow<I, A, E, R>, input: NoInfer<I>, options?: StartOptions) {
  return inWorkflow('child', () => Effect.flatMap(definition.start(input, options), handle => handle.result))
}

export interface WorkerOptions {
  readonly queues?: readonly Queue[]
  readonly shutdownTimeout?: Duration.Input
  readonly telemetry?: Telemetry
  readonly fleet?: FleetOptions
  readonly onEvent?: LifecycleHook
}

// All copies of the package in this process must agree on one owner, including during launch and drain.
const lease = Symbol.for('effect-dbos/worker')

function worker(options: WorkerOptions) {
  const closed = new AbortController()
  const runners = new Map<Definition<unknown>, Runner>()
  const active = new Set<{ id: string, controller: AbortController, promise: Promise<Schema.Json> }>()
  let draining = false
  const ensureOpen = Effect.flatMap(inScope(() => DBOS.isWithinWorkflow()), within => closed.signal.aborted || (draining && !within)
    ? Effect.fail(new RuntimeError({ operation: 'worker', cause: 'Worker scope is closed' }))
    : Effect.void)
  const client: typeof Client.Service = Client.of({
    signal: closed.signal, ensureOpen, onEvent: options.onEvent,
    validateQueue(name, key) {
      if (key?.trim() === '') throw new RangeError('Expected nonempty partition key')
      const queue = options.queues?.find(queue => queue.name === name)
      if (!queue) return
      const { partitionConcurrency, partitionWorkerConcurrency, partitionRateLimit } = queue.options
      if (Boolean(partitionConcurrency || partitionWorkerConcurrency || partitionRateLimit) !== (key !== undefined)) {
        throw new RangeError(`Queue ${name}: supply a partition key exactly when the queue is partitioned`)
      }
    },
    get: id => {
      const handle = control(id, client)
      return Effect.as(handle.status, handle)
    },
    cancel: id => Effect.andThen(ensureOpen, attempt('cancel', async () => {
      await DBOS.cancelWorkflow(id)
      for (const entry of active) {
        if (entry.id === id) entry.controller.abort(new SDKError.DBOSWorkflowCancelledError(id))
      }
    })),
    runner: definition => Effect.andThen(ensureOpen, Effect.suspend(() => {
      const runner = runners.get(definition)
      return runner ? Effect.succeed(runner) : Effect.fail(new RuntimeError({
        operation: 'lookup', cause: `Unregistered workflow ${definition.name}`,
      }))
    })),
  })
  const run: Run = async body => {
    const id = DBOS.workflowID!
    if (closed.signal.aborted) throw new DBOSWorkflowConflictError(id)
    const controller = new AbortController()
    const entry = { id, controller, promise: body(controller.signal) }
    active.add(entry)
    try { return await entry.promise }
    finally {
      active.delete(entry)
      // A torn-down execution must not turn an interruption into a persisted ERROR on a caller-owned pool.
      controller.signal.throwIfAborted()
    }
  }
  async function shutdown(timeout: number) {
    draining = true
    try {
      await DBOS.shutdown({ deregister: true, workflowCompletionTimeoutMS: timeout })
    } finally {
      closed.abort(new RuntimeError({ operation: 'shutdown', cause: 'Worker scope is closed' }))
      for (const entry of active) entry.controller.abort(new DBOSWorkflowConflictError(entry.id))
      await Promise.allSettled(Array.from(active, entry => entry.promise))
    }
  }
  return { client, runners, run, shutdown }
}

/** Hold the process lease until DBOS, the Effect programs and all owned database resources close. */
export function makeLayer<R>(
  config: Effect.Effect<DBOSConfig, DurableError, Scope.Scope>,
  workflows: readonly Definition<R>[],
  options: WorkerOptions = {},
): Layer.Layer<Client, DurableError, R> {
  return Layer.effect(Client, Effect.gen(function* () {
    const timeout = yield* Effect.acquireRelease(
      Effect.try({
        try: () => {
          if (Reflect.has(globalThis, lease) || DBOS.isInitialized()) throw new Error('DBOS already has an active owner')
          const names = workflows.map(w => w.name)
          if (names.some(n => !n.trim()) || new Set(names).size !== names.length) {
            throw new Error('Workflow names must be unique and nonempty')
          }
          const timeout = milliseconds(options.shutdownTimeout ?? '5 seconds', 0, maxTimer)
          Object.defineProperty(globalThis, lease, { value: true, configurable: true })
          return timeout
        },
        catch: cause => new RuntimeError({ operation: 'configure', cause }),
      }),
      () => Effect.sync(() => { Reflect.deleteProperty(globalThis, lease) }),
    )
    const settings = yield* config
    if (DBOS.isInitialized()) return yield* Effect.fail(new RuntimeError({ operation: 'configure', cause: 'DBOS already has an active owner' }))
    const { client, runners, run, shutdown } = worker(options)
    const context = withTelemetry(Context.add(yield* Effect.context<R>(), Run, run), options.telemetry, options.onEvent)
    // DBOS only guards idle connections on pools it owns. A dropped idle
    // connection on a caller pool without an error listener kills the process.
    const pool = settings.systemDatabasePool
    if (pool && !pool.listenerCount('error')) {
      const warn = () => console.warn('DBOS pool lost an idle connection')
      pool.on('error', warn)
      yield* Effect.addFinalizer(() => Effect.sync(() => { pool.off('error', warn) }))
    }
    yield* Effect.addFinalizer(() => Effect.promise(() => shutdown(timeout)))
    yield* Effect.uninterruptible(attempt('launch', async () => {
      DBOS.setConfig(settings)
      for (const definition of workflows) runners.set(definition, definition.register(context, client))
      if (options.fleet) registerFleet(settings, options.fleet, options.onEvent)
      registerQueues(options.queues ?? [])
      await DBOS.launch()
    }))
    return client
  }))
}

export function layer<R>(config: DBOSConfig, workflows: readonly Definition<R>[], options?: WorkerOptions) {
  return makeLayer(Effect.succeed(config), workflows, options)
}
