import { DBOS, type DBOSConfig, type WorkflowStatus } from '@dbos-inc/dbos-sdk'
import { Context, Duration, Effect, Layer, type Schema, type Scope } from 'effect'
import { attempt, boundary, type Codec, DurableError, type Output, wire } from './boundary.js'

export { DurableError }

function inWorkflow<A, E, R>(operation: string, run: () => Effect.Effect<A, E, R>) {
  return Effect.suspend((): Effect.Effect<A, E | DurableError, R> => DBOS.isInWorkflow()
    ? run()
    : Effect.fail(new DurableError({ operation, cause: 'Requires a workflow body, outside any step' })))
}

export function step<A, E = never, R = never>(
  name: string,
  program: Effect.Effect<NoInfer<A>, NoInfer<E>, R>,
  schemas: Output<A, E>,
): Effect.Effect<A, E | DurableError, R> {
  const output = boundary(schemas)
  return inWorkflow(name, () => Effect.contextWith<R, A, E | DurableError, never>(context =>
    output.read(name, () => DBOS.runStep(() => output.run(program, context), { name }))))
}

export function sleep(duration: Duration.Input): Effect.Effect<void, DurableError> {
  return inWorkflow('sleep', () => attempt('sleep', async () => {
    const ms = Duration.toMillis(duration)
    if (!Number.isFinite(ms) || ms < 0) throw new RangeError('Expected a finite non-negative duration')
    await DBOS.sleep(Math.ceil(ms))
  }))
}

type Runner = (input: Schema.Json) => Promise<Schema.Json>
export interface Definition<R> {
  readonly name: string
  readonly register: (context: Context.Context<R>) => Runner
}

export interface Control {
  readonly id: string
  readonly status: Effect.Effect<WorkflowStatus, DurableError>
  readonly cancel: Effect.Effect<void, DurableError>
  readonly resume: Effect.Effect<void, DurableError>
}
export interface Handle<A, E> extends Control {
  readonly result: Effect.Effect<A, E | DurableError>
}
export interface Workflow<I, A, E, R> extends Definition<R> {
  readonly start: (input: I, options?: { id?: string }) => Effect.Effect<Handle<A, E>, DurableError, Client>
  readonly get: (id: string) => Effect.Effect<Handle<A, E>, DurableError, Client>
}

function control(id: string): Control {
  return {
    id,
    status: attempt('status', async () => {
      const status = await DBOS.getWorkflowStatus(id)
      if (!status) throw new Error(`Unknown workflow ID ${id}`)
      return status
    }),
    cancel: attempt('cancel', () => DBOS.cancelWorkflow(id)),
    resume: attempt('resume', async () => { await DBOS.resumeWorkflow(id) }),
  }
}

export class Client extends Context.Service<Client, {
  readonly get: (id: string) => Effect.Effect<Control, DurableError>
  readonly runner: (definition: Definition<unknown>) => Effect.Effect<Runner, DurableError>
}>()('effect-dbos/Client') {}

export function workflow<I, A, E = never, R = never>(name: string, config: Output<A, E> & {
  readonly input: Codec<I>
  readonly execute: (input: I) => Effect.Effect<NoInfer<A>, NoInfer<E> | DurableError, R>
}): Workflow<I, A, E, R> {
  const input = wire(config.input)
  const output = boundary(config)
  function handle(id: string): Handle<A, E> {
    return {
      ...control(id),
      result: output.read(`result ${name}`, () => DBOS.retrieveWorkflow(id).getResult()),
    }
  }
  const definition: Workflow<I, A, E, R> = {
    name,
    register: context => DBOS.registerWorkflow(async (raw: Schema.Json) => {
      return output.run(config.execute(input.decode(raw)), context)
    }, { name }),
    start: (value, options) => Effect.gen(function* () {
      const client = yield* Client
      const runner = yield* client.runner(definition)
      const started = yield* attempt(`start ${name}`, async () =>
        DBOS.startWorkflow(runner, { workflowID: options?.id })(input.encode(value)))
      return handle(started.workflowID)
    }),
    get: id => Effect.gen(function* () {
      const client = yield* Client
      yield* client.runner(definition)
      const status = yield* control(id).status
      if (status.workflowName !== name) {
        return yield* Effect.fail(new DurableError({ operation: 'get', cause: `Expected ${name}, found ${status.workflowName}` }))
      }
      return handle(id)
    }),
  }
  return definition
}

let owned = false

/** DBOS is process-global. Hold the lease until all database resources close. */
export function makeLayer<R>(
  config: Effect.Effect<DBOSConfig, DurableError, Scope.Scope>,
  workflows: readonly Definition<R>[],
): Layer.Layer<Client, DurableError, R> {
  return Layer.effect(Client, Effect.gen(function* () {
    const context = yield* Effect.context<R>()
    yield* Effect.acquireRelease(
      Effect.try({
        try: () => {
          if (owned || DBOS.isInitialized()) throw new Error('DBOS already has an active owner')
          const names = workflows.map(w => w.name)
          if (names.some(n => !n.trim()) || new Set(names).size !== names.length) {
            throw new Error('Workflow names must be unique and nonempty')
          }
          owned = true
        },
        catch: cause => new DurableError({ operation: 'configure', cause }),
      }),
      () => Effect.sync(() => { owned = false }),
    )
    const settings = yield* config
    const runners = new Map<Definition<unknown>, Runner>()
    yield* Effect.addFinalizer(() => Effect.promise(() =>
      DBOS.shutdown({ deregister: true, workflowCompletionTimeoutMS: 5000 })))
    yield* attempt('launch', async () => {
      DBOS.setConfig(settings)
      for (const definition of workflows) runners.set(definition, definition.register(context))
      await DBOS.launch()
    })
    return Client.of({
      get: id => Effect.as(control(id).status, control(id)),
      runner: definition => {
        const runner = runners.get(definition)
        return runner ? Effect.succeed(runner) : Effect.fail(new DurableError({
          operation: 'lookup', cause: `Unregistered workflow ${definition.name}`,
        }))
      },
    })
  }))
}

export function layer<R>(config: DBOSConfig, workflows: readonly Definition<R>[]) {
  return makeLayer(Effect.succeed(config), workflows)
}
