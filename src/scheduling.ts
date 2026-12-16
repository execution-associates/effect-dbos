import { DBOS, type ScheduledWorkflowFn } from '@dbos-inc/dbos-sdk'
import { Effect, Schema } from 'effect'
import { attempt, type Codec, type DurableError, type Output, wire } from './boundary.js'
import { Client, workflow, type Workflow } from './durable.js'

// Partitioned queues require a partition key on every enqueue, including cron runs.
export type QueueOptions = Readonly<Pick<NonNullable<Parameters<typeof DBOS.registerQueue>[1]>,
  'partitionConcurrency' | 'partitionWorkerConcurrency' | 'partitionRateLimit' |
  'globalConcurrency' | 'workerConcurrency' | 'rateLimit' | 'minPollingIntervalMs' | 'onConflict'>>

export interface Queue {
  readonly name: string
  readonly options: QueueOptions
}

/** Declare a database-backed queue. Pass it to the layer's `queues` option. */
export function queue(name: string, options: QueueOptions = {}): Queue {
  return { name, options }
}

export function registerQueues(queues: readonly Queue[]): void {
  if (!queues.length) return
  const names = new Set<string>()
  for (const { name, options } of queues) {
    if (!name.trim() || names.has(name)) throw new Error('Queue names must be unique and nonempty')
    names.add(name)
    const { globalConcurrency, workerConcurrency, rateLimit, partitionConcurrency, partitionWorkerConcurrency,
      partitionRateLimit, minPollingIntervalMs } = options
    for (const limit of [globalConcurrency, workerConcurrency, rateLimit?.limitPerPeriod,
      partitionConcurrency, partitionWorkerConcurrency, partitionRateLimit?.limitPerPeriod]) {
      if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 1)) {
        throw new RangeError(`Queue ${name}: concurrency and rate limits must be positive integers`)
      }
    }
    for (const period of [rateLimit?.periodSec, partitionRateLimit?.periodSec, minPollingIntervalMs]) {
      if (period !== undefined && (!Number.isFinite(period) || period <= 0)) {
        throw new RangeError(`Queue ${name}: periods must be finite and positive`)
      }
    }
  }
  // DBOS.registerQueue needs the system database and application version initialized.
  DBOS.registerLifecycleCallback({
    async initialize() {
      for (const { name, options } of queues) await DBOS.registerQueue(name, options)
    },
  })
}

export interface ScheduleInput<C> {
  readonly scheduledDate: Date
  readonly context: C
}

export interface Schedule<C, A, E, R> extends Workflow<ScheduleInput<C>, A, E, R> {
  /** Upsert a persistent DBOS schedule outside a workflow, preserving pause state. */
  readonly apply: (scheduleName: string, options: {
    readonly cron: string
    readonly context: C
    readonly queue?: string
    readonly cronTimezone?: string
    readonly automaticBackfill?: boolean
  }) => Effect.Effect<void, DurableError, Client>
}

/** Register this definition alongside other workflows, then run `apply` with a live Client. */
export function schedule<C, A, E = never, R = never>(name: string, config: Output<A, E> & {
  readonly context: Codec<C>
  readonly version?: string
  readonly execute: (input: ScheduleInput<C>) => Effect.Effect<NoInfer<A>, NoInfer<E> | DurableError, R>
}): Schedule<C, A, E, Exclude<R, Client>> {
  const context = wire(config.context)
  const job = workflow<ScheduleInput<C>, A, E, R>(name, {
    ...config,
    input: Schema.Struct({ scheduledDate: Schema.DateFromString, context: config.context }),
  })
  const apply: Schedule<C, A, E, Exclude<R, Client>>['apply'] = (scheduleName, options) => Effect.gen(function* () {
    const client = yield* Client
    const runner = yield* client.runner(job)
    yield* attempt(`schedule ${scheduleName}`, async () => {
      if (!scheduleName.trim()) throw new Error('Schedule name must be nonempty')
      if (options.queue !== undefined && !options.queue.trim()) throw new Error('Queue name must be nonempty')
      if (options.queue) client.validateQueue?.(options.queue)
      await DBOS.applySchedules([{
        scheduleName,
        // DBOS looks up the registered function by identity; the scheduler ignores its result.
        workflowFn: runner as unknown as ScheduledWorkflowFn,
        schedule: options.cron,
        context: context.encode(options.context),
        queueName: options.queue,
        cronTimezone: options.cronTimezone,
        automaticBackfill: options.automaticBackfill,
      }])
    })
  })
  return Object.assign(job, { apply })
}
