import { DBOS } from '@dbos-inc/dbos-sdk'
import { context, isSpanContextValid, SpanStatusCode, trace, TraceFlags, type Context as TraceContext, type Tracer } from '@opentelemetry/api'
import { Context, Tracer as EffectTracer } from 'effect'
import { runningQueue, runWithTopContext } from './sdk.js'

/** One execution attempt, not a checkpoint read. No inputs, outputs or exception details. */
export interface TelemetryEvent {
  readonly kind: 'workflow' | 'step'
  readonly workflowId: string
  readonly workflowName: string
  readonly stepName?: string
  readonly stepId?: number
  readonly status: 'started' | 'success' | 'error'
  readonly traceId?: string
  readonly spanId?: string
}

export interface Telemetry {
  /** Defaults to the global OpenTelemetry tracer. Set false for logging only. */
  readonly tracer?: Tracer | false
  /** Synchronous structured log sink. Its failures cannot change a durable result. */
  readonly log?: (event: TelemetryEvent) => void
}

export type LifecycleEvent = {
  readonly workflowId: string
  readonly workflowName: string
  readonly queue?: string
  readonly executorId: string
} & (
  | { readonly type: 'enqueued' | 'started' | 'completed' | 'failed' }
  | { readonly type: 'recovered', readonly previousExecutorId: string }
  | { readonly type: 'stepCompleted', readonly stepName: string, readonly stepId: number,
      readonly durationMs: number, readonly attempt: number, readonly success: boolean }
)
export type LifecycleHook = (event: LifecycleEvent) => void | Promise<void>

export function notify(hook: LifecycleHook, event: LifecycleEvent) {
  // Drop the workflow context so observers cannot consume checkpoint IDs.
  setImmediate(() => { void runWithTopContext({}, async () => hook(event)).catch(() => {}) })
}

interface Observation {
  readonly hook?: LifecycleHook
  readonly tracer: Tracer | false
  readonly log?: Telemetry['log']
  readonly workflowName?: string
  readonly parent?: TraceContext
}

const observation = Context.Reference<Observation | undefined>('effect-dbos/Observation', {
  defaultValue: () => undefined,
})

export function withTelemetry<R>(services: Context.Context<R>, options?: Telemetry, hook?: LifecycleHook): Context.Context<R> {
  return options || hook ? Context.add(services, observation, {
    tracer: options ? options.tracer ?? trace.getTracer('effect-dbos') : false,
    log: options?.log, hook,
  }) : services
}

// A sink or span processor failure must not cause DBOS to retry a completed side effect.
function emit<A>(send: () => A): A | undefined {
  try {
    return send()
  } catch {
    return undefined
  }
}

/** Carry the OTel parent through Effect even without a global async context manager. */
export async function observe<R, A>(
  kind: TelemetryEvent['kind'],
  name: string,
  services: Context.Context<R>,
  run: (services: Context.Context<R>) => Promise<A>,
): Promise<A> {
  const settings = Context.get(services, observation)
  if (!settings) return run(services)

  const workflowId = DBOS.workflowID!
  const workflowName = settings.workflowName ?? name
  const stepId = kind === 'step' ? DBOS.stepID : undefined
  const parent = settings.parent ?? context.active()
  const { tracer } = settings
  const span = tracer ? emit(() => tracer.startSpan(`dbos.${kind} ${name}`, {
    attributes: {
      'dbos.workflow.id': workflowId,
      'dbos.workflow.name': workflowName,
      ...(kind === 'step' ? { 'dbos.step.name': name, 'dbos.step.id': stepId } : {}),
    },
  }, parent)) : undefined
  const sc = span && emit(() => span.spanContext())
  const active = span && sc && isSpanContextValid(sc) ? trace.setSpan(parent, span) : undefined
  const child = kind === 'workflow'
    ? Context.add(services, observation, { ...settings, workflowName, parent: active })
    : services
  const log = (status: TelemetryEvent['status']) => emit(() => settings.log?.({
    kind, workflowId, workflowName, status,
    ...(kind === 'step' ? { stepName: name, stepId } : {}),
    ...(active && sc ? { traceId: sc.traceId, spanId: sc.spanId } : {}),
  }))

  const info = settings.hook && { workflowId, workflowName, executorId: DBOS.executorID, queue: runningQueue(workflowId) }
  const start = info ? performance.now() : 0
  if (info && settings.hook && kind === 'workflow') notify(settings.hook, { ...info, type: 'started' })
  log('started')
  let succeeded = false
  try {
    const result = active && sc
      ? await context.with(active, () => run(Context.add(child, EffectTracer.ParentSpan, EffectTracer.externalSpan({
          traceId: sc.traceId,
          spanId: sc.spanId,
          sampled: (sc.traceFlags & TraceFlags.SAMPLED) !== 0,
        }))))
      : await run(child)
    succeeded = true
    return result
  } finally {
    const status = succeeded ? 'success' : 'error'
    if (info && settings.hook) notify(settings.hook, kind === 'workflow'
      ? { ...info, type: succeeded ? 'completed' : 'failed' }
      : { ...info, type: 'stepCompleted', stepName: name, stepId: stepId!, success: succeeded,
          durationMs: performance.now() - start, attempt: DBOS.stepStatus?.currentAttempt ?? 1 })
    log(status)
    if (span) {
      emit(() => span.setAttribute('dbos.status', status))
      emit(() => span.setStatus({ code: succeeded ? SpanStatusCode.OK : SpanStatusCode.ERROR }))
      emit(() => span.end())
    }
  }
}
