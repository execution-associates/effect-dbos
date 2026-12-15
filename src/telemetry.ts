import { DBOS } from '@dbos-inc/dbos-sdk'
import { context, isSpanContextValid, SpanStatusCode, trace, TraceFlags, type Context as TraceContext, type Tracer } from '@opentelemetry/api'
import { Context, Tracer as EffectTracer } from 'effect'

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

interface Observation {
  readonly tracer: Tracer | false
  readonly log?: Telemetry['log']
  readonly workflowName?: string
  readonly parent?: TraceContext
}

const observation = Context.Reference<Observation | undefined>('effect-dbos/Observation', {
  defaultValue: () => undefined,
})

export function withTelemetry<R>(services: Context.Context<R>, options?: Telemetry): Context.Context<R> {
  return options ? Context.add(services, observation, {
    tracer: options.tracer ?? trace.getTracer('effect-dbos'),
    log: options.log,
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
    log(status)
    if (span) {
      emit(() => span.setAttribute('dbos.status', status))
      emit(() => span.setStatus({ code: succeeded ? SpanStatusCode.OK : SpanStatusCode.ERROR }))
      emit(() => span.end())
    }
  }
}
