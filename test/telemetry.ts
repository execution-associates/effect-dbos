import assert from 'node:assert/strict'
import { SpanStatusCode } from '@opentelemetry/api'
import { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor } from '@opentelemetry/sdk-trace-base'
import { Effect, Result, Schema } from 'effect'
import { step, workflow, type Telemetry, type TelemetryEvent } from 'effect-dbos'

const exporter = new InMemorySpanExporter()
const provider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] })
const logs: TelemetryEvent[] = []
export const telemetryOptions: Telemetry = {
  tracer: provider.getTracer('integration'),
  log(event) {
    if (event.workflowName !== 'telemetry-test') return
    logs.push(event)
    if (event.status === 'success') throw new Error('log destination unavailable')
  },
}

const parents = new Map<string, string>()
const observed = workflow('telemetry-test', {
  input: Schema.String, success: Schema.String, error: Schema.String,
  execute: input => Effect.gen(function* () {
    parents.set('workflow', (yield* Effect.orDie(Effect.currentParentSpan)).spanId)
    return yield* step('telemetry-operation', Effect.gen(function* () {
      parents.set('step', (yield* Effect.orDie(Effect.currentParentSpan)).spanId)
      if (input === 'private-input-reject') return yield* Effect.fail('private-error')
      return 'private-result'
    }), { success: Schema.String, error: Schema.String })
  }),
})
export const telemetryWorkflows = [observed] as const

export function telemetry() {
  return Effect.gen(function* () {
    for (const status of ['success', 'error'] as const) {
      const id = `telemetry-${status}`
      const success = status === 'success'
      const handle = yield* observed.start(success ? 'private-input' : 'private-input-reject', { id })
      const result = yield* Effect.result(handle.result)
      if (success) {
        assert(Result.isSuccess(result))
        assert.equal(result.success, 'private-result')
      } else {
        assert(Result.isFailure(result))
        assert.equal(result.failure, 'private-error')
      }
      yield* Effect.promise(() => provider.forceFlush())
      const events = logs.filter(e => e.workflowId === id)
      const spans = exporter.getFinishedSpans().filter(s => s.attributes['dbos.workflow.id'] === id)
      assert.deepEqual(events.map(e => [e.kind, e.status]), [
        ['workflow', 'started'], ['step', 'started'], ['step', status], ['workflow', status],
      ])
      assert.equal(spans.length, 2)
      const [operation, execution] = spans
      assert.equal(operation.attributes['dbos.step.name'], 'telemetry-operation')
      assert.equal(typeof events[1].stepId, 'number')
      assert.equal(operation.attributes['dbos.step.id'], events[1].stepId)
      assert.equal(operation.parentSpanContext?.spanId, execution.spanContext().spanId)
      for (const event of events) {
        const span = event.kind === 'workflow' ? execution : operation
        assert.equal(event.spanId, span.spanContext().spanId)
        assert.equal(event.spanId, parents.get(event.kind))
        assert.equal(event.traceId, execution.spanContext().traceId)
        assert.equal(span.spanContext().traceId, event.traceId)
        assert.equal(span.status.code, success ? SpanStatusCode.OK : SpanStatusCode.ERROR)
      }
      assert.doesNotMatch(JSON.stringify([events, spans.map(s => [s.name, s.attributes, s.events, s.status])]), /private-/)
    }
  })
}
