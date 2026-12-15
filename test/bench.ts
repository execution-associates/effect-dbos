import assert from 'node:assert/strict'
import { writeFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { Effect, Schema } from 'effect'
import * as Durable from 'effect-dbos'
import { integration } from './integration.ts'

export const sample = Durable.workflow('benchmark', {
  input: Schema.Number, success: Schema.Number,
  execute: n => Durable.step('double', Effect.succeed(n * 2), { success: Schema.Number }),
})

export function benchmark(dir: string, recoveryMs: number) {
  return Effect.gen(function* () {
    const count = 40
    const concurrency = 4
    const warmup = yield* sample.start(0)
    assert.equal(yield* warmup.result, 0)
    const initial = process.memoryUsage()
    let peakRss = initial.rss
    let peakHeap = initial.heapUsed
    const start = performance.now()
    yield* Effect.forEach(Array.from({ length: count }, (_, i) => i + 1), n => Effect.gen(function* () {
      const handle = yield* sample.start(n)
      assert.equal(yield* handle.result, n * 2)
      const memory = process.memoryUsage()
      peakRss = Math.max(peakRss, memory.rss)
      peakHeap = Math.max(peakHeap, memory.heapUsed)
    }), { concurrency, discard: true })
    const elapsedMs = performance.now() - start
    writeFileSync(`${dir}/metrics`, JSON.stringify({
      runtime: process.versions.bun ? `bun ${process.versions.bun}` : `node ${process.version}`,
      backend: process.env.EFFECT_DBOS_TEST_URL ? 'PostgreSQL' : 'PGlite',
      count, concurrency, stepsPerWorkflow: 1, coldRecoveryMs: recoveryMs,
      elapsedMs: Math.round(elapsedMs), workflowsPerSecond: Number((count * 1000 / elapsedMs).toFixed(2)),
      baselineRssBytes: initial.rss, sampledPeakRssBytes: peakRss, sampledPeakHeapBytes: peakHeap,
    }))
  })
}

if (process.argv[1] === fileURLToPath(import.meta.url)) await integration('benchmark')
