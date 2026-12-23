import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { appendFileSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { DBOS } from '@dbos-inc/dbos-sdk'
import { Effect, Option, Result, Schema } from 'effect'
import * as Durable from 'effect-dbos'
import { pglite } from 'effect-dbos/pglite'
import pg from 'pg'

const self = fileURLToPath(import.meta.url)
const url = process.env.EFFECT_DBOS_TEST_URL

// Every body sleeps for a random time, so each launch interleaves the branches differently.
async function worker(dir: string, mode: string, schema: string, killAt: number) {
  let bodies = 0
  /** A step whose answer is new on every execution. Once a branch has seen it, it may never change or run again. */
  const work = (label: string) => Effect.gen(function* () {
    const seen = join(dir, `seen-${label}`)
    const answer = yield* Durable.step('work', Effect.promise(async () => {
      if (existsSync(seen)) appendFileSync(join(dir, 'wrong'), `${label} ran again\n`)
      await delay(Math.random() * 12)
      if (++bodies === killAt) setTimeout(() => process.kill(process.pid, 'SIGKILL'), Math.random() * 6)
      return `${label}=${randomUUID()}`
    }), { success: Schema.String })
    if (!answer.startsWith(`${label}=`)) appendFileSync(join(dir, 'wrong'), `${label} got ${answer}\n`)
    if (existsSync(seen)) {
      if (readFileSync(seen, 'utf8') !== answer) appendFileSync(join(dir, 'wrong'), `${label} changed\n`)
    } else writeFileSync(seen, answer)
    return answer
  })
  const chain = (label: string, count = 3) => Effect.gen(function* () {
    let last = ''
    for (let i = 0; i < count; i++) last = yield* work(`${label}.${i}`)
    return last
  })
  const child = Durable.workflow('child', {
    input: Schema.String, success: Schema.String, execute: label => chain(label, 2),
  })
  const mixed = Durable.workflow('mixed', {
    input: Schema.Void, success: Schema.Array(Schema.String),
    execute: () => Effect.gen(function* () {
      const id = yield* Durable.workflowId
      const [a, nested, slept, message, called] = yield* Durable.all([
        chain('a', 4),
        Effect.gen(function* () {
          yield* work('n.before')
          const inner = yield* Durable.forEach([0, 1, 2], i => chain(`n.${i}`), { concurrency: 2 })
          yield* work('n.after')
          return inner.length
        }),
        Effect.gen(function* () {
          const t = yield* Durable.now
          yield* Durable.sleep('20 millis')
          yield* work('s')
          return t
        }),
        Effect.gen(function* () {
          const got = yield* Durable.receive(Schema.String, { topic: 'm', timeout: '20 seconds' })
          yield* work('m')
          return Option.getOrThrow(got)
        }),
        Effect.gen(function* () {
          yield* work('c.before')
          return yield* Durable.child(child, 'c', { id: `${id}-child` })
        }),
        Effect.gen(function* () {
          yield* Durable.setEvent('e', Schema.String, 'set')
          yield* Durable.writeStream('w', Schema.Number, 1)
          yield* work('e')
          yield* Durable.closeStream('w')
        }),
      ])
      assert.equal(typeof slept, 'number')
      const tail = yield* work('tail')
      return [a, String(nested), message, called, tail]
    }),
  })
  // What a script would do without Durable.all.
  const naive = Durable.workflow('naive', {
    input: Schema.Void, success: Schema.Void,
    execute: () => Effect.asVoid(Effect.all([chain('x', 5), chain('y', 5), chain('z', 5)], { concurrency: 'unbounded' })),
  })

  const settled: string[] = []
  const failing = Durable.workflow('failing', {
    input: Schema.Void, success: Schema.Void, error: Schema.String,
    execute: () => Effect.asVoid(Durable.forEach([30, 1, 15], (ms, i) => Durable.step('fail', Effect.gen(function* () {
      yield* Effect.sleep(ms)
      settled.push(String(i))
      if (i) return yield* Effect.fail(`branch ${i}`)
    }), { success: Schema.Void, error: Schema.String }))),
  })
  let running = 0, most = 0
  const bounded = Durable.workflow('bounded', {
    input: Schema.Void, success: Schema.Array(Schema.Number),
    execute: () => Durable.forEach([1, 2, 3, 4, 5, 6], n => Durable.step('n', Effect.promise(async () => {
      most = Math.max(most, ++running)
      // Wait for a neighbour: on PGlite's one connection, short bodies would never overlap by chance.
      for (let i = 0; i < 100 && running < 2; i++) await delay(10)
      await delay(20)
      running--
      return n
    }), { success: Schema.Number }), { concurrency: 2 }),
  })
  const full = Durable.workflow('full', {
    input: Schema.Number, success: Schema.Void,
    execute: n => Effect.asVoid(Durable.all([Effect.gen(function* () {
      for (let i = 0; i < n; i++) yield* Durable.uuid
    })], { stepsPerBranch: 3 })),
  })
  let width = 2
  const reshaped = Durable.workflow('reshaped', {
    input: Schema.Void, success: Schema.Void,
    execute: () => Effect.gen(function* () {
      yield* Durable.forEach(Array.from({ length: width }), () => Durable.uuid)
      yield* Durable.step('last', Effect.void, { success: Schema.Void })
    }),
  })
  const blocked = Durable.workflow('blocked', {
    input: Schema.Void, success: Schema.Void, error: Schema.String,
    execute: () => Effect.asVoid(Durable.all([
      Durable.step('no', Effect.fail('domain'), { success: Schema.Void, error: Schema.String }),
      Durable.sleep('1 minute'),
    ])),
  })

  const redone: string[] = []
  const rework = Durable.workflow('rework', {
    input: Schema.Void, success: Schema.Array(Schema.String),
    execute: () => Durable.forEach(['a', 'b', 'c'], label => Effect.gen(function* () {
      for (const i of [1, 2]) {
        yield* Durable.step(`${label}${i}`, Effect.sync(() => { redone.push(`${label}${i}`) }), { success: Schema.Void })
      }
      return label
    })),
  })

  const cases = Effect.gen(function* () {
    const again = yield* rework.start(undefined)
    yield* again.result
    const cut = (yield* Durable.listWorkflowSteps(again.id)).find(step => step.name === 'b2')!
    redone.length = 0
    yield* Effect.promise(() => DBOS.rewindWorkflow(again.id, { startStep: cut.stepId }))
    assert.deepEqual(yield* again.result, ['a', 'b', 'c'])
    assert.deepEqual(redone.sort(), ['b2', 'c1', 'c2'], 'branches before the step are kept, those after it rerun')
    const failed = yield* Effect.result((yield* failing.start(undefined)).result)
    assert(Result.isFailure(failed) && failed.failure === 'branch 1', 'first failure by position')
    assert.deepEqual(settled.sort(), ['0', '1', '2'], 'every branch ran to its end')
    assert.deepEqual(yield* (yield* bounded.start(undefined)).result, [1, 2, 3, 4, 5, 6])
    assert.equal(most, 2)
    yield* (yield* full.start(3)).result
    const over = yield* Effect.result((yield* full.start(4)).result)
    assert(Result.isFailure(over) && /used all 3/.test(String(over.failure)), String(over))
    const job = yield* reshaped.start(undefined)
    yield* job.result
    const last = (yield* Durable.listWorkflowSteps(job.id)).find(step => step.name === 'last')!
    width = 3
    yield* Effect.promise(() => DBOS.rewindWorkflow(job.id, { startStep: last.stepId }))
    const moved = yield* Effect.result(job.result)
    assert(Result.isFailure(moved) && moved.failure._tag === 'ReplayError', String(moved))
    const stopped = yield* blocked.start(undefined)
    yield* Effect.sleep('200 millis')
    yield* stopped.cancel
    const outcome = yield* Effect.result(stopped.result)
    assert(Result.isFailure(outcome) && typeof outcome.failure !== 'string' && outcome.failure._tag === 'WorkflowCancelled')
    yield* Effect.sleep('300 millis')
    assert.equal((yield* stopped.status).status, 'CANCELLED')
  })
  const workflows = [mixed, child, naive, failing, bounded, full, reshaped, blocked, rework]
  const live = url
    ? Durable.layer({ name: 'parallel', applicationVersion: '1', executorID: 'one', systemDatabaseUrl: url,
        systemDatabaseSchemaName: schema }, workflows, { shutdownTimeout: 50 })
    : pglite({ dataDir: join(dir, 'db'), name: 'parallel', applicationVersion: '1' }, workflows, { shutdownTimeout: 50 })
  await Effect.runPromise(Effect.provide(Effect.gen(function* () {
    if (mode === 'cases') return yield* cases
    if (mode === 'naive') return yield* (yield* naive.start(undefined, { id: 'run' })).result
    const handle = yield* mixed.start(undefined, { id: 'run' })
    yield* Durable.send('run', Schema.String, 'hello', { topic: 'm', idempotencyKey: 'once' })
    const value = yield* handle.result
    assert.deepEqual(value.map(item => item.split('=')[0]), ['a.3', '3', 'hello', 'c.1', 'tail'])
  }), live))
  console.log('Verified')
  process.exit(0)
}

/** Kill a run after its first, second, ... body in each new process until it ends. */
async function scenario(mode: 'mixed' | 'naive', first: number) {
  const schema = `ed_${randomUUID().replaceAll('-', '')}`
  const dir = mkdtempSync(join(process.cwd(), '.effect-dbos-'))
  const sockets = mkdtempSync(join(tmpdir(), 'ed-'))
  const wrong = () => existsSync(join(dir, 'wrong')) ? readFileSync(join(dir, 'wrong'), 'utf8') : ''
  let kills = 0
  try {
    for (;;) {
      const { log, signal, code } = await launch(dir, mode, schema, first + kills % 4, sockets)
      if (mode === 'naive' && (wrong() || code)) return { kills, wrong: wrong() || log }
      assert.equal(wrong(), '', `${mode}: after ${kills} kills`)
      if (signal === 'SIGKILL') { kills++; continue }
      assert.equal(code, 0, log)
      return { kills, wrong: '' }
    }
  } finally { await clean(schema, dir, sockets) }
}
async function launch(dir: string, mode: string, schema: string, killAt: number, sockets: string) {
  const child = spawn(process.execPath, [self, 'worker', dir, mode, schema, String(killAt)],
    { env: { ...process.env, TMPDIR: sockets }, stdio: ['ignore', 'pipe', 'pipe'] })
  let log = ''
  child.stdout.on('data', chunk => { log += chunk })
  child.stderr.on('data', chunk => { log += chunk })
  const timer = setTimeout(() => child.kill('SIGTERM'), 60_000)
  const [code, signal] = await once(child, 'close')
  clearTimeout(timer)
  return { code, signal, log }
}
async function clean(schema: string, dir: string, sockets: string) {
  rmSync(dir, { recursive: true, force: true })
  rmSync(sockets, { recursive: true, force: true })
  if (!url) return
  const admin = new pg.Client({ connectionString: url })
  await admin.connect()
  await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`)
  await admin.end()
}

export async function parallel() {
  const cases = async () => {
    const schema = `ed_${randomUUID().replaceAll('-', '')}`
    const dir = mkdtempSync(join(process.cwd(), '.effect-dbos-'))
    const sockets = mkdtempSync(join(tmpdir(), 'ed-'))
    try {
      const { code, signal, log } = await launch(dir, 'cases', schema, 0, sockets)
      assert.equal(code, 0, `${signal}: ${log}`)
    } finally { await clean(schema, dir, sockets) }
  }
  const mixed = () => Promise.all([1, 2, 3, 5].map(first => scenario('mixed', first)))
  const plain = () => Promise.all([3, 5, 7].map(first => scenario('naive', first)))
  // Each PGlite worker holds a whole database in memory, so take turns there.
  const [runs, naive] = url
    ? await Promise.all([mixed(), plain(), cases()])
    : [await mixed(), (await Promise.all([plain(), cases()]))[0]]
  assert(naive.some(run => run.wrong), 'Plain Effect.all was expected to break replay')
  console.log(`Verified parallel branches through ${runs.reduce((sum, run) => sum + run.kills, 0)} kills. Plain Effect.all: ${
    naive.map(run => run.wrong.trim().split('\n')[0].slice(0, 160) || 'lucky').join(' | ')}`)
}

if (process.argv[2] === 'worker') await worker(process.argv[3], process.argv[4], process.argv[5], Number(process.argv[6]))
else if (process.argv[1] === self) await parallel()
