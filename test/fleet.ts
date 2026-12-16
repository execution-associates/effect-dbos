import assert from 'node:assert/strict'
import { spawn, type ChildProcess } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import pg from 'pg'

export async function fleet(url: string, restart?: (offline: () => void) => Promise<void>) {
  const schema = `ed_${randomUUID().replaceAll('-', '')}`
  const dir = mkdtempSync(`${process.cwd()}/.effect-dbos-`)
  const pool = new pg.Pool({ connectionString: url, connectionTimeoutMillis: 3000 })
  pool.on('error', () => {}) // Idle connections close on restart.
  const workers = new Map<string, ChildProcess>()
  const lines = (file: string) => existsSync(`${dir}/${file}`)
    ? readFileSync(`${dir}/${file}`, 'utf8').trim().split('\n').filter(Boolean) : []
  const signal = (file: string) => writeFileSync(`${dir}/${file}`, 'go')
  const ticks = () => lines('ticks').map(line => Number(line.split(' ')[0])).sort((a, b) => a - b)
  let log = ''
  async function until(label: string, check: () => boolean | Promise<boolean>, timeout = 20_000) {
    const start = Date.now()
    while (!await check()) {
      for (const [id, worker] of workers) assert(worker.exitCode === null && !worker.signalCode, `${id} exited\n${log}`)
      assert(Date.now() - start < timeout, `Timeout waiting for ${label}\n${log}`)
      await delay(25)
    }
  }
  async function launch(id: string) {
    const worker = spawn(process.execPath, [fileURLToPath(new URL('./fleet-worker.ts', import.meta.url)), dir, schema, id], {
      env: { ...process.env, EFFECT_DBOS_TEST_URL: url }, stdio: ['ignore', 'pipe', 'pipe'],
    })
    workers.set(id, worker)
    for (const stream of [worker.stdout, worker.stderr]) stream.on('data', chunk => { log = (log + chunk).slice(-5000) })
    await until(`worker ${id}`, () => !!lines(`ready-${id}`).length)
  }
  async function kill(id: string) {
    const worker = workers.get(id)!
    workers.delete(id)
    const exit = once(worker, 'exit')
    worker.kill('SIGKILL')
    assert.equal((await exit)[1], 'SIGKILL')
  }
  const status = `"${schema}".workflow_status`
  async function completed(pattern: string) {
    return (await pool.query(`SELECT * FROM ${status} WHERE status = 'SUCCESS' AND workflow_uuid LIKE $1`, [pattern])).rows
  }
  try {
    await pool.query(`CREATE SCHEMA "${schema}"`)
    await launch('a')
    await until('first scheduled execution on the leader', () => ticks().length > 0)
    await Promise.all([launch('b'), launch('c')])
    const before = ticks().length
    signal('go')
    await until('three workers and backlog', () => lines('submitted').length > 0 && ticks().length >= before + 3 &&
      [0, 1, 2].every(i => lines(`second-block-q${i}`).length === 1))
    const lease = `"${schema}".effect_dbos_leases`
    const leader = async (): Promise<string> => (await pool.query(`SELECT executor_id FROM ${lease}`)).rows[0].executor_id
    const victim = await leader()
    await until('scheduled tick executed by the leader', () => lines('ticks').some(line => line.endsWith(` ${victim}`)))
    // Kill between ticks, after the last scheduled step commits.
    await until('committed ticks', async () => (await pool.query(`SELECT 1 FROM ${status}
      WHERE name = 'clock' AND status = 'SUCCESS'`)).rowCount === ticks().length)
    const queued = [0, 1, 2].find(i => lines(`second-block-q${i}`)[0] === victim)
    assert(queued !== undefined && lines(`second-block-${victim}`).length === 1)
    // Model an old deployment with the same executor ID but an incompatible history.
    assert.equal((await pool.query(`UPDATE ${status} SET application_version = 'v0'
      WHERE workflow_uuid = $1 AND status = 'PENDING'`, [`other-${victim}`])).rowCount, 1)
    assert.equal(await leader(), victim)
    const killed = Date.now()
    await kill(victim)
    signal('release')
    await until('direct and queued takeover', async () => (await completed('block-%')).length === 6, 7000)
    console.log(`SIGKILL ${victim} to six completed workflows: ${Date.now() - killed}ms (deadAfter 2000ms)`)
    for (const key of [`block-${victim}`, `block-q${queued}`]) {
      assert.deepEqual(lines(`first-${key}`), [victim])
      const attempts = lines(`second-${key}`)
      assert.equal(attempts.length, 2)
      assert(workers.has(attempts[1]))
      assert(lines('recovered').includes(key))
    }
    assert.equal((await pool.query(`SELECT status FROM ${status} WHERE workflow_uuid = $1`, [`other-${victim}`])).rows[0].status, 'PENDING')
    assert(workers.has(await leader()))
    signal('inspect')
    await until('liveness', () => [...workers.keys()].every(id => lines(`checked-${id}`).length > 0))
    await until('backlog and schedules', async () => (await completed('tail-%')).length === 9 && ticks().at(-1)! > killed + 2000)
    assert.equal(new Set((await completed('tail-%')).map(row => row.executor_id)).size, 2)
    const timeline = ticks()
    for (let i = 1; i < timeline.length; i++) assert.equal(timeline[i] - timeline[i - 1], 1000)
    console.log(`Verified ${timeline.length} consecutive unique ticks across worker death`)
    for (const prefix of ['limit', 'host']) {
      await until(prefix, async () => (await completed(`${prefix}-%`)).length === 8)
      const rows = await completed(`${prefix}-%`)
      assert(new Set(rows.map(row => row.executor_id)).size >= 2)
      for (const key of new Set(rows.map(row => row.queue_partition_key))) {
        const jobs = rows.filter(row => row.queue_partition_key === key).sort((a, b) => a.started_at_epoch_ms - b.started_at_epoch_ms)
        const rate = prefix === 'limit' ? 3 : 1
        for (const [i, job] of jobs.entries()) {
          const start = Number(job.started_at_epoch_ms)
          assert(jobs.slice(0, i).filter(other => Number(other.completed_at) > start).length < (rate === 3 ? 2 : 1))
          if (i >= rate) assert(start - Number(jobs[i - rate].started_at_epoch_ms) >= 1000)
        }
      }
    }
    console.log('Verified global and per-partition concurrency and rate limits')
    if (restart) {
      const [id] = workers.keys()
      signal(`outage-${id}`)
      await until('outage workflow', () => existsSync(`${dir}/outage-ready`) && !!lines('second-outage').length)
      const start = Date.now()
      await restart(() => signal('offline'))
      const back = Date.now()
      await until('post-restart progress', async () => lines('outage-complete').length > 0 && ticks().at(-1)! > back &&
        (await completed('offline-%')).length === 12 && (await pool.query(`SELECT executor_id FROM "${schema}".effect_dbos_executors
          WHERE last_seen > to_timestamp($1)`, [back / 1000])).rowCount === 2, 60_000)
      assert.deepEqual(lines('first-outage'), [id])
      console.log(`Postgres down ${back - start}ms, workflow, queue, schedule and heartbeats verified ${Date.now() - back}ms after restart`)
    }
  } finally {
    await Promise.all([...workers.keys()].map(id => {
      const worker = workers.get(id)!
      if (worker.exitCode === null && !worker.signalCode) return kill(id)
    }))
    rmSync(dir, { recursive: true, force: true })
    try { await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`) } finally { await pool.end() }
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const url = process.env.EFFECT_DBOS_TEST_URL
  assert(url, 'Set EFFECT_DBOS_TEST_URL to a disposable PostgreSQL database')
  await fleet(url)
}
