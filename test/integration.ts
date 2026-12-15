import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import pg from 'pg'

const worker = fileURLToPath(new URL('./worker.ts', import.meta.url))
const features = fileURLToPath(new URL('./features.ts', import.meta.url))

export async function integration(mode: 'test' | 'benchmark' = 'test') {
  const url = process.env.EFFECT_DBOS_TEST_URL
  const schema = `ed_${randomUUID().replaceAll('-', '')}`
  const dir = mkdtempSync(join(process.cwd(), '.effect-dbos-'))
  // Keep the database off tmpfs, but use short socket paths and reap killed workers' sockets.
  const sockets = mkdtempSync(join(tmpdir(), 'ed-'))
  const history = (name = 'effects') => readFileSync(join(dir, name), 'utf8')
  const admin = url ? new pg.Client({ connectionString: url, connectionTimeoutMillis: 10_000 }) : undefined

  async function run(phase: string) {
    const kill = phase === 'interrupt' || phase === 'before'
    const script = phase === 'features' ? features : worker
    const child = spawn(process.execPath, [script, dir, phase, schema, String(Date.now())], {
      env: { ...process.env, TMPDIR: sockets }, stdio: ['ignore', 'pipe', 'pipe'],
    })
    let log = ''
    child.stdout.setEncoding('utf8').on('data', chunk => { log += chunk })
    child.stderr.setEncoding('utf8').on('data', chunk => { log += chunk })
    let timedOut = false
    const timeout = setTimeout(() => { timedOut = true; child.kill('SIGKILL') }, 120_000)
    try {
      const [code, signal] = await once(child, 'close')
      const detail = `${phase}: code=${code} signal=${signal}\n${log}`
      assert(!timedOut, `Timeout: ${detail}`)
      if (kill) assert.equal(signal, 'SIGKILL', detail)
      else {
        assert.equal(code, 0, detail)
        assert(log.includes(`Verified ${phase}`), detail)
        if (phase === 'benchmark') console.log(history('metrics'))
      }
    } finally {
      clearTimeout(timeout)
    }
  }

  try {
    await admin?.connect()
    await admin?.query(`CREATE SCHEMA "${schema}"`)
    try {
      await run('interrupt')
      assert.equal(history(), 'first\nreject\n')
      if (mode === 'benchmark') return await run('benchmark')
      await run('recover')
      assert.equal(history(), 'first\nreject\nsecond\nreject\n')
      await run('replay')
      assert.equal(history(), 'first\nreject\nsecond\nreject\n')
      await run('before')
      const key = history('attempts').trim()
      assert(key)
      const receipts = readdirSync(dir).filter(name => name.startsWith('receipt-'))
      assert.equal(receipts.length, 1)
      const [receipt] = receipts
      assert.equal(history(receipt), key)
      await run('after')
      assert.equal(history('attempts'), `${key}\n${key}\n`)
      assert.deepEqual(readdirSync(dir).filter(name => name.startsWith('receipt-')), receipts)
      assert.equal(history(receipt), key)
      if (admin) {
        const results = await Promise.allSettled([run('left'), run('right')])
        for (const result of results) if (result.status === 'rejected') throw result.reason
      } else await run('both')
      assert.equal(history('contended'), 'once\n')
      await run('lifecycle')
      await run('features')
      console.log(`Verified recovery, faults, contention, lifecycle and features (${admin ? 'PostgreSQL' : 'PGlite'})`)
    } finally {
      await admin?.query(`DROP SCHEMA "${schema}" CASCADE`)
    }
  } finally {
    rmSync(sockets, { recursive: true, force: true })
    rmSync(dir, { recursive: true, force: true })
    await admin?.end()
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) await integration()
