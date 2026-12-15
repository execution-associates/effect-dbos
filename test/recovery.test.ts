import { expect, test } from 'bun:test'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

test('SIGKILL, automatic recovery, then duplicate submission and typed error retrieval', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'ed-'))
  const history = () => readFileSync(join(dir, 'effects'), 'utf8')
  async function run(phase: string) {
    const child = Bun.spawn([process.execPath, join(import.meta.dir, 'worker.ts'), dir, phase], {
      env: { ...process.env, TMPDIR: dir }, stdout: 'pipe', stderr: 'pipe', timeout: 120_000,
    })
    const [code, stdout, stderr] = await Promise.all([
      child.exited, new Response(child.stdout).text(), new Response(child.stderr).text(),
    ])
    const log = `${phase}\n${stdout}\n${stderr}`
    if (phase === 'interrupt') expect(child.signalCode, log).toBe('SIGKILL')
    else {
      expect(code, log).toBe(0)
      expect(stdout, log).toContain(`Verified ${phase}`)
    }
  }
  try {
    await run('interrupt')
    expect(history()).toBe('first\nreject\n')
    await run('recover')
    expect(history()).toBe('first\nreject\nsecond\nreject\n')
    await run('replay')
    expect(history()).toBe('first\nreject\nsecond\nreject\n')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
}, 370_000)
