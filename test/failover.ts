import { execFileSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { createServer } from 'node:net'
import { setTimeout as delay } from 'node:timers/promises'
import { fleet } from './fleet.ts'

// Never stop an existing database. Own a temporary cluster on a free loopback port.
const port = await new Promise<number>((resolve, reject) => {
  const server = createServer().once('error', reject)
  server.listen(0, '127.0.0.1', () => {
    const address = server.address()
    if (address && typeof address !== 'string') server.close(() => resolve(address.port))
  })
})
const dir = mkdtempSync(`${process.cwd()}/.effect-dbos-`)
const data = `${dir}/pg`
const control = (...args: string[]) => execFileSync('pg_ctl', ['-D', data, '-w', ...args], { stdio: 'inherit' })
const start = () => control('start', '-l', `${dir}/pg.log`, '-o', `-h 127.0.0.1 -p ${port} -k ''`)
try {
  execFileSync('initdb', ['-D', data, '-U', 'postgres', '-A', 'trust', '--locale=C', '-E', 'UTF8'])
  start()
  try {
    await fleet(`postgres://postgres@127.0.0.1:${port}/postgres`, async offline => {
      control('stop', '-m', 'immediate')
      try {
        offline()
        await delay(3000)
      } finally { start() }
    })
  } finally { control('stop', '-m', 'fast') }
} finally { rmSync(dir, { recursive: true, force: true }) }
