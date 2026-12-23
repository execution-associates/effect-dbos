import { hostname } from 'node:os'
import { DBOS, type DBOSConfig } from '@dbos-inc/dbos-sdk'
import { Duration, type Schema } from 'effect'
import { database, recover } from './sdk.js'
import { notify, type LifecycleHook } from './telemetry.js'

export interface FleetOptions {
  readonly heartbeat?: Duration.Input
  readonly deadAfter?: Duration.Input
  readonly node?: string
  readonly metadata?: Readonly<Record<string, Schema.Json>>
}

async function migrate(schema: string) {
  const client = await database().connect()
  try {
    // Serialize concurrent first launches (CREATE IF NOT EXISTS can race).
    await client.query('BEGIN')
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [`${schema}.effect_dbos_executors`])
    await client.query(`CREATE TABLE IF NOT EXISTS ${schema}.effect_dbos_executors (
      application_name text NOT NULL, application_version text NOT NULL, executor_id text NOT NULL,
      node text NOT NULL, metadata jsonb, started_at timestamptz NOT NULL DEFAULT now(),
      last_seen timestamptz NOT NULL DEFAULT now(), dead_after_ms bigint NOT NULL,
      PRIMARY KEY (application_name, application_version, executor_id))`)
    await client.query(`CREATE TABLE IF NOT EXISTS ${schema}.effect_dbos_leases (
      application_name text NOT NULL, application_version text NOT NULL,
      executor_id text NOT NULL, expires_at timestamptz NOT NULL,
      PRIMARY KEY (application_name, application_version))`)
    await client.query('COMMIT')
  } catch (error) {
    client.release(true)
    throw error
  }
  client.release()
}

export function registerFleet(config: DBOSConfig, options: FleetOptions, hook?: LifecycleHook) {
  const heartbeat = Math.ceil(Duration.toMillis(options.heartbeat ?? '5 seconds'))
  const deadAfter = Math.ceil(Duration.toMillis(options.deadAfter ?? '30 seconds'))
  if (!config.executorID?.trim() || !config.applicationVersion?.trim() || !config.name?.trim()) {
    throw new Error('Fleet recovery requires name, executorID and applicationVersion')
  }
  if (!(heartbeat > 0 && heartbeat <= 2_147_483_647 && deadAfter >= 2 * heartbeat && Number.isSafeInteger(deadAfter))) {
    throw new RangeError('Expected a positive heartbeat and deadAfter of at least two heartbeats')
  }
  let timer: ReturnType<typeof setTimeout> | undefined
  let pending: Promise<void> | undefined
  let sweep: Promise<void> | undefined
  let stopped = false
  DBOS.registerLifecycleCallback({
    async initialize() {
      const { pool, schema, app } = database()
      const version = DBOS.applicationVersion
      const executor = DBOS.executorID
      const identity = [app, version, executor]
      if (config.runMigrations !== false) await migrate(schema)
      const details = [...identity, options.node ?? hostname(), options.metadata, deadAfter]
      const beat = (starting: boolean) => pool.query(`WITH beat AS (
        INSERT INTO ${schema}.effect_dbos_executors
          (application_name, application_version, executor_id, node, metadata, dead_after_ms)
          VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (application_name, application_version, executor_id)
          DO UPDATE SET last_seen = now() ${starting ? `, started_at = now(), node = excluded.node,
            metadata = excluded.metadata, dead_after_ms = excluded.dead_after_ms` : ''}
          RETURNING executor_id)
        INSERT INTO ${schema}.effect_dbos_leases AS lease
        SELECT $1,$2,executor_id,now() + $6::bigint * interval '1 millisecond' FROM beat
        ON CONFLICT (application_name, application_version) DO UPDATE
        SET executor_id = excluded.executor_id, expires_at = excluded.expires_at
        WHERE lease.executor_id = $3 OR lease.expires_at <= now() RETURNING executor_id`, details)
      await beat(true)

      async function recoverStale() {
        const { rows } = await pool.query<{ executor_id: string, workflow_uuid: string, name: string, queue_name: string | null }>(`
          SELECT w.executor_id, w.workflow_uuid, w.name, w.queue_name
          FROM ${schema}.workflow_status w JOIN ${schema}.effect_dbos_executors e
            ON e.executor_id = w.executor_id AND e.application_version = w.application_version
          WHERE e.application_name = $1 AND (w.application_name = $1 OR w.application_name IS NULL)
            AND e.application_version = $2 AND w.status = 'PENDING' AND e.executor_id <> $3
            AND e.last_seen + e.dead_after_ms * interval '1 millisecond' < now()`, identity)
        if (!rows.length || stopped) return
        const handles = await recover([...new Set(rows.map(row => row.executor_id))], version)
        if (!hook) return
        const jobs = new Map(rows.map(row => [row.workflow_uuid, row]))
        for (const { workflowID } of handles) {
          const job = jobs.get(workflowID)
          if (job) notify(hook, { type: 'recovered', workflowId: workflowID, workflowName: job.name,
            queue: job.queue_name ?? undefined, executorId: executor, previousExecutorId: job.executor_id })
        }
      }
      let lastBeat = performance.now()
      async function tick() {
        const leader = await beat(false)
        const elapsed = performance.now() - lastBeat
        lastBeat = performance.now()
        // Give peers a heartbeat to reconnect after a shared outage. Keep
        // renewing while the SDK works through a large recovery batch.
        if (!leader.rowCount || stopped || sweep || elapsed >= deadAfter) return
        sweep = recoverStale().catch(() => { DBOS.logger.warn('Fleet recovery failed, retrying') })
          .finally(() => { sweep = undefined })
      }
      function schedule() {
        if (!stopped) timer = setTimeout(() => {
          pending = tick().catch(() => { DBOS.logger.warn('Fleet heartbeat failed, retrying') }).then(schedule)
        }, heartbeat)
      }
      schedule()
    },
    async destroy() {
      stopped = true
      clearTimeout(timer)
      await pending
      await sweep
    },
  })
}
