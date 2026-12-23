import { DBOS, type GetWorkflowsInput } from '@dbos-inc/dbos-sdk'
import { Effect, type Schema } from 'effect'
import { attempt, RuntimeError } from './boundary.js'
import { Client } from './durable.js'
import { inScope } from './scope.js'
import { database, runWithAbortableDbRetries, withDbRetry } from './sdk.js'

function read<A>(operation: string, run: () => Promise<A>) {
  return Effect.gen(function* () {
    const client = yield* Client
    yield* client.ensureOpen
    if (yield* inScope(() => DBOS.isWithinWorkflow())) return yield* Effect.fail(new RuntimeError({ operation, cause: 'External readers only' }))
    return yield* attempt(operation, signal => runWithAbortableDbRetries(AbortSignal.any([signal, client.signal]), run))
  })
}

export type WorkflowFilter = Pick<GetWorkflowsInput, 'workflowName' | 'status' | 'queueName' | 'startTime' | 'endTime' |
  'applicationVersion' | 'executorId' | 'limit' | 'offset' | 'sortDesc'>

export function listWorkflows(filter: WorkflowFilter = {}) {
  return read('listWorkflows', async () => {
    const jobs = await DBOS.listWorkflows({ ...filter, loadInput: false, loadOutput: false })
    return jobs.map(job => ({ ...job, durationMs: (job.completedAt ?? Date.now()) - job.createdAt }))
  })
}

export function listWorkflowSteps(workflowId: string) {
  return read('listWorkflowSteps', async () => (await DBOS.listWorkflowSteps(workflowId) ?? []).map(step => ({
    stepId: step.functionID, name: step.name, childWorkflowId: step.childWorkflowID,
    startedAt: step.startedAtEpochMs, completedAt: step.completedAtEpochMs, failed: !!step.error,
    durationMs: step.completedAtEpochMs !== undefined && step.startedAtEpochMs !== undefined
      ? step.completedAtEpochMs - step.startedAtEpochMs : undefined,
  })))
}

export interface QueueDepth { queue: string, enqueued: number, pending: number }
export const queueDepth = read('queueDepth', () => withDbRetry(async () => {
  const { pool, schema, app } = database()
  const { rows } = await pool.query<QueueDepth>(`SELECT queue_name AS queue,
    count(*) FILTER (WHERE status = 'ENQUEUED')::integer AS enqueued,
    count(*) FILTER (WHERE status = 'PENDING')::integer AS pending
    FROM ${schema}.workflow_status WHERE queue_name IS NOT NULL AND status IN ('ENQUEUED','PENDING')
      AND (application_name = $1 OR application_name IS NULL) GROUP BY queue_name ORDER BY queue_name`, [app])
  return rows
}))

export interface ExecutorStatus {
  executorId: string
  applicationVersion: string
  node: string
  metadata: Record<string, Schema.Json> | null
  startedAt: Date
  lastSeen: Date
  alive: boolean
}
export const listExecutors = read('listExecutors', () => withDbRetry(async () => {
  const { pool, schema, app } = database()
  const table = `${schema}.effect_dbos_executors`
  if (!(await pool.query('SELECT to_regclass($1) AS name', [table])).rows[0].name) return []
  const { rows } = await pool.query<ExecutorStatus>(`SELECT executor_id AS "executorId",
    application_version AS "applicationVersion", node, metadata, started_at AS "startedAt", last_seen AS "lastSeen",
    last_seen + dead_after_ms * interval '1 millisecond' >= now() AS alive
    FROM ${table} WHERE application_name = $1 ORDER BY last_seen DESC`, [app])
  return rows
}))
