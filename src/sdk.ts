import { getExecutor } from '@dbos-inc/dbos-sdk/internal/dbos'
export { getCurrentContextStore, runWithAbortableDbRetries, runWithTopContext } from '@dbos-inc/dbos-sdk/internal/context'
export { withDbRetry } from '@dbos-inc/dbos-sdk/internal/system_database'

// Both pinned peers expose the executor on this SDK subpath. Keep access to
// its system database and version-specific recovery signature here.
export function database() {
  const executor = getExecutor()
  const { pool, schemaName } = executor.systemDatabase
  return { pool, connect: () => executor.systemDatabase.connect(),
    schema: `"${schemaName.replaceAll('"', '""')}"`, app: executor.appName }
}

export function runningQueue(id: string) {
  return getExecutor().systemDatabase.runningWorkflowMap.get(id)?.at(-1)?.queueName
}

export async function recover(ids: string[], version: string) {
  // 5.3 uses the running version. 5.7 defaults to ALL versions if omitted.
  const executor: { recoverPendingWorkflows(ids: string[], version?: string):
    Promise<Array<{ workflowID: string }>> } = getExecutor()
  return executor.recoverPendingWorkflows(ids, version)
}
