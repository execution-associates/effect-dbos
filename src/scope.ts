import { Context, Effect } from 'effect'
import { getCurrentContextStore, runWithTopContext } from './sdk.js'

export type Store = NonNullable<ReturnType<typeof getCurrentContextStore>>

/**
 * The DBOS context of the workflow, branch or step this Effect belongs to. A
 * fiber can resume in the async context of whatever woke it, such as another
 * branch, so the ambient context cannot say whose checkpoint comes next.
 */
const Scope = Context.Reference<Store | undefined>('effect-dbos/Scope', { defaultValue: () => undefined })

export function withScope<R>(context: Context.Context<R>, store = getCurrentContextStore()): Context.Context<R> {
  return Context.add(context, Scope, store)
}

/** Run a DBOS call where it belongs. It takes its checkpoint ID before the first await. */
export const enter = <A>(run: () => Promise<A>, store: Store | undefined): Promise<A> =>
  store ? runWithTopContext(store, run) : run()

export const scope = Effect.contextWith((context: Context.Context<never>) => Effect.succeed(Context.get(context, Scope)))

/** Read synchronous DBOS state in the calling Effect's own context. */
export const inScope = <A>(read: () => A): Effect.Effect<A> => Effect.map(scope, store => {
  if (!store) return read()
  let value!: A
  void runWithTopContext(store, async () => { value = read() })
  return value
})
