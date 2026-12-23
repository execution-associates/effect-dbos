import { DBOS } from '@dbos-inc/dbos-sdk'
import { Cause, type Context, Effect, Exit, Result } from 'effect'
import { attempt, type DurableError, isDurableError, parked, ReplayError } from './boundary.js'
import { inWorkflow } from './durable.js'
import { scope, type Store, withScope } from './scope.js'

export interface AllOptions {
  /** Branches running at once. All of them by default. */
  readonly concurrency?: number
  /**
   * Checkpoint IDs reserved for each branch: 100,000, or 1,000 inside another
   * branch. Changing it, or the number of branches, breaks replay of old runs.
   */
  readonly stepsPerBranch?: number
}

// DBOS stores checkpoint IDs as int4.
const lastId = 2_147_483_647
const ends = new WeakMap<Store, number>()

function branchStore(parent: Store, first: number, end: number): Store {
  let next = first
  const store: Store = Object.defineProperty({ ...parent }, 'curWFFunctionId', {
    enumerable: true,
    get: () => next,
    set(id: number) {
      if (id > end) throw new RangeError(`This branch used all ${end - first} of its checkpoints. Raise stepsPerBranch`)
      next = id
    },
  })
  ends.set(store, end)
  return store
}

/** Check the layout against history, and reserve every branch's IDs before anything else can take one. */
const reserve = (branches: number, options: AllOptions | undefined) => Effect.gen(function* () {
  const parent = (yield* scope)!
  return yield* attempt('all', async () => {
    const end = ends.get(parent)
    const width = options?.stepsPerBranch ?? (end === undefined ? 100_000 : 1_000)
    const { concurrency } = options ?? {}
    if (!Number.isSafeInteger(width) || width < 1) throw new RangeError('Expected a positive integer stepsPerBranch')
    if (concurrency !== undefined && (!Number.isSafeInteger(concurrency) || concurrency < 1)) {
      throw new RangeError('Expected a positive integer concurrency')
    }
    // The call takes its own ID synchronously, so the blocks start right after it.
    const recorded = DBOS.runStep(async () => ({ branches, width }), { name: 'Durable.all' })
    const first = parent.curWFFunctionId!
    const after = first + branches * width
    const fits = after <= (end ?? lastId)
    if (fits) parent.curWFFunctionId = after
    const layout = await recorded
    if (!fits) throw new RangeError(`${branches} branches of ${width} checkpoints do not fit. Lower stepsPerBranch`)
    if (layout.branches !== branches || layout.width !== width) {
      throw new ReplayError({ operation: 'all', cause:
        `Recorded ${layout.branches} branches of ${layout.width} checkpoints, now ${branches} of ${width}` })
    }
    return Array.from({ length: branches }, (_, i) => branchStore(parent, first + i * width, first + (i + 1) * width))
  })
})

// DBOS took the run away (cancelled, or owned elsewhere). That outranks a branch's own failure.
function isParked(cause: Cause.Cause<unknown>) {
  const error = Cause.findError(cause)
  return Result.isSuccess(error) && isDurableError(error.success) && !!parked(error.success)
}

/**
 * Run `f` for each item as a branch of this workflow, each with its own
 * checkpoint sequence, so branches replay the same however they interleave.
 * Every branch runs to its end. Then the first failure, by position and not by
 * time, is the result.
 */
export function forEach<I, A, E, R>(
  items: Iterable<I>, f: (item: I, index: number) => Effect.Effect<A, E, R>, options?: AllOptions,
): Effect.Effect<A[], E | DurableError, R> {
  return inWorkflow('all', () => Effect.gen(function* () {
    const list = Array.from(items)
    const stores = yield* reserve(list.length, options)
    const exits = yield* Effect.forEach(list, (item, i) => Effect.exit(
      Effect.updateContext(Effect.suspend(() => f(item, i)), (context: Context.Context<R>) => withScope(context, stores[i])),
    ), { concurrency: options?.concurrency ?? 'unbounded' })
    const failures = exits.filter(Exit.isFailure)
    const failure = failures.find(exit => isParked(exit.cause)) ?? failures[0]
    if (failure) return yield* Effect.failCause(failure.cause)
    return exits.map(exit => (exit as Exit.Success<A, E>).value)
  }))
}

type Success<T> = T extends Effect.Effect<infer A, infer _E, infer _R> ? A : never
type Failure<T> = T extends Effect.Effect<infer _A, infer E, infer _R> ? E : never
type Services<T> = T extends Effect.Effect<infer _A, infer _E, infer R> ? R : never

/** `forEach` over a fixed list of programs, keeping each one's result type. */
export function all<const T extends readonly Effect.Effect<any, any, any>[]>(branches: T, options?: AllOptions):
  Effect.Effect<{ -readonly [K in keyof T]: Success<T[K]> }, Failure<T[number]> | DurableError, Services<T[number]>> {
  return forEach(branches, branch => branch, options) as never
}
