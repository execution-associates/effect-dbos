import { test } from 'bun:test'
import { integration } from './integration.ts'

test('SIGKILL, automatic recovery, duplicate submission, typed replay and worker lifecycle',
  () => integration(), 1_200_000)
