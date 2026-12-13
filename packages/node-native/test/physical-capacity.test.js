'use strict'

const test = require('node:test')
const assert = require('node:assert/strict')
const { mkdtempSync, rmSync } = require('node:fs')
const { tmpdir } = require('node:os')
const { join } = require('node:path')
const { Engine } = require('..')
const { setTimeout: delay } = require('node:timers/promises')
const { performance } = require('node:perf_hooks')

async function settledSnapshot(engine, id, expected) {
  let result = await engine.get(id)
  const deadline = performance.now() + 5000
  while (['running', 'scheduled'].includes(result.state) && performance.now() < deadline) {
    await delay(10)
    result = await engine.get(id)
  }
  assert.ok(expected.includes(result.state), `expected ${expected}, got ${result.state}`)
  return result
}

async function deferredSnapshot(engine, id) {
  let result = await engine.run(id, { timeoutMs: 150 })
  const deadline = performance.now() + 5000
  while (result.state === 'running' && performance.now() < deadline) {
    await delay(10)
    result = await engine.get(id)
  }
  assert.equal(result.state, 'scheduled', 'capacity must defer before host dispatch')
  return result
}

test('physical promise capacity survives step timeouts and engine replacement', { timeout: 180000 }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'orch8-physical-'))
  const path = join(directory, 'app.db')
  const release = []
  const heldIds = new Set()
  const abortedIds = new Set()
  let active = 0, peak = 0, entered = 0, successor
  const host = async ({ params, instanceId, signal }) => {
    active++; entered++; peak = Math.max(peak, active)
    try {
      if (params.hold) {
        heldIds.add(instanceId)
        signal.addEventListener('abort', () => abortedIds.add(instanceId), { once: true })
        await new Promise(resolve => release.push(resolve))
      }
      return true
    } finally { active-- }
  }
  const first = await Engine.open(path)
  first.handler('host', host)
  try {
    await first.deploy({ name: 'cancellable', blocks: [{ type: 'step', id: 'work', handler: 'host', params: { hold: true }, timeout: 30000 }] })
    await first.deploy({ name: 'held', blocks: [{ type: 'step', id: 'work', handler: 'host', params: { hold: true }, timeout: 2000 }] })
    const cancelled = await first.start('cancellable')
    const running = first.run(cancelled, { timeoutMs: 3000 })
    const enterDeadline = performance.now() + 5000
    while (!heldIds.has(cancelled) && performance.now() < enterDeadline) await delay(5)
    assert.ok(heldIds.has(cancelled), 'the cancellable callback must be active')
    await first.signal(cancelled, 'cancel')
    assert.ok(abortedIds.has(cancelled), 'the active handler must observe its AbortSignal')
    assert.equal((await first.get(cancelled)).state, 'cancelled')
    assert.equal(active, 1, 'a cancelled callback still occupies its physical slot')
    assert.deepEqual((await first.get(cancelled)).outputs, {})
    // Exercise a real step deadline once. Fill other slots by cancelling
    // only after entry, independent of scheduler speed on shared CI hosts.
    const timed = await first.start('held')
    assert.equal((await first.run(timed, { timeoutMs: 15000 })).state, 'failed')
    assert.ok(heldIds.has(timed), 'deadline must follow callback entry')
    assert.equal(active, 2, 'timeout retains the unsettled promise')
    for (let slot = 2; slot < 128; slot++) {
      const id = await first.start('cancellable')
      const run = first.run(id, { timeoutMs: 15000 })
      const deadline = performance.now() + 10000
      while (!heldIds.has(id) && performance.now() < deadline) await delay(5)
      assert.ok(heldIds.has(id), `slot ${slot}: entered=${entered}, active=${active}, aborted=${abortedIds.size}`)
      await first.signal(id, 'cancel')
      assert.equal((await run).state, 'cancelled')
      assert.ok(abortedIds.has(id))
    }
    assert.equal(active, 128)
    assert.equal(heldIds.size, 128, 'each physical callback must have a distinct instance')
    for (const id of heldIds) await settledSnapshot(first, id, id === timed ? ['failed'] : ['cancelled'])
    const deferredId = await first.start('held')
    const deferred = await deferredSnapshot(first, deferredId)
    assert.deepEqual(deferred.outputs, {})
    assert.equal(entered, 128)
    await first.signal(deferredId, 'cancel')
    assert.equal((await first.run(deferredId, { timeoutMs: 3000 })).state, 'cancelled')
    await first.close()
    successor = await Engine.open(path)
    successor.handler('host', host)
    await successor.deploy({ name: 'fast', blocks: [{ type: 'step', id: 'work', handler: 'host', params: { hold: false } }] })
    const fast = await successor.start('fast')
    const waiting = await deferredSnapshot(successor, fast)
    assert.equal(waiting.state, 'scheduled', 'new engine cannot reset unsettled admission')
    assert.equal(entered, 128)
    release.shift()()
    assert.equal((await running).state, 'cancelled')
    const completed = await successor.run(fast, { timeoutMs: 3000 })
    assert.equal(completed.state, 'completed', JSON.stringify(completed))
    assert.equal(active, 127)
    assert.deepEqual((await successor.get(cancelled)).outputs, {}, 'late success must never commit')
    assert.equal(peak, 128)
    assert.equal(entered, 129)
  } finally {
    for (const settle of release) settle()
    await new Promise(resolve => setImmediate(resolve))
    await first.close()
    if (successor) await successor.close()
    rmSync(directory, { recursive: true, force: true })
  }
  assert.equal(active, 0)
})


test('run rejects invalid budgets and keeps zero-budget reads non-dispatching', async () => {
  const directory = mkdtempSync(join(tmpdir(), 'orch8-budget-'))
  const engine = await Engine.open(join(directory, 'app.db'))
  let calls = 0
  engine.handler('host', () => { calls++; return true })
  try {
    await engine.deploy({ name: 'budget', blocks: [{ type: 'step', id: 'work', handler: 'host' }] })
    const id = await engine.start('budget')
    for (const timeoutMs of [-1, 0.5, NaN, Infinity, 4294967296]) {
      await assert.rejects(engine.run(id, { timeoutMs }), /timeoutMs/)
    }
    assert.equal((await engine.run(id, { timeoutMs: 0 })).state, 'scheduled')
    assert.equal(calls, 0)
    assert.equal((await engine.run(id, { timeoutMs: 4294967295 })).state, 'completed')
    assert.equal(calls, 1)
  } finally {
    await engine.close()
    rmSync(directory, { recursive: true, force: true })
  }
})
