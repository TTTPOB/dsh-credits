/**
 * Bundle unload / hot-reload lifecycle cleanup smoke tests:
 * verifies host refresh loop, spend save timer, session projections,
 * and client balanceStore polling all stop cleanly on disposal.
 * Run: node test/smoke-dispose.mjs
 */
import assert from 'node:assert/strict'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { readFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { apply } from '../src/index.js'

const testHome = await mkdtemp(join(tmpdir(), 'dsh-credits-dispose-'))
process.env.DSH_HOME = testHome

function createMockCtx() {
  const effects = []
  const events = new Map()
  const projections = []
  const disposedProjections = []

  const runEffect = (fn) => {
    const cleanup = fn()
    if (typeof cleanup === 'function') effects.push(cleanup)
  }

  const ctx = {
    logger: { warn() {}, info() {}, debug() {} },
    get() { return undefined },
    effect: runEffect,
    on(event, listener) {
      const list = events.get(event) ?? []
      list.push(listener)
      events.set(event, list)
      return () => {
        const idx = list.indexOf(listener)
        if (idx >= 0) list.splice(idx, 1)
      }
    },
    inject(services, callback) {
      if (services.includes('sessionProjections')) {
        callback({
          effect: runEffect,
          sessionProjections: {
            register(unit) {
              projections.push(unit)
              return () => { disposedProjections.push(unit) }
            },
          },
        })
      }
    },
  }

  return {
    ctx,
    events,
    projections,
    disposedProjections,
    disposeAll() {
      for (const cleanup of effects.splice(0).reverse()) cleanup()
    },
  }
}

const origSetTimeout = globalThis.setTimeout
const origClearTimeout = globalThis.clearTimeout
const origFetch = globalThis.fetch

async function testHostDispose() {
  const scheduled = new Set()
  const nextFrameTimers = []
  let fakeId = 1
  const timerMap = new Map()

  globalThis.setTimeout = (fn, ms) => {
    const id = fakeId++
    const rec = { id, fn, ms, cleared: false }
    timerMap.set(id, rec)
    scheduled.add(rec)
    nextFrameTimers.push(rec)
    return id
  }
  globalThis.clearTimeout = (id) => {
    const rec = timerMap.get(id)
    if (rec) {
      rec.cleared = true
      scheduled.delete(rec)
    }
  }

  let resolveInflight
  let fetchCount = 0
  globalThis.fetch = () => {
    fetchCount++
    return new Promise((resolve) => { resolveInflight = resolve })
  }

  const env = createMockCtx()
  apply(env.ctx, {
    showDock: true,
    refreshIntervalMs: 1000,
    providerQuotas: [{
      providerId: 'test-prov',
      enabled: true,
      sourceType: 'custom',
      source: {
        id: 'mock',
        kind: 'metric',
        request: { method: 'GET', url: 'https://quota.example.invalid/v1', authStyle: 'none' },
        response: { metrics: [{ key: 'm1', label: 'M1', calculation: 'direct', valuePath: '$.v', totalPath: '$.t' }] },
      },
    }],
  })

  // 1. Both session projections must be registered.
  assert.equal(env.projections.length, 2, 'expected TPS and cost projections registered')

  // 2. Schedule the 800ms spend save timer by emitting a live session event.
  const sessionListeners = env.events.get('session/event') ?? []
  assert.ok(sessionListeners.length > 0, 'expected session/event listener')
  sessionListeners[0]({ id: 'sess-1' }, { type: 'turn/start', time: Date.now(), data: { turn: 0 } })
  const spendTimer = nextFrameTimers.find((t) => t.ms === 800)
  assert.ok(spendTimer && !spendTimer.cleared, 'expected pending spend save timer')

  // 3. Fire the initial 3000ms refresh loop timer so an async fetch is in flight.
  const loopTimer = nextFrameTimers.find((t) => t.ms === 3000)
  assert.ok(loopTimer && !loopTimer.cleared, 'expected initial refresh loop timer')
  scheduled.delete(loopTimer)
  loopTimer.fn()
  await Promise.resolve()
  assert.equal(fetchCount, 1, 'expected one in-flight quota fetch')

  // 4. Dispose while the fetch is still in flight and spend timer is pending.
  env.disposeAll()
  assert.equal(env.disposedProjections.length, 2, 'session projections must be disposed on unload')
  assert.equal(spendTimer.cleared, true, 'spend save timer must be cleared on unload')

  // 5. Resolve the in-flight fetch after disposal; no new refresh loop timer may be scheduled.
  resolveInflight({
    ok: true,
    status: 200,
    headers: new Headers({ 'content-type': 'application/json' }),
    text: async () => JSON.stringify({ v: 10, t: 100 }),
  })
  await new Promise((r) => origSetTimeout(r, 20))
  assert.equal(scheduled.size, 0, `expected zero active timers after dispose, found ${scheduled.size}`)

  // 6. Calling internal/update after disposal must not reschedule timers.
  for (const listener of env.events.get('internal/update') ?? []) {
    listener.call({ config: {} }, { refreshIntervalMs: 1000, providerQuotas: [] })
  }
  assert.equal(scheduled.size, 0, 'internal/update after dispose must not schedule timers')

  // 7. Spend file must not have been written.
  await assert.rejects(() => readFile(join(testHome, 'storages', 'dsh-credits-spend.json'), 'utf8'))

  globalThis.setTimeout = origSetTimeout
  globalThis.clearTimeout = origClearTimeout
  globalThis.fetch = origFetch
  console.log('HOST DISPOSE CLEANUP TEST PASSED')
}

async function testClientDispose() {
  let captured
  const docListeners = new Map()
  const mockDoc = {
    hidden: false,
    body: null,
    documentElement: null,
    querySelector: () => ({}),
    querySelectorAll: () => [],
    addEventListener(type, fn) {
      const list = docListeners.get(type) ?? []
      list.push(fn)
      docListeners.set(type, list)
    },
    removeEventListener(type, fn) {
      const list = docListeners.get(type) ?? []
      const idx = list.indexOf(fn)
      if (idx >= 0) list.splice(idx, 1)
    },
  }
  globalThis.window = {
    location: { origin: 'http://127.0.0.1' },
    __ModuleLoader__: {
      load(entry) { captured = entry },
    },
  }
  globalThis.document = mockDoc
  const raw = readFileSync(new URL('../client/client.js', import.meta.url), 'utf8')
  new Function('window', raw.replace('exports.apply = apply;', 'exports.balanceStore = balanceStore; exports.apply = apply;'))(globalThis.window)
  const mod = captured.factory((id) => {
    if (id === 'react') return { memo: (fn) => fn }
    if (id === '@deepseek-ai/dsh-client-ui-primitives') return {}
    throw new Error('unexpected require: ' + id)
  })

  const scheduled = new Set()
  let fakeId = 1
  const timerMap = new Map()
  globalThis.setTimeout = (fn, ms) => {
    const id = fakeId++
    const rec = { id, fn, ms, cleared: false }
    timerMap.set(id, rec)
    scheduled.add(rec)
    return id
  }
  globalThis.clearTimeout = (id) => {
    const rec = timerMap.get(id)
    if (rec) {
      rec.cleared = true
      scheduled.delete(rec)
    }
  }

  let fetchCount = 0
  let resolveFetch
  globalThis.fetch = () => {
    fetchCount++
    return new Promise((resolve) => { resolveFetch = resolve })
  }

  const effects = []
  mod.apply({
    locale: { register: () => () => {}, bind: () => (k) => k },
    slots: { inject() {} },
    effect(fn) {
      const cleanup = fn()
      if (typeof cleanup === 'function') effects.push(cleanup)
    },
  })

  // Unsubscribe while initial refresh() is in flight.
  const unsubscribe = mod.balanceStore.subscribe(() => {})
  assert.equal(fetchCount, 1, 'subscribe should start initial fetch')
  unsubscribe()

  resolveFetch({ ok: true, json: async () => ({ clientPollIntervalMs: 5000 }) })
  await new Promise((r) => origSetTimeout(r, 20))
  assert.equal(scheduled.size, 0, `unsubscribed balanceStore must not schedule polling, found ${scheduled.size}`)

  // Visibility resume while unsubscribed must not fetch.
  for (const fn of docListeners.get('visibilitychange') ?? []) fn()
  assert.equal(fetchCount, 1, 'visibilitychange while unsubscribed must not fetch')

  for (const cleanup of effects) cleanup()
  assert.equal((docListeners.get('visibilitychange') ?? []).length, 0, 'visibilitychange listener must be removed on dispose')

  globalThis.setTimeout = origSetTimeout
  globalThis.clearTimeout = origClearTimeout
  globalThis.fetch = origFetch
  console.log('CLIENT DISPOSE CLEANUP TEST PASSED')
}

try {
  await testHostDispose()
  await testClientDispose()
} finally {
  globalThis.setTimeout = origSetTimeout
  globalThis.clearTimeout = origClearTimeout
  globalThis.fetch = origFetch
  await rm(testHome, { recursive: true, force: true })
}
process.exit(0)