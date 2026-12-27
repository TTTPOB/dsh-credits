import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { setImmediate } from 'node:timers/promises'
import { foldSpendEvents, foldSpendState } from './spend.js'

const enabled = (cfg) => cfg.showCapsule !== false &&
  (cfg.pricingEnabled === true || Object.values(cfg.providerPricing ?? {}).includes(true))

// A revision alone is scoped to one persistence instance. Check backing file
// metadata (JSONL) or the durable event count (SQLite) across restarts too.
function fingerprint(record) {
  const { revision, modifiedAt, sizeBytes, eventCount } = record
  if (revision == null || (eventCount == null && (modifiedAt == null || sizeBytes == null))) return null
  return JSON.stringify([revision, modifiedAt, sizeBytes, eventCount])
}

async function loadCache(file, signal) {
  try {
    const raw = JSON.parse(await readFile(file, { encoding: 'utf8', signal }))
    if (raw.version === 2) return new Map(Object.entries(raw.sessions))
  } catch (error) {
    // Missing or unreadable caches can be rebuilt from the session logs.
    signal.throwIfAborted()
  }
  return new Map()
}

async function readStored(persistence, id, signal) {
  const handle = await persistence.open(id, 'read', { signal })
  try {
    const { events } = await handle.read(0, undefined, { signal })
    signal.throwIfAborted()
    return foldSpendEvents(events)
  } finally {
    await handle.close()
  }
}

async function readLive(query, session, live, signal) {
  const prior = live.get(session)
  if (prior && prior.offset === session.seq) return prior.state.samples
  const view = await query.observeSession(session.id, { signal, projectionMode: 'none' })
  try {
    signal.throwIfAborted()
    const end = view.cursor + 1
    const previous = view.source === 'live' && prior?.offset <= end ? prior : undefined
    const state = foldSpendState(view.readEvents(previous?.offset ?? 0, end), previous?.state)
    if (view.source === 'live') live.set(session, { offset: end, state })
    return state.samples
  } finally {
    view[Symbol.dispose]()
  }
}

function* samplesBySession(sessions) {
  for (const [sessionId, samples] of sessions) {
    for (const sample of Array.isArray(samples) ? samples : Object.values(samples)) yield { ...sample, sessionId }
  }
}

/** One shared refresh per group of concurrent capsule requests, never a startup task. */
export function createSpendHistory(ctx, getConfig) {
  const dir = join(process.env.DSH_HOME || join(homedir(), '.dsh'), 'storages')
  const file = join(dir, 'dsh-credits-spend.json')
  let active

  async function refresh(run) {
    const { signal } = run.controller
    const persistence = ctx.get('sessionPersistence')
    const query = ctx.get('sessionQuery')
    const sessions = ctx.get('sessions')
    const result = new Map()
    if (persistence) {
      run.cache ??= await loadCache(file, signal)
      signal.throwIfAborted()
      const records = await persistence.list({ signal })
      const cache = new Map()
      let changed = false
      for (const record of records) {
        signal.throwIfAborted()
        const id = record.header.id
        if (sessions?.get(id)) continue
        const key = fingerprint(record)
        let entry = run.cache.get(id)
        if (!key || entry?.key !== key || !Array.isArray(entry.samples)) {
          try {
            const samples = await readStored(persistence, id, signal)
            entry = { key, samples }
          } catch (error) {
            signal.throwIfAborted()
            ctx.logger.warn(`dsh-credits: cannot read spend for session ${id}`)
            continue
          }
          if (key) changed = true
          await setImmediate()
        }
        if (key) cache.set(id, entry)
        result.set(id, entry.samples)
      }
      signal.throwIfAborted()
      if (changed || cache.size !== run.cache.size) {
        run.cache = cache
        try {
          await mkdir(dir, { recursive: true })
          signal.throwIfAborted()
          await writeFile(file, JSON.stringify({ version: 2, sessions: Object.fromEntries(cache) }), { signal })
        } catch (error) {
          signal.throwIfAborted()
          ctx.logger.warn('dsh-credits: cannot save spend cache')
        }
      }
    }
    // Live sessions take precedence over their last durable copy. Never save
    // their unflushed tail under the revision of an older file.
    for (const session of sessions?.list() ?? []) {
      signal.throwIfAborted()
      result.set(session.id, await readLive(query, session, run.live, signal))
    }
    signal.throwIfAborted()
    return result
  }

  function stop() {
    active?.controller.abort()
    active = undefined
  }

  return {
    stop,
    configChanged() {
      if (!enabled(getConfig())) stop()
    },
    async samples() {
      if (!enabled(getConfig())) return []
      active ??= { controller: new AbortController(), live: new WeakMap() }
      const run = active
      run.pending ??= refresh(run).finally(() => { run.pending = undefined })
      const result = await run.pending
      return samplesBySession(result)
    },
  }
}