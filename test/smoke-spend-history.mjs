import assert from 'node:assert/strict'
import { mkdtemp, rm, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createSpendHistory } from '../src/spend-history.js'
import { foldSpendState, initSpendFold } from '../src/spend.js'

const home = await mkdtemp(join(tmpdir(), 'credits-history-'))
process.env.DSH_HOME = home
const file = join(home, 'storages', 'dsh-credits-spend.json')
const charge = (seq, outputTokens, step = seq) => ({
  type: 'assistant/message', seq, time: seq + 1,
  data: { turn: 1, step, usage: { inputTokens: 1, outputTokens } },
})
const header = { type: 'request/context', seq: 0, data: { provider: 'metered', model: 'test' } }
const logs = new Map([['a', [header, charge(1, 2)]], ['b', [header, charge(1, 3)]]])
const opens = []
const closes = []
let lists = 0
let pending
const sessionPersistence = {
  async list() {
    lists++
    return Array.from(logs, ([id, events]) => ({
      header: { id }, revision: String(events.length), modifiedAt: events.length, sizeBytes: events.length * 100,
    }))
  },
  async open(id, access, { signal }) {
    opens.push([id, access])
    return {
      async read() {
        if (pending) {
          pending.started.resolve(signal)
          await pending.done.promise
        }
        return { events: logs.get(id) }
      },
      close() { closes.push(id) },
    }
  },
}
const sessions = new Map()
const ranges = []
let released = 0
const sessionQuery = {
  async observeSession(id, { projectionMode }) {
    assert.equal(projectionMode, 'none')
    const { events } = sessions.get(id)
    return {
      source: 'live', cursor: events.length - 1,
      readEvents(from, to) { ranges.push([from, to]); return events.slice(from, to) },
      [Symbol.dispose]() { released++ },
    }
  },
}
const services = {
  sessionPersistence, sessionQuery,
  sessions: { get: id => sessions.get(id), list: () => sessions.values() },
}
const ctx = { get: key => services[key], logger: console }
const config = { pricingEnabled: true, showCapsule: false }
const mount = () => createSpendHistory(ctx, () => config)
let history = mount()
const totals = async () => Array.from(await history.samples(), sample => sample.buckets.outputTokens).sort((a, b) => a - b)

try {
  assert.deepEqual(await totals(), [])
  assert.equal(lists, 0)
  await assert.rejects(stat(file), { code: 'ENOENT' })
  config.showCapsule = true
  history.configChanged()
  assert.equal(lists, 0)
  assert.deepEqual(await Promise.all([totals(), totals()]), [[2, 3], [2, 3]])
  assert.equal(lists, 1)
  assert.deepEqual(opens, [['a', 'read'], ['b', 'read']])
  const saved = await stat(file, { bigint: true })
  history.stop()
  history = mount()
  assert.deepEqual(await totals(), [2, 3])
  assert.equal(opens.length, 2, 'a restart must reuse both unchanged logs')
  assert.equal((await stat(file, { bigint: true })).mtimeNs, saved.mtimeNs)
  logs.get('a').push(charge(2, 4))
  assert.deepEqual(await totals(), [2, 3, 4])
  assert.deepEqual(opens.slice(2), [['a', 'read']])

  const events = [...logs.get('a'), charge(3, 5, 2)]
  sessions.set('a', { id: 'a', events, get seq() { return events.length } })
  assert.deepEqual(await totals(), [2, 3, 5], 'live corrections replace the old settlement, not the entire bill')
  assert.deepEqual(await totals(), [2, 3, 5])
  events.push({ type: 'llm/retry-started', seq: 4, data: { turn: 1, step: 2 } }, charge(5, 7, 2))
  assert.deepEqual(await totals(), [2, 3, 5, 7])
  events.push({ type: 'session/end-seed', seq: 6, data: { inherited: true } }, charge(7, 11))
  assert.deepEqual(await totals(), [3, 11])
  assert.deepEqual(ranges, [[0, 4], [4, 6], [6, 8]])
  assert.equal(released, ranges.length)
  sessions.clear()
  logs.set('a', events)
  assert.deepEqual(await totals(), [3, 11])

  for (const action of ['disable', 'dispose']) {
    logs.get('a').push(charge(events.length, 19))
    pending = { started: Promise.withResolvers(), done: Promise.withResolvers() }
    const work = totals()
    const signal = await pending.started.promise
    if (action === 'disable') {
      config.showCapsule = false
      history.configChanged()
    } else history.stop()
    assert.equal(signal.aborted, true)
    pending.done.resolve()
    await assert.rejects(work, { name: 'AbortError' })
    pending = null
    config.showCapsule = true
    history.configChanged()
  }
  assert.deepEqual(closes, opens.map(([id]) => id), 'cancellation must release the read handle')

  // Enumerating the growing sample table per settlement makes a batch quadratic.
  const state = initSpendFold()
  let enumerations = 0
  state.samples = new Proxy({}, { ownKeys(target) { enumerations++; return Reflect.ownKeys(target) } })
  const batch = Array.from({ length: 5000 }, (_, i) => charge(i, i))
  const folded = foldSpendState(batch, state)
  assert.equal(enumerations, 0)
  assert.equal(Object.keys(folded.samples).length, batch.length)
  console.log('SPEND HISTORY TEST PASSED')
} finally {
  history.stop()
  assert.ok(home.startsWith(join(tmpdir(), 'credits-history-')))
  await rm(home, { recursive: true, force: true })
}