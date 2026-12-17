const test = require('brittle')
const b4a = require('b4a')
const { create, replicate } = require('./helpers')

test('upgrade proofs are not shared before the wal is flushed', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  await a.append('0')

  const gate = gateFlushes(a)

  replicate(a, b, t)

  const block = b.get(0).then((value) => {
    gate.order.push('data')
    return value
  })

  t.ok(await gate.blocked(), 'a flush is pending')
  t.alike(gate.order, [], 'nothing shared while the flush is pending')

  gate.releaseAll()

  t.alike(await block, b4a.from('0'))
  t.alike(gate.order, ['flush', 'data'], 'flushed before the proof went out')
})

test('a write during a flush is covered before its upgrade is shared', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  await a.append('0')

  const gate = gateFlushes(a)

  replicate(a, b, t)

  const first = b.get(0).then(() => {
    gate.order.push('data 0')
  })

  t.ok(await gate.blocked(), 'a flush is pending')

  // lands while the first flush is still in flight, so it needs a later one
  await a.append('1')

  gate.releaseOne()
  await first

  const second = b.get(1).then(() => {
    gate.order.push('data 1')
  })

  t.ok(await gate.blocked(), 'the second write asked for its own flush')
  t.is(gate.flushes, 1, 'it was not covered by the first flush')

  gate.releaseAll()
  await second

  t.alike(gate.order, ['flush', 'data 0', 'flush', 'data 1'])
})

test('a failed flush does not strand the request', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  await a.append('0')

  failNextFlush(a)

  replicate(a, b, t)

  const block = await b.get(0, { timeout: 5000 })

  t.alike(block, b4a.from('0'), 'retried once a later flush succeeded')
})

// make the next wal flush of a core's store reject, as a failing disk would
function failNextFlush(core) {
  const db = core.core.storage.store.db
  const flushWAL = db.flushWAL.bind(db)

  let failed = false

  db.flushWAL = async function () {
    if (failed === false) {
      failed = true
      throw new Error('Flush failed')
    }
    return flushWAL()
  }
}

// hold back the wal flushes of a core's store so we can tell exactly when its
// writes reach disk relative to what it puts on the wire
function gateFlushes(core) {
  const db = core.core.storage.store.db
  const flushWAL = db.flushWAL.bind(db)
  const waiting = []
  const order = []

  let open = false

  db.flushWAL = async function () {
    if (open === false) await new Promise((resolve) => waiting.push(resolve))
    await flushWAL()
    order.push('flush')
  }

  return {
    order,

    get flushes() {
      return order.filter((e) => e === 'flush').length
    },

    // resolves true once a flush is waiting on us, false if none is requested
    async blocked() {
      for (let i = 0; i < 200 && waiting.length === 0; i++) {
        await new Promise((resolve) => setTimeout(resolve, 10))
      }
      return waiting.length > 0
    },

    releaseOne() {
      if (waiting.length) waiting.shift()()
    },

    releaseAll() {
      open = true
      while (waiting.length) waiting.shift()()
    }
  }
}
