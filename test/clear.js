const test = require('brittle')
const b4a = require('b4a')
const CoreStorage = require('hypercore-storage')
const { create, createStorage, replicate, eventFlush } = require('./helpers')

const Hypercore = require('../')

test('clear', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b', 'c'])

  t.is(a.contiguousLength, 3)

  await a.clear(1)

  t.is(a.contiguousLength, 1, 'contig updated')

  t.ok(await a.has(0), 'has 0')
  t.absent(await a.has(1), 'has not 1')
  t.ok(await a.has(2), 'has 2')

  await a.close()
})

test('clear + replication', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  replicate(a, b, t)

  await a.append(['a', 'b', 'c'])
  await b.download({ start: 0, end: 3 }).done()

  await a.clear(1)

  t.absent(await a.has(1), 'a cleared')
  t.ok(await b.has(1), 'b not cleared')

  t.alike(await a.get(1), b4a.from('b'), 'a downloaded from b')

  await a.close()
  await b.close()
})

test('clear + replication, remaining blocks can still be served', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'])

  await a.clear(1)
  await a.clear(7)

  const b = await create(t, a.key)
  replicate(a, b, t)

  t.alike(await b.get(0, { timeout: 5000 }), b4a.from('a'), 'block before a cleared one')
  t.alike(await b.get(6, { timeout: 5000 }), b4a.from('g'), 'block before the cleared tail')
  t.alike(
    await b.get(3, { timeout: 5000 }),
    b4a.from('d'),
    'block in a subtree left of a cleared one'
  )
})

test('clear + replication, re-downloaded block in a cleared subtree can be served', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'])

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.download({ start: 0, end: 8 }).done()

  await b.clear(0, 8)
  t.alike(await b.get(4, { timeout: 5000 }), b4a.from('e'), 'b downloaded a cleared block again')

  const c = await create(t, a.key)
  replicate(b, c, t)

  t.alike(await c.get(4, { timeout: 5000 }), b4a.from('e'), 'c got the block from b')
})

test('clear + replication, re-downloaded block in a cleared sibling subtree can be served', async function (t) {
  const a = await create(t)
  for (let i = 0; i < 16; i++) await a.append(String.fromCharCode(97 + i))

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.download({ start: 0, end: 16 }).done()

  await b.clear(4, 8)
  t.alike(await b.get(6, { timeout: 5000 }), b4a.from('g'), 'b downloaded a cleared block again')

  const c = await create(t, a.key)
  replicate(b, c, t)

  t.alike(await c.get(6, { timeout: 5000 }), b4a.from('g'), 'c got the block from b')
})

test('clear + replication, gossip', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)
  const c = await create(t, a.key)

  replicate(a, b, t)
  replicate(b, c, t)

  await a.append(['a', 'b', 'c'])
  await b.download({ start: 0, end: 3 }).done()
  await c.update()

  await b.clear(1)

  t.ok(await a.has(1), 'a not cleared')
  t.absent(await b.has(1), 'b cleared')

  let resolved = false

  const req = c.get(1)
  req.then(() => (resolved = true))

  await eventFlush()
  t.absent(resolved, 'c not downloaded')

  t.alike(await b.get(1), b4a.from('b'), 'b downloaded from a')
  t.alike(await req, b4a.from('b'), 'c downloaded from b')
})

test('clear + replication, peer still requests blocks after the cleared range', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j'])

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.update({ wait: true })

  // a want sent before the clear: a block a doesn't have yet
  await b.get(12, { timeout: 300 }).catch(() => {})

  await a.clear(5)
  while (b.peers[0].remoteContiguousLength !== 5) await eventFlush()

  const block = await b.get(7, { timeout: 5000 }).catch((err) => err.code)
  t.alike(block, b4a.from('h'), 'block after the cleared one')
})

test('clear + replication, cleared range past the first bitfield page can be downloaded again', async function (t) {
  const a = await create(t)
  await a.append(new Array(40010).fill('a'))
  await a.clear(0) // not contiguous, so b only learns what a has from bitfields

  const b = await create(t, a.key)
  replicate(a, b, t)

  await b.download({ start: 40000, end: 40010 }).done()
  await b.clear(40000, 40010)
  await b.download({ start: 40000, end: 40010 }).done()

  t.ok(await b.has(40000, 40010))
})

test('incorrect clear', async function (t) {
  const core = await create(t)

  const blocks = []
  while (blocks.length < 129) {
    blocks.push(b4a.from('tick'))
  }

  await core.append(blocks)
  await core.clear(127, 128)

  t.absent(await core.has(127))
  t.ok(await core.has(128))
  t.alike(await core.get(128), b4a.from('tick'))
})

test('clear blocks with diff option', async function (t) {
  const storage = await createStorage(t)
  const core = new Hypercore(storage)
  await core.append(b4a.alloc(128))

  const cleared = await core.clear(1337)
  t.is(cleared, null)

  const cleared2 = await core.clear(0, { diff: true })
  t.is(cleared2.blocks, 1)

  const cleared3 = await core.clear(0, { diff: true })
  t.is(cleared3.blocks, 0)

  await core.close()
})

test('clear diff skips blocks that are already cleared', async function (t) {
  const core = await create(t)
  await core.append(['a', 'b', 'c', 'd', 'e'])

  const first = await core.clear(1, 3, { diff: true })
  t.is(first.blocks, 2, 'cleared both blocks in the range')

  const second = await core.clear(0, 5, { diff: true })
  t.is(second.blocks, 3, 'only counts the blocks still present')

  const third = await core.clear(0, 5, { diff: true })
  t.is(third.blocks, 0, 'nothing left to clear')
})

test('clear diff is clamped to the core length', async function (t) {
  const core = await create(t)
  await core.append(['a', 'b', 'c'])

  const cleared = await core.clear(0, 1000, { diff: true })
  t.is(cleared.blocks, 3, 'does not count blocks beyond the length')
})

test('clear blocks with diff option on a named session', async function (t) {
  const core = await create(t)
  const session = core.session({ name: 'named' })

  await session.append(['a', 'b', 'c'])

  const cleared = await session.clear(0, 2, { diff: true })
  t.is(cleared.blocks, 2)

  const again = await session.clear(0, 2, { diff: true })
  t.is(again.blocks, 0)

  const rest = await session.clear(0, 3, { diff: true })
  t.is(rest.blocks, 1)

  await session.close()
})

test('clear - no side effect from clearing unknown nodes', async function (t) {
  const storageWriter = await t.tmp()
  const storageReader = await t.tmp()

  const writer1 = new Hypercore(storageWriter)
  await writer1.append(['a', 'b', 'c', 'd']) // => 'Error: Could not load node: 1'

  const clone = new Hypercore(storageReader, writer1.key)
  await clone.ready()

  // Needs replicate and the three clears for error to happen
  replicate(writer1, clone, t)
  await clone.clear(0)
  await clone.clear(1)
  await clone.clear(2)

  await writer1.close()
  await clone.close()

  t.pass('did not crash')
})

test('clear - large cores', async function (t) {
  t.timeout(100000)
  const dir = await t.tmp()

  const db = new CoreStorage(dir)
  const a = new Hypercore(db)
  await a.ready()
  t.teardown(() => a.close(), { order: 1 })

  const blocks = []
  for (let i = 0; i < 300_000; i++) blocks.push(`Block-${i}`)
  await a.append(blocks)

  t.is(a.contiguousLength, 300_000, 'sanity check')
  {
    const storageBlocks = await consumeStream(a.state.storage.createBlockStream())
    t.is(storageBlocks.length, 300_000, 'storage-level sanity check')
  }

  await a.clear(100, 1000)
  await a.clear(2 ** 16 - 10, 2 ** 16 + 10) // 2 ** 16 is when the bitfield first changes pages, so interesting are to test
  await a.clear(290000, 299998)

  t.is(b4a.toString(await a.get(99)), 'Block-99')
  t.is(await a.get(100, { wait: false }), null)
  t.is(await a.get(999, { wait: false }), null)
  t.is(b4a.toString(await a.get(1000)), 'Block-1000')
  {
    const storageBlocks = await consumeStream(
      a.state.storage.createBlockStream({ gte: 99, lte: 1000 })
    )
    t.alike(
      storageBlocks.map((b) => b.index),
      [99, 1000],
      'correct state in hypercore storage'
    )
  }

  t.is(b4a.toString(await a.get(2 ** 16 - 11)), 'Block-65525')
  t.is(await a.get(2 ** 16 - 10, { wait: false }), null)
  t.is(await a.get(2 ** 16 + 9, { wait: false }), null)
  t.is(b4a.toString(await a.get(2 ** 16 + 10)), 'Block-65546')
  {
    const storageBlocks = await consumeStream(
      a.state.storage.createBlockStream({ gte: 2 ** 16 - 11, lte: 2 ** 16 + 10 })
    )
    t.alike(
      storageBlocks.map((b) => b.index),
      [65525, 65546],
      'correct state in hypercore storage'
    )
  }

  t.is(b4a.toString(await a.get(290000 - 1)), 'Block-289999')
  t.is(await a.get(290000, { wait: false }), null)
  t.is(await a.get(299997, { wait: false }), null)
  t.is(b4a.toString(await a.get(299998)), 'Block-299998')
  {
    const storageBlocks = await consumeStream(
      a.state.storage.createBlockStream({ gte: 289999, lte: 299998 })
    )
    t.alike(
      storageBlocks.map((b) => b.index),
      [289999, 299998],
      'correct state in hypercore storage'
    )
  }
})

async function consumeStream(rx) {
  const res = []
  for await (const b of rx) res.push(b)
  return res
}
