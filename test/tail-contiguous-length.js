const test = require('brittle')
const { once } = require('events')
const { create, createStored, replicate, unreplicate, eventFlush } = require('./helpers')

function trackScans(core) {
  const bitfield = core.core.bitfield
  const scans = []

  for (const method of ['lastUnset', 'firstUnset']) {
    const original = bitfield[method].bind(bitfield)
    bitfield[method] = function (position) {
      scans.push({ method, position })
      return original(position)
    }
  }

  return scans
}

test('tailContiguousLength - repeated reads and sessions reuse the first scan', async function (t) {
  const core = await create(t)

  await core.append(['a', 'b', 'c', 'd', 'e'])

  const scans = trackScans(core)

  t.is(core.tailContiguousLength, 5)
  t.alike(scans, [], 'a core opened empty is seeded warm, so appends never scan')

  t.is(core.tailContiguousLength, 5)
  t.is(scans.length, 0, 'repeated reads do not rescan the tail')

  const named = core.session({ name: 'reader' })
  await named.ready()

  const snap = core.snapshot()
  await snap.ready()

  t.is(named.tailContiguousLength, 5)
  t.is(snap.tailContiguousLength, 5)
  t.is(scans.length, 0, 'sessions share the core cache')

  await named.close()
  await snap.close()
})

test('tailContiguousLength - downloads only scan before the written tail', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7'])

  const b = await create(t, a.key)
  replicate(a, b, t)

  await b.download({ start: 5, end: 8 }).done()

  const scans = trackScans(b)
  t.is(b.tailContiguousLength, 3)
  t.alike(scans, [{ method: 'lastUnset', position: 7 }])

  const downloads = []
  b.on('download', (index) => downloads.push([index, b.tailContiguousLength]))

  await b.get(1)
  await b.get(2)
  t.alike(
    downloads,
    [
      [1, 3],
      [2, 3]
    ],
    'real earlier blocks downloaded'
  )
  t.is(b.tailContiguousLength, 3, 'an unrelated earlier download leaves the tail cached')
  t.is(scans.length, 1, 'unrelated earlier blocks do not scan the known tail')

  await b.get(3)
  await b.get(4)
  t.alike(
    downloads.slice(2),
    [
      [3, 3],
      [4, 7]
    ],
    'real boundary blocks downloaded'
  )
  t.is(b.tailContiguousLength, 7, 'the tail now reaches block 1, block 0 is still missing')
  t.alike(
    scans.slice(1),
    [{ method: 'lastUnset', position: 3 }],
    'only the join at the cached boundary scans'
  )
})

test('tailContiguousLength - a missing head retains the known tail across growth', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4'])

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.download({ start: 0, end: 5 }).done()

  t.is(b.tailContiguousLength, 5)

  const scans = trackScans(b)

  const appended = once(b, 'append')
  await a.append('5')
  await appended

  t.is(b.length, 6)
  t.is(b.tailContiguousLength, 0)
  t.is(scans.length, 0, 'a missing newest block does not rescan the retained tail')

  const downloads = []
  b.on('download', (index) => downloads.push([index, b.tailContiguousLength]))
  await b.get(5)

  t.alike(downloads, [[5, 6]])
  t.is(b.tailContiguousLength, 6, 'the downloaded head extends the retained run')
  t.is(scans.length, 0, 'the retained tail suffix is not rescanned')
})

test('tailContiguousLength - descending head downloads close the gap once', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4'])

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.download({ start: 0, end: 5 }).done()

  t.is(b.tailContiguousLength, 5)

  const scans = trackScans(b)

  const bAppended = once(b, 'append')
  await a.append(['5', '6', '7'])
  await bAppended

  t.is(b.length, 8)
  t.is(b.tailContiguousLength, 0)
  t.is(b.tailContiguousLength, 0)
  t.is(scans.length, 0, 'repeated head-only growth keeps the old tail cached')

  const downloads = []
  b.on('download', (index) => downloads.push([index, b.tailContiguousLength]))

  await b.get(7)
  t.is(b.tailContiguousLength, 1)

  await b.get(6)
  t.is(b.tailContiguousLength, 2)

  await b.get(5)
  t.is(b.tailContiguousLength, 8)

  t.alike(downloads, [
    [7, 1],
    [6, 2],
    [5, 8]
  ])
  t.alike(scans, [
    { method: 'lastUnset', position: 7 },
    { method: 'lastUnset', position: 5 },
    { method: 'lastUnset', position: 4 }
  ])
})

test('tailContiguousLength - in-place writes update the cached tail', async function (t) {
  const core = await create(t)
  await core.append(['a', 'b', 'c', 'd', 'e'])

  t.is(core.tailContiguousLength, 5)

  const scans = trackScans(core)
  const appendTails = []
  core.once('append', () => appendTails.push(core.tailContiguousLength))

  await core.append(['f', 'g'])
  t.alike(appendTails, [7], 'the append event sees the extended tail')
  t.is(core.tailContiguousLength, 7)
  t.is(scans.length, 0, 'an ordinary append extends the cache without scanning')

  await core.clear(0, 2)
  t.is(core.tailContiguousLength, 5, 'clearing a prefix does not affect the tail')
  t.is(scans.length, 0)

  await core.clear(5, 6)
  t.is(core.tailContiguousLength, 1, 'clearing inside the tail keeps the right remainder')
  t.is(scans.length, 0)

  await core.clear(6)
  t.is(core.tailContiguousLength, 0, 'clearing the last block empties the tail')
  t.is(scans.length, 0)

  await core.append(['h'])
  t.is(core.tailContiguousLength, 1, 'appending after a tail hole restarts the run')
  t.is(scans.length, 0)
})

test('tailContiguousLength - truncation then sparse regrowth without a read', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7', '8', '9'])

  const b = await create(t, a.key)
  t.is(b.writable, false, 'the replica does not own the writer keypair')

  const streams = replicate(a, b, t)
  await b.download({ start: 0, end: 10 }).done()

  t.is(b.tailContiguousLength, 10)

  // Apply the writer's truncation before disconnecting. Do not read the tail
  // again until after regrowth, so the intermediate cache state is preserved.
  const truncated = new Promise((resolve) => b.once('truncate', resolve))
  await a.truncate(5)
  await truncated

  t.is(b.length, 5)

  await unreplicate(streams)

  await a.append(['5', '6', '7', '8', '9'])

  t.is(a.length, 10)
  t.is(b.length, 5)

  const appended = new Promise((resolve) => b.once('append', resolve))
  replicate(a, b, t)
  await appended
  await eventFlush()

  t.is(b.length, 10)
  t.is(b.tailContiguousLength, 0, 'a sparse regrowth does not resurrect truncated blocks')

  await b.download({ start: 5, end: 10 }).done()
  t.is(b.tailContiguousLength, 10, 'downloaded regrown blocks restore the tail')
})

test('tailContiguousLength - shrinking reorg crops replaced blocks without a rescan', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7', '8', '9'])

  const b = await create(t, a.key)
  const streams = replicate(a, b, t)
  await b.download({ start: 0, end: 10 }).done()

  t.is(b.tailContiguousLength, 10)

  await unreplicate(streams)

  await a.truncate(3)
  await a.append(['3b', '4b', '5b'])

  const truncated = new Promise((resolve) => b.once('truncate', resolve))
  replicate(a, b, t)
  await truncated

  t.is(b.length, 6)
  t.is(b.fork, a.fork)

  const scans = trackScans(b)
  t.is(b.tailContiguousLength, 0, 'replaced blocks below the new length no longer count')
  t.is(scans.length, 0, 'cropping the cached tail is enough, no rescan')

  await b.download({ start: 3, end: 6 }).done()
  t.is(b.tailContiguousLength, 6, 'downloading the replaced blocks restores the tail')
})

test('tailContiguousLength - truncation keeps the retained prefix cached without a rescan', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7', '8', '9'])

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.download({ start: 0, end: 10 }).done()

  t.is(b.tailContiguousLength, 10)

  const truncated = new Promise((resolve) => b.once('truncate', resolve))
  await a.truncate(6)
  await truncated

  t.is(b.length, 6)
  t.is(b.fork, a.fork)

  const scans = trackScans(b)
  t.is(b.tailContiguousLength, 6, 'the retained prefix is still the tail')
  t.is(scans.length, 0, 'cropping the cached end does not rescan')
})

test('tailContiguousLength - truncation before the cached start rediscovers the earlier run', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7', '8', '9'])

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.download({ start: 0, end: 10 }).done()

  t.is(b.tailContiguousLength, 10)

  await b.clear(4, 6)
  t.is(b.tailContiguousLength, 4)

  const truncated = new Promise((resolve) => b.once('truncate', resolve))
  await a.truncate(4)
  await truncated

  t.is(b.length, 4)
  t.is(b.fork, a.fork)

  const scans = trackScans(b)
  t.is(b.tailContiguousLength, 4, 'the getter rebuilds from the earlier present run')
  t.alike(scans, [{ method: 'lastUnset', position: 3 }])
})

test('tailContiguousLength - equal length reorg clears the replaced tail', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b', 'c', 'd', 'e', 'f'])

  const b = await create(t, a.key)
  const streams = replicate(a, b, t)
  await b.download({ start: 0, end: 6 }).done()

  t.is(b.tailContiguousLength, 6)

  await unreplicate(streams)

  await a.truncate(3)
  await a.append(['d2', 'e2', 'f2'])

  t.is(a.length, 6)
  t.is(a.fork, 1)

  const truncated = new Promise((resolve) => b.once('truncate', resolve))
  replicate(a, b, t)
  await truncated

  t.is(b.length, 6)
  t.is(b.tailContiguousLength, 0, 'replaced blocks are gone even though the length is unchanged')

  await b.download({ start: 3, end: 6 }).done()
  t.is(b.tailContiguousLength, 6)
})

test('tailContiguousLength - atomic commits keep the shared default semantics', async function (t) {
  const core = await create(t)
  await core.append(['a', 'b', 'c', 'd', 'e'])

  t.is(core.tailContiguousLength, 5)

  const atom = core.state.storage.createAtom()
  const atomic = core.session({ atom })

  await atomic.truncate(3)
  t.is(atomic.tailContiguousLength, 5, 'an atomic draft keeps the shared default tail')
  t.is(core.tailContiguousLength, 5)

  const truncateTails = []
  core.once('truncate', () => truncateTails.push(core.tailContiguousLength))

  await atom.flush()
  t.alike(truncateTails, [3], 'the truncate event sees the committed tail')
  t.is(core.tailContiguousLength, 3)

  await atomic.close()

  const atom2 = core.state.storage.createAtom()
  const atomic2 = core.session({ atom: atom2 })

  await atomic2.append('f')
  t.is(core.tailContiguousLength, 3, 'a draft append is not visible on the default core')

  const appendTails = []
  core.once('append', () => appendTails.push(core.tailContiguousLength))

  await atom2.flush()
  t.alike(appendTails, [4], 'the append event sees the committed tail')
  t.is(core.tailContiguousLength, 4)

  await atomic2.close()
})

test('tailContiguousLength - atomic clear then append keeps the hole on reopen', async function (t) {
  const createCore = await createStored(t)
  const core = await createCore()
  await core.ready()
  await core.append(['0', '1', '2', '3', '4'])

  const atom = core.state.storage.createAtom()
  let firstHints = null
  atom.onflush(async () => {
    firstHints = await storedHints(core)
  })
  const atomic = core.session({ atom })
  await atomic.ready()

  await atomic.clear(3)
  await atomic.append('5')
  t.is(core.tailContiguousLength, 5, 'an unflushed draft keeps the parent tail')

  let observed = null
  core.once('append', () => (observed = core.tailContiguousLength))
  await atom.flush()
  t.is(observed, 2, 'the append listener sees the hole')
  t.ok(
    firstHints && firstHints.hints.tailContiguousLength <= 2,
    'the first durable hint cannot span the hole'
  )

  await atomic.close()
  await core.close()

  const reopened = await createCore()
  await reopened.ready()
  t.teardown(() => reopened.close())

  t.is(await reopened.has(3), false, 'the cleared block is missing')
  t.is(reopened.tailContiguousLength, 2, 'the reopened run is [4, 6)')
})

test('tailContiguousLength - a reopened sparse core is seeded from the stored hint', async function (t) {
  const createCore = await createStored(t)

  const a = await createCore()
  await a.ready()
  await a.append(['0', '1', '2', '3', '4', '5'])
  await a.clear(1)
  await a.close()

  const b = await createCore()
  await b.ready()
  t.teardown(() => b.close())

  const scans = trackScans(b)

  t.is(b.tailContiguousLength, 4)
  t.alike(scans, [], 'the persisted hint answers the first read without scanning')
})

test('tailContiguousLength - a reopened core with a hole keeps the hint sound', async function (t) {
  const createCore = await createStored(t)

  const a = await createCore()
  await a.ready()
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7'])
  await a.clear(3)

  t.is(a.tailContiguousLength, 4)
  await a.close()

  const b = await createCore()
  await b.ready()
  t.teardown(() => b.close())

  const scans = trackScans(b)

  t.is(b.tailContiguousLength, 4)
  t.is(b.tailContiguousLength, bruteForceTail(b), 'matches a from scratch count')
  t.alike(scans, [], 'the hole is below the stored run, so no scan is needed')
})

test('tailContiguousLength - a reopened truncated core does not over claim', async function (t) {
  const createCore = await createStored(t)

  const a = await createCore()
  await a.ready()
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7'])
  await a.clear(1)
  t.is(a.tailContiguousLength, 6)

  await a.truncate(4)
  t.is(a.tailContiguousLength, 2, 'the run is now [2, 4), after the hole at 1')
  await a.close()

  const b = await createCore()
  await b.ready()
  t.teardown(() => b.close())

  t.is(b.length, 4)
  t.is(b.tailContiguousLength, 2)
  t.is(b.tailContiguousLength, bruteForceTail(b), 'matches a from scratch count')
})

test('tailContiguousLength - a clear that misses the run keeps the stored hint', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7', '8', '9'])

  const b = await create(t, a.key)
  replicate(a, b, t)

  // leave block 0 missing so contiguousLength stays 0 and never marks the hints
  // dirty on its own - the tail hint is then the only thing keeping them in sync
  await b.download({ start: 1, end: 10 }).done()
  t.is(b.tailContiguousLength, 9, 'the run is [1, 10)')

  await b.clear(1, 3)
  t.is(b.tailContiguousLength, 7, 'the run is now [3, 10)')

  let stored = await storedHints(b)
  t.is(stored.hints.tailContiguousLength, 7, 'the overlapping clear rewrote the hint')

  await b.clear(1, 2)

  t.is(b.tailContiguousLength, 7, 'clearing below the run leaves it intact')
  t.is(b.core.hintsChanged, false, 'nothing marked the hints dirty, so nothing will reflush')

  stored = await storedHints(b)
  t.is(stored.hints.tailContiguousLength, 7, 'a clear that misses the run does not wipe the hint')
})

test('tailContiguousLength - a lost flush after a clear cannot resurrect blocks', async function (t) {
  const createCore = await createStored(t)

  const a = await createCore()
  await a.ready()
  await a.append(['0', '1', '2', '3', '4', '5'])
  t.is(a.tailContiguousLength, 6)

  dropDeferredHintFlushes(a)

  await a.clear(4)
  t.is(a.tailContiguousLength, 1)

  const stored = await storedHints(a)
  t.is(stored.hints.tailContiguousLength, 0, 'the clear invalidated the stored hint')

  await a.close()

  const b = await createCore()
  await b.ready()
  t.teardown(() => b.close())

  t.is(b.tailContiguousLength, 1, 'falls back to a scan rather than trusting a stale run')
  t.is(b.tailContiguousLength, bruteForceTail(b), 'matches a from scratch count')
})

test('tailContiguousLength - a remote upgrade without the head persists no tail', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4'])

  const createCore = await createStored(t)

  const b = await createCore(a.key)
  await b.ready()

  const streams = replicate(a, b, t)
  await b.download({ start: 0, end: 5 }).done()
  t.is(b.tailContiguousLength, 5)

  // grow the writer, but only let the replica learn the new length
  const appended = new Promise((resolve) => b.once('append', resolve))
  await a.append(['5', '6'])
  await appended
  await eventFlush()

  t.is(b.length, 7)
  t.is(b.tailContiguousLength, 0, 'the new head is missing')

  const stored = await storedHints(b)
  t.is(stored.length, 7)
  t.is(
    stored.hints.tailContiguousLength,
    0,
    'the upgrade invalidated the hint rather than re-anchoring it'
  )

  await unreplicate(streams)
  await b.close()

  const c = await createCore(a.key)
  await c.ready()
  t.teardown(() => c.close())

  t.is(c.length, 7)
  t.is(c.tailContiguousLength, 0)
  t.is(c.tailContiguousLength, bruteForceTail(c), 'matches a from scratch count')
})

test('tailContiguousLength - an audit that drops bits clears the stored hint', async function (t) {
  const createCore = await createStored(t)

  const a = await createCore()
  await a.ready()
  await a.append(['0', '1', '2', '3'])
  t.is(a.tailContiguousLength, 4)

  const tx = a.core.state.storage.write()
  tx.deleteBlock(3)
  await tx.flush()

  const stats = await a.core.audit({ tree: false, blocks: false, bitfield: true })
  t.is(stats.droppedBits, 1)
  t.is(a.tailContiguousLength, 0)

  const stored = await storedHints(a)
  t.is(stored.hints.tailContiguousLength, 0, 'the repair invalidated the stored hint')

  await a.close()

  const b = await createCore()
  await b.ready()
  t.teardown(() => b.close())

  t.is(b.tailContiguousLength, 0, 'the dropped head is not claimed after a reopen')
  t.is(b.tailContiguousLength, bruteForceTail(b), 'matches a from scratch count')
})

test('tailContiguousLength - writing the hint does not clobber the other hints', async function (t) {
  const core = await create(t)

  await core.append(['0', '1', '2', '3', '4'])

  // append gates on recovering, so set it only for the clear/truncate paths
  core.core.header.hints.recovering = 3

  t.is(core.core.hintsPayload().recovering, 3, 'every hints write goes through the shared payload')

  await core.clear(0)

  let stored = await storedHints(core)
  t.is(stored.hints.recovering, 3, 'clear preserves recovering')

  await core.truncate(3)

  stored = await storedHints(core)
  t.is(stored.hints.recovering, 3, 'truncate preserves recovering')
  t.is(stored.hints.remoteContiguousLength, 0)
})

test('tailContiguousLength - a read only replica persists the tail on close', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7', '8', '9'])

  const createCore = await createStored(t)

  const b = await createCore(a.key)
  await b.ready()

  replicate(a, b, t)
  await b.download({ start: 1, end: 10 }).done()

  // only a read materialises the tail here, and reads cannot flush on their own
  t.is(b.tailContiguousLength, 9)
  t.ok(b.core.hintsChanged, 'the scan marked the hint dirty')

  await b.close()
  t.absent(b.core.hintsChanged, 'close unmarked as dirty')

  const c = await createCore(a.key)
  await c.ready()
  t.teardown(() => c.close())

  const stored = await storedHints(c)
  t.is(stored.hints.tailContiguousLength, 9, 'pending tailContiguousLength was persisted on close')

  const scans = trackScans(c)

  t.is(c.tailContiguousLength, 9)
  t.alike(scans, [], 'closing flushed the materialised tail, so the reopen does not scan')
})

test('tailContiguousLength - closing a clean core writes nothing', async function (t) {
  const createCore = await createStored(t)

  const a = await createCore()
  await a.ready()
  await a.append(['0', '1', '2'])
  t.is(a.tailContiguousLength, 3)

  // the append already flushed, so close has nothing left to do
  t.is(a.core.hintsChanged, false)

  let writes = 0
  const storage = a.core.state.storage
  const write = storage.write.bind(storage)
  storage.write = function () {
    writes++
    return write()
  }

  await a.close()
  t.is(writes, 0, 'close does not write when the hints are already clean')
})

test('tailContiguousLength - a lost flush after a download does not pin the hint low', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7'])

  const createCore = await createStored(t)

  // download the tail [5, 8) and close cleanly so the hint lands
  const b = await createCore(a.key)
  await b.ready()
  const first = replicate(a, b, t, { teardown: false })
  await b.download({ start: 5, end: 8 }).done()
  t.is(b.tailContiguousLength, 3, 'the run is [5, 8)')
  await unreplicate(first)
  await b.close()

  // reopen, fill the hole at 4, then lose the deferred flush to a crash
  const c = await createCore(a.key)
  await c.ready()
  t.is((await storedHints(c)).hints.tailContiguousLength, 3, 'the clean close persisted 3')

  const second = replicate(a, c, t, { teardown: false })
  t.is(c.tailContiguousLength, 3, 'seeded from the stored hint')

  dropDeferredHintFlushes(c)
  await c.download({ start: 4, end: 5 }).done()
  t.is(c.tailContiguousLength, 4, 'the run extended to [4, 8) in memory')

  await unreplicate(second)
  await c.close()

  // the bits for block 4 are durable but the hint still says 3, so seeding has to
  // extend the stored run backwards rather than trust its length
  const d = await createCore(a.key)
  await d.ready()
  t.teardown(() => d.close())

  t.is((await storedHints(d)).hints.tailContiguousLength, 3, 'the stale hint survived')
  t.is(d.core.bitfield.get(4), true, 'the block 4 bit survived')
  t.is(d.tailContiguousLength, 4, 'the reopen corrects the short hint')
  t.is(d.tailContiguousLength, bruteForceTail(d), 'matches a from scratch count')
})

// counts the tail straight off the bitfield, independent of the cached interval
function bruteForceTail(core) {
  let n = 0
  for (let i = core.length - 1; i >= 0; i--) {
    if (!core.core.bitfield.get(i)) break
    n++
  }
  return n
}

async function storedHints(core) {
  const rx = core.core.state.storage.read()
  const hints = rx.getHints()
  const head = rx.getHead()

  rx.tryFlush()

  const [h, t] = await Promise.all([hints, head])
  return { hints: h, length: t ? t.length : 0 }
}

// the deferred flushHints runs in its own transaction, so a crash can always drop
// it. Stubbing it out is exactly that crash window.
function dropDeferredHintFlushes(core) {
  core.core.flushHints = function () {
    this.hintsChanged = false
    return Promise.resolve()
  }
}
