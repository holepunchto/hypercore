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

async function storedTail(core) {
  const [info] = await core.core.db.getInfos([core.discoveryKey])
  return info.hints.tailContiguousLength
}

async function waitForWrites(core) {
  await core.state.mutex.lock()
  core.state.mutex.unlock()
}

test('tailContiguousLength - repeated reads and sessions reuse the first scan', async function (t) {
  const core = await create(t)

  const scans = trackScans(core)

  await core.append(['a', 'b', 'c', 'd', 'e'])

  t.is(core.tailContiguousLength, 5)
  t.alike(scans, [{ method: 'lastUnset', position: 4 }])

  t.is(core.tailContiguousLength, 5)
  t.is(scans.length, 1, 'repeated reads do not rescan the tail')

  const named = core.session({ name: 'reader' })
  await named.ready()

  const snap = core.snapshot()
  await snap.ready()

  t.is(named.tailContiguousLength, 5)
  t.is(snap.tailContiguousLength, 5)
  t.is(scans.length, 1, 'sessions share the core cache')

  await named.close()
  await snap.close()
})

test('tailContiguousLength - downloads only scan before the written tail', async function (t) {
  const a = await create(t)
  await a.append(['0', '1', '2', '3', '4', '5', '6', '7'])

  const b = await create(t, a.key)
  replicate(a, b, t)

  await b.download({ start: 5, end: 8 }).done()

  t.is(await storedTail(b), 3, 'the sparse download stores its tail')

  const scans = trackScans(b)
  t.is(b.tailContiguousLength, 3)
  t.alike(scans, [], 'the persisted write already scanned the downloaded tail')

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
  t.is(scans.length, 0, 'unrelated earlier blocks do not scan the known tail')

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
  t.is(await storedTail(b), 7, 'the boundary download updates the stored tail')
  t.is(b.tailContiguousLength, 7, 'the tail now reaches block 1, block 0 is still missing')
  t.alike(
    scans,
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

  t.is(await storedTail(b), 5, 'the full download stores its tail')
  t.is(b.tailContiguousLength, 5)

  const scans = trackScans(b)

  const appended = once(b, 'append')
  await a.append('5')
  await appended
  await waitForWrites(b)

  t.is(b.length, 6)
  t.is(await storedTail(b), 0, 'head-only growth stores an empty tail')
  t.is(b.tailContiguousLength, 0)
  t.is(scans.length, 0, 'a missing newest block does not rescan the retained tail')

  const downloads = []
  b.on('download', (index) => downloads.push([index, b.tailContiguousLength]))
  await b.get(5)

  t.is(await storedTail(b), 6, 'fetching the last block stores the extended tail')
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
  const scans = trackScans(b)
  await a.truncate(4)
  await truncated

  t.is(b.length, 4)
  t.is(b.fork, a.fork)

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

  t.is(await storedTail(core), 5, 'the draft truncate leaves the stored tail')
  await atom.flush()
  t.is(await storedTail(core), 3, 'the atomic truncate stores the committed tail')
  t.alike(truncateTails, [3], 'the truncate event sees the committed tail')
  t.is(core.tailContiguousLength, 3)

  await atomic.close()

  const atom2 = core.state.storage.createAtom()
  const atomic2 = core.session({ atom: atom2 })

  await atomic2.append('f')
  t.is(core.tailContiguousLength, 3, 'a draft append is not visible on the default core')

  const appendTails = []
  core.once('append', () => appendTails.push(core.tailContiguousLength))

  t.is(await storedTail(core), 3, 'the draft append leaves the stored tail')
  await atom2.flush()
  t.is(await storedTail(core), 4, 'the atomic append stores the committed tail')
  t.alike(appendTails, [4], 'the append event sees the committed tail')
  t.is(core.tailContiguousLength, 4)

  await atomic2.close()
})

test('tailContiguousLength - a reopened sparse core scans on open then reuses', async function (t) {
  const createCore = await createStored(t)

  const a = await createCore()
  await a.ready()
  await a.append(['0', '1', '2', '3', '4', '5'])
  await a.clear(1)

  const tx = a.core.storage.write()
  tx.setHints({ ...a.core.header.hints, tailContiguousLength: 0 })
  await tx.flush()
  await a.close()

  const b = await createCore()
  await b.ready()
  t.teardown(() => b.close())

  const scans = trackScans(b)

  t.is(await storedTail(b), 4, 'reopen corrects the persisted tail before the live getter')
  t.is(b.tailContiguousLength, 4)
  t.alike(scans, [], 'the reopen scan primes the cache')
})

test('tailContiguousLength - persists the tail hint across operations and reopen', async function (t) {
  const createCore = await createStored(t)

  const a = await createCore()
  await a.ready()
  await a.append(['0', '1', '2', '3', '4'])

  t.is(await storedTail(a), 5, 'append stores the contiguous tail')

  await a.clear(3)
  t.is(await storedTail(a), 1, 'clearing a hole in the tail updates the hint')

  await a.append(['5'])
  t.is(a.contiguousLength, 3, 'the prefix stays at the cleared block')
  t.is(await storedTail(a), 2, 'a sparse append stores the extended tail')

  await a.truncate(3)
  t.is(await storedTail(a), 3, 'truncation stores the retained prefix')

  await a.close()

  const b = await createCore()
  await b.ready()
  t.teardown(() => b.close())

  t.is(await storedTail(b), 3, 'reopening preserves the stored tail')
  t.is(b.tailContiguousLength, 3, 'the live tail matches after reopen')
})

test('tailContiguousLength - same-key overwrite resets the stored tail', async function (t) {
  const createCore = await createStored(t)

  const a = await createCore()
  await a.ready()
  await a.append(['0', '1', '2', '3', '4'])
  t.is(await storedTail(a), 5)
  const key = a.key
  await a.close()

  const b = await createCore(key, { overwrite: true })
  await b.ready()
  t.teardown(() => b.close())

  t.is(b.length, 0, 'the overwritten core is empty')
  t.is(await storedTail(b), 0, 'same-key overwrite resets the stored tail')
})

test('tailContiguousLength - fresh cores store a zero hint', async function (t) {
  const writer = await create(t)
  t.is(await storedTail(writer), 0, 'a fresh writer stores a zero hint')

  const replica = await create(t, writer.key, { compat: false })
  t.is(replica.manifest, null, 'the replica has no manifest')
  t.is(await storedTail(replica), 0, 'a fresh key-only replica stores a zero hint')
})
