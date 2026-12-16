const test = require('brittle')
const b4a = require('b4a')

const { create, replicate, unreplicate } = require('./helpers')

test('basic read stream', async function (t) {
  const core = await create(t)

  const expected = ['hello', 'world', 'verden', 'welt']

  await core.append(expected)

  for await (const data of core.createReadStream()) {
    t.alike(b4a.toString(data), expected.shift())
  }

  t.is(expected.length, 0)
})

test('read stream with start / end', async function (t) {
  const core = await create(t)

  const datas = ['hello', 'world', 'verden', 'welt']

  await core.append(datas)

  {
    const expected = datas.slice(1)

    for await (const data of core.createReadStream({ start: 1 })) {
      t.alike(b4a.toString(data), expected.shift())
    }

    t.is(expected.length, 0)
  }

  {
    const expected = datas.slice(2, 3)

    for await (const data of core.createReadStream({ start: 2, end: 3 })) {
      t.alike(b4a.toString(data), expected.shift())
    }

    t.is(expected.length, 0)
  }
})

test('read stream with end and live (live should be ignored)', async function (t) {
  const core = await create(t)

  const initial = ['alpha', 'beta', 'gamma', 'delta', 'epsilon']

  await core.append(initial)

  const expected = ['alpha', 'beta', 'gamma']

  const stream = core.createReadStream({ end: 3, live: true })
  const collected = []

  for await (const data of stream) {
    collected.push(b4a.toString(data))
  }

  t.alike(collected, expected)
})

test('basic write+read stream', async function (t) {
  const core = await create(t)

  const expected = ['hello', 'world', 'verden', 'welt']

  const ws = core.createWriteStream()

  for (const data of expected) ws.write(data)
  ws.end()

  await new Promise((resolve) => ws.on('finish', resolve))

  for await (const data of core.createReadStream()) {
    t.alike(b4a.toString(data), expected.shift())
  }

  t.is(expected.length, 0)
})

test('basic byte stream', async function (t) {
  const core = await create(t)

  const expected = ['hello', 'world', 'verden', 'welt']

  await core.append(expected)

  for await (const data of core.createByteStream()) {
    t.alike(b4a.toString(data), expected.shift())
  }

  t.is(expected.length, 0)
})

test('basic byte stream w/ empty buffers', async function (t) {
  const core = await create(t)

  // 'end' enforces that it attempts to decode the previous blocks even though they dont contribute to byte length
  const expected = ['hello', 'world', '', b4a.alloc(0), 'end']

  await core.append(expected)

  t.is(core.length, expected.length, 'all blocks appended')
  for await (const data of core.createByteStream()) {
    const r = expected.shift()
    t.alike(b4a.toString(data), typeof r === 'string' ? r : b4a.toString(r))
  }

  t.is(expected.length, 0)
})

test('basic byte stream with byteOffset / byteLength', async function (t) {
  const core = await create(t)

  await core.append(['hello', 'world', 'verden', 'welt'])

  const opts = { byteOffset: 5, byteLength: 11 }
  const expected = ['world', 'verden']

  for await (const data of core.createByteStream(opts)) {
    t.alike(b4a.toString(data), expected.shift())
  }

  t.is(expected.length, 0)
})

test('basic byte stream with byteOffset / byteLength of a core that has valueEncoding', async function (t) {
  const core = await create(t, { valueEncoding: 'utf8' })

  await core.append(['hello', 'world', 'verden', 'welt'])

  const opts = { byteOffset: 5, byteLength: 11 }
  const expected = ['world', 'verden']

  for await (const data of core.createByteStream(opts)) {
    t.ok(b4a.isBuffer(data))
    t.alike(b4a.toString(data), expected.shift())
  }

  t.is(expected.length, 0)
})

test('byte stream with lower byteLength than byteOffset', async function (t) {
  const core = await create(t)

  await core.append(['hello', 'world', 'verden', 'welt'])

  const opts = { byteOffset: 10, byteLength: 6 }
  const expected = ['verden']

  for await (const data of core.createByteStream(opts)) {
    t.alike(b4a.toString(data), expected.shift())
  }

  t.is(expected.length, 0)
})

test('basic byte stream with custom byteOffset but default byteLength', async function (t) {
  const core = await create(t)

  await core.append(['hello', 'world', 'verden', 'welt'])

  const opts = { byteOffset: 10 }
  const expected = ['verden', 'welt']

  for await (const data of core.createByteStream(opts)) {
    t.alike(b4a.toString(data), expected.shift())
  }

  t.is(expected.length, 0)
})

test('byte stream with timeout', async function (t) {
  const a = await create(t)
  await a.append(['hello', 'world'])

  const b = await create(t, a.key)

  const stream = b.createByteStream({ byteLength: 10, timeout: 1 })

  await t.exception(async () => {
    for await (const data of stream) t.fail('should not read ' + data)
  }, /REQUEST_TIMEOUT/)
})

test('byte stream with wait: false ends at a missing block', async function (t) {
  const a = await create(t)
  await a.append(['hello', 'world'])

  const b = await create(t, a.key)
  const s = replicate(a, b, t)

  await b.get(0)
  unreplicate(s)

  const expected = ['hello']

  for await (const data of b.createByteStream({ byteLength: 10, wait: false })) {
    t.alike(b4a.toString(data), expected.shift())
  }

  t.is(expected.length, 0)
})

test('byte stream with wait: false ends when byteOffset cannot be found', async function (t) {
  const a = await create(t)
  await a.append(['hello', 'world'])

  const b = await create(t, a.key)

  let count = 0
  for await (const data of b.createByteStream({ byteOffset: 5, byteLength: 5, wait: false })) {
    t.fail('should not read ' + data)
    count++
  }

  t.is(count, 0)
})

test('byte stream with wait: false does not wait for peers on open', async function (t) {
  const a = await create(t)
  await a.append(['hello', 'world'])

  const b = await create(t, a.key)

  const done = b.findingPeers()
  t.teardown(done)

  const read = (async () => {
    let count = 0
    for await (const data of b.createByteStream({ wait: false })) {
      t.fail('should not read ' + data)
      count++
    }
    return count
  })()

  const timeout = new Promise((resolve) => setTimeout(resolve, 500, 'timed out'))

  t.is(await Promise.race([read, timeout]), 0)
})

test('byte stream with wait: false does not prefetch', async function (t) {
  const a = await create(t)
  await a.append(['hello', 'world', 'verden', 'welt'])

  const b = await create(t, a.key)
  replicate(a, b, t)

  await b.get(0)

  const chunks = []
  for await (const data of b.createByteStream({ byteLength: 5, wait: false })) chunks.push(data)
  t.alike(b4a.concat(chunks), b4a.from('hello'))

  await new Promise((resolve) => setTimeout(resolve, 200))

  t.is(await b.has(1), false)
})
