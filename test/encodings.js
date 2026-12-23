const test = require('brittle')
const b4a = require('b4a')
const { create } = require('./helpers')

test('encodings - supports built ins', async function (t) {
  const a = await create(t, null, { valueEncoding: 'json' })

  await a.append({ hello: 'world' })
  t.alike(await a.get(0), { hello: 'world' })
  t.alike(await a.get(0, { valueEncoding: 'utf-8' }), '{"hello":"world"}')
})

test('encodings - supports custom encoding', async function (t) {
  const a = await create(t, null, {
    valueEncoding: {
      encode() {
        return b4a.from('foo')
      },
      decode() {
        return 'bar'
      }
    }
  })

  await a.append({ hello: 'world' })
  t.is(await a.get(0), 'bar')
  t.alike(await a.get(0, { valueEncoding: 'utf-8' }), 'foo')
})

test('encodings - supports custom batch encoding', async function (t) {
  const a = await create(t, null, {
    encodeBatch: (batch) => {
      return [b4a.from(batch.join('-'))]
    },
    valueEncoding: 'utf-8'
  })
  await a.append(['a', 'b', 'c'])
  await a.append(['d', 'e'])
  await a.append('f')

  t.is(await a.get(0), 'a-b-c')
  t.is(await a.get(1), 'd-e')
  t.is(await a.get(2), 'f')
})

test('encodings - append pre-encoded buffer on encrypted core', async function (t) {
  const encryption = { key: b4a.alloc(32, 'hello world') }

  const jsonCore = await create(t, null, { valueEncoding: 'json', encryption })
  await jsonCore.append({ hello: 'world' })
  await jsonCore.append(b4a.from(JSON.stringify({ hello: 'buffer' })))
  t.alike(await jsonCore.get(0), { hello: 'world' })
  t.alike(await jsonCore.get(1), { hello: 'buffer' })

  const utf8Core = await create(t, null, { valueEncoding: 'utf-8', encryption })
  await utf8Core.append('hello')
  await utf8Core.append(b4a.from('buffer'))
  t.is(await utf8Core.get(0), 'hello')
  t.is(await utf8Core.get(1), 'buffer')
})
