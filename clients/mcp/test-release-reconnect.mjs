import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import vm from 'node:vm'

const clientPath = new URL('./index.mjs', import.meta.url)
const source = readFileSync(clientPath, 'utf8').replace(/^#!.*\n/, '').replace(/^import[\s\S]*?;\n/gm, '')

async function fixture(env = {}) {
  const requests = [], connections = [], connectionOptions = [], handlers = new Map()
  const options = { connectFailures: 0, releaseError: 'profile_save_failed', extendStatus: 200, extendDetail: null }
  let acquired = 0
  const response = (status, body) => ({
    status, ok: status >= 200 && status < 300,
    json: async () => body, text: async () => JSON.stringify(body), headers: { get: () => null },
  })
  const sandbox = vm.createContext({
    Server: class {
      setRequestHandler(schema, handler) { handlers.set(schema, handler) }
      async connect() {}
    },
    StdioServerTransport: class {},
    CallToolRequestSchema: 'call', ListToolsRequestSchema: 'list',
    process: {
      env: { BROWSER_POOL_URL: 'https://allocator.example.test', BROWSER_TOKEN: 'synthetic-id:synthetic-secret', BROWSER_POOL_IDLE_RELEASE_MS: '0', ...env },
      on() {}, exit(code) { throw new Error(`Unexpected process exit ${code}`) },
    },
    console: { error() {} },
    homedir: () => '/synthetic-home', join: (...parts) => parts.join('/'),
    existsSync() { throw new Error('Credential filesystem access forbidden') },
    readFileSync() { throw new Error('Credential filesystem access forbidden') },
    setInterval: () => ({ unref() {} }), clearInterval() {}, setTimeout,
    fetch: async (url, init = {}) => {
      assert.ok(url.startsWith('https://allocator.example.test/'))
      assert.equal(init.headers['CF-Access-Client-Id'], 'synthetic-id')
      assert.equal(init.headers['CF-Access-Client-Secret'], 'synthetic-secret')
      const path = new URL(url).pathname
      const body = init.body ? JSON.parse(init.body) : null
      requests.push({ path, body })
      if (path === '/acquire') {
        acquired++
        return response(200, { lease_id: `lease-${acquired}`, pod: `native-${acquired}`,
          cdp_url: `https://cdp-${acquired}.example.test`, view_url: `https://viewer-${acquired}.example.test`,
          expires_at: '2099-01-01T00:00:00Z' })
      }
      if (path.startsWith('/viewers/')) return response(200, { viewers: 0 })
      if (path === '/release') return options.releaseError
        ? response(409, { detail: { error: options.releaseError, lease_preserved: true } })
        : response(200, { released: true })
      if (path === '/extend') return response(options.extendStatus, options.extendStatus === 200
        ? { lease_id: body.lease_id, expires_at: '2099-01-01T00:00:00Z' }
        : { detail: options.extendDetail })
      throw new Error(`Unexpected allocator route ${path}`)
    },
    chromium: {
      async connectOverCDP(url, { headers, noDefaults }) {
        assert.equal(headers['CF-Access-Client-Id'], 'synthetic-id')
        assert.equal(headers['CF-Access-Client-Secret'], 'synthetic-secret')
        connections.push(url)
        connectionOptions.push({ noDefaults })
        if (options.connectFailures > 0) {
          options.connectFailures--
          throw new Error('synthetic CDP transport unavailable')
        }
        const id = /^https:\/\/cdp-(\d+)\.example\.test$/.exec(url)?.[1]
        assert.ok(id, `Unexpected CDP URL ${url}`)
        let connected = true
        const page = { url: () => `https://session-${id}.example.test/` }
        return { isConnected: () => connected, close: async () => { connected = false },
          contexts: () => [{ pages: () => [page] }] }
      },
    },
  })
  const state = await new vm.Script(`(async () => {\n${source}\nreturn () => ({leaseId: lease?.lease_id, browserIsNull: browser === null});\n})()`, { filename: clientPath.pathname }).runInContext(sandbox)
  const call = async (name, args = {}) => {
    const result = await handlers.get('call')({ params: { name, arguments: args } })
    return result.isError ? { isError: true, error: result.content[0].text } : JSON.parse(result.content[0].text)
  }
  return { options, requests, connections, connectionOptions, state, call,
    requestsFor: path => requests.filter(request => request.path === path) }
}

async function refuseRelease(f, error = 'profile_save_failed') {
  assert.equal((await f.call('browser_get_url')).url, 'https://session-1.example.test/')
  f.options.releaseError = error
  const release = await f.call('browser_release', { save_as: 'synthetic-profile' })
  assert.equal(release.released, false)
  assert.equal(release.error, error)
  assert.equal(release.lease_id, 'lease-1')
  assert.equal(f.state().browserIsNull, true)
  assert.equal(f.state().leaseId, 'lease-1')
  assert.equal(f.requestsFor('/release')[0].body.save_as, 'synthetic-profile')
}

test('an unconfigured client inherits the allocator tier instead of forcing CPU', async () => {
  const f = await fixture()
  await f.call('browser_get_url')
  assert.equal(Object.hasOwn(f.requestsFor('/acquire')[0].body, 'tier'), false)
})

test('an explicitly configured tier remains in the acquire request', async () => {
  const f = await fixture({ BROWSER_POOL_TIER: 'native-gpu' })
  await f.call('browser_get_url')
  assert.equal(f.requestsFor('/acquire')[0].body.tier, 'native-gpu')
})

test('CDP attachment preserves the remote managed download directory', async () => {
  const f = await fixture()
  await f.call('browser_get_url')
  assert.equal(f.connectionOptions[0].noDefaults, true)
})

for (const refusal of ['profile_save_failed', 'viewer_attached']) {
  test(`${refusal} reconnects the retained lease even after teardown clears its browser handle`, async () => {
    const f = await fixture()
    await refuseRelease(f, refusal)
    assert.equal((await f.call('browser_get_url')).url, 'https://session-1.example.test/')
    assert.equal(f.state().leaseId, 'lease-1')
    assert.equal(f.requestsFor('/acquire').length, 1)
    assert.deepEqual(f.requestsFor('/extend').map(request => request.body.lease_id), ['lease-1'])
    assert.equal(f.requestsFor('/release').length, 1)
    assert.deepEqual(f.connections, ['https://cdp-1.example.test', 'https://cdp-1.example.test'])
  })
}

test('a transient reconnect failure preserves the lease for another retry without releasing it', async () => {
  const f = await fixture()
  await refuseRelease(f)
  f.options.connectFailures = 1
  const failed = await f.call('browser_get_url')
  assert.equal(failed.isError, true)
  assert.match(failed.error, /synthetic CDP transport unavailable/)
  assert.equal(f.state().leaseId, 'lease-1')
  assert.equal(f.requestsFor('/acquire').length, 1)
  assert.equal(f.requestsFor('/release').length, 1)
  assert.equal((await f.call('browser_get_url')).url, 'https://session-1.example.test/')
  assert.deepEqual(f.requestsFor('/extend').map(request => request.body.lease_id), ['lease-1', 'lease-1'])
  assert.equal(f.requestsFor('/acquire').length, 1)
  assert.equal(f.requestsFor('/release').length, 1)
  assert.deepEqual(f.connections, Array(3).fill('https://cdp-1.example.test'))
})

test('only an explicit lease_not_found response permits acquiring a replacement lease', async () => {
  const f = await fixture()
  await refuseRelease(f)
  f.options.extendStatus = 404
  f.options.extendDetail = 'lease_not_found'
  assert.equal((await f.call('browser_get_url')).url, 'https://session-2.example.test/')
  assert.equal(f.state().leaseId, 'lease-2')
  assert.deepEqual(f.requestsFor('/extend').map(request => request.body.lease_id), ['lease-1'])
  assert.equal(f.requestsFor('/acquire').length, 2)
  assert.equal(f.requestsFor('/release').length, 1)
  assert.deepEqual(f.connections, ['https://cdp-1.example.test', 'https://cdp-2.example.test'])
})

for (const [status, detail] of [[404, 'Not Found'], [503, 'unavailable'], [409, { error: 'max_session_exceeded' }]]) {
  test(`an ambiguous extend response (${status}) does not discard the retained lease`, async () => {
    const f = await fixture()
    await refuseRelease(f)
    f.options.extendStatus = status
    f.options.extendDetail = detail
    assert.equal((await f.call('browser_get_url')).url, 'https://session-1.example.test/')
    assert.equal(f.state().leaseId, 'lease-1')
    assert.equal(f.requestsFor('/acquire').length, 1)
    assert.equal(f.requestsFor('/release').length, 1)
    assert.deepEqual(f.requestsFor('/extend').map(request => request.body.lease_id), ['lease-1'])
  })
}

test('normal lazy acquire and an explicit profile switch keep their existing behavior', async () => {
  const f = await fixture()
  assert.equal(f.requests.length, 0)
  await f.call('browser_get_url')
  await f.call('browser_get_url')
  assert.equal(f.requestsFor('/acquire').length, 1)
  assert.equal(f.requestsFor('/extend').length, 0)
  f.options.releaseError = null
  const switched = await f.call('browser_load_profile', { name: 'other-synthetic-profile' })
  assert.equal(switched.loaded, true)
  assert.equal(switched.lease_id, 'lease-2')
  assert.equal(f.requestsFor('/acquire')[1].body.profile, 'other-synthetic-profile')
  assert.equal(f.requestsFor('/release').length, 1)
  assert.equal(f.requestsFor('/extend').length, 0)
})
