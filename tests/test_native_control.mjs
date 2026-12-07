import test from 'node:test'
import assert from 'node:assert/strict'
import http from 'node:http'
import fs from 'node:fs/promises'
import { spawn, execFileSync } from 'node:child_process'
import { once } from 'node:events'
import { fileURLToPath } from 'node:url'

const sidecar = fileURLToPath(new URL('../scripts/control-sidecar.mjs', import.meta.url))

async function listen(server, endpoint) {
  server.listen(endpoint)
  await once(server, 'listening')
  return server.address()
}

async function fixture(t, options = {}) {
  const root = await fs.mkdtemp('/tmp/bp-native-control-')
  const profile = `${root}/profile`
  await fs.mkdir(`${profile}/Default`, { recursive: true })
  await fs.writeFile(`${profile}/Default/Preferences`, '{"synthetic":"saved-state"}')
  const calls = []
  let alive = true
  let cookies = options.cookies || []
  let versionReads = 0
  let legacyVersionPolls = 0
  let legacyRestartPending = false
  let notifyPause
  const paused = new Promise(resolve => { notifyPause = resolve })
  const supervisor = http.createServer(async (req, res) => {
    for await (const chunk of req) {}
    calls.push(req.url)
    res.setHeader('Content-Type', 'application/json')
    if (options.reject === req.url) {
      res.writeHead(503).end('{"error":"synthetic-worker-failure","reason":"tunnel_process_exited"}')
      return
    }
    if (req.url === '/pause') {
      alive = false
      cookies = cookies.filter(cookie => !cookie.session)
      notifyPause()
      if (options.pauseDelayMs) await new Promise(resolve => setTimeout(resolve, options.pauseDelayMs))
      if (options.removeProfileOnPause) await fs.rm(profile, { recursive: true })
      res.end(JSON.stringify({ paused: true, chrome_down: true }))
    } else if (req.url === '/resume') {
      alive = !options.deadAfterResume
      res.end('{"ready":true}')
    } else if (req.url === '/viewer') {
      res.end('{"view_url":"https://synthetic-view.trycloudflare.com"}')
    } else if (req.url === '/reset') {
      cookies = []
      alive = !options.deadAfterReset
      res.end(JSON.stringify({ clean: !options.dirtyReset, wiped: true, generation: 2 }))
    } else {
      res.writeHead(404).end('{}')
    }
  })
  const socket = `${root}/worker.sock`
  await listen(supervisor, socket)
  const cdp = http.createServer(async (req, res) => {
    res.setHeader('Content-Type', 'application/json')
    if (req.method === 'POST' && req.url === '/rpc') {
      const chunks = []
      for await (const chunk of req) chunks.push(chunk)
      const message = JSON.parse(Buffer.concat(chunks))
      if (message.method === 'Storage.getCookies') {
        if (options.dropCookieReply) return
        if (options.disconnectCookieRead) {
          res.end('{"disconnect":true}')
          return
        }
        res.end(JSON.stringify({ result: { cookies } }))
      } else if (message.method === 'Storage.setCookies') {
        const incoming = message.params.cookies
        for (const cookie of incoming) {
          cookies = cookies.filter(old => old.name !== cookie.name || old.domain !== cookie.domain)
          cookies.push({ ...cookie, session: !(cookie.expires > 0) })
        }
        res.end('{"result":{}}')
      } else if (message.method === 'Browser.close' && options.native === false) {
        alive = false
        cookies = cookies.filter(cookie => !cookie.session)
        legacyRestartPending = true
        legacyVersionPolls = 0
        res.end('{"disconnect":true}')
      } else {
        res.end('{"error":{"code":-32601,"message":"unexpected synthetic CDP method"}}')
      }
      return
    }
    versionReads++
    if (legacyRestartPending && ++legacyVersionPolls >= 2) {
      alive = !options.deadAfterResume
      legacyRestartPending = false
    }
    if (options.dropVersionReplyOnce && versionReads === 1) return
    res.writeHead(alive ? 200 : 503).end(JSON.stringify({
      Browser: 'synthetic', webSocketDebuggerUrl: `ws://127.0.0.1:${cdp.address().port}/rpc`,
    }))
  })
  const cdpAddress = await listen(cdp, { host: '127.0.0.1', port: 0 })
  const reservation = http.createServer()
  const address = await listen(reservation, { host: '127.0.0.1', port: 0 })
  await new Promise(resolve => reservation.close(resolve))
  const child = spawn(process.execPath, ['--import', new URL('./fixtures/cdp-websocket.mjs', import.meta.url).href, sidecar], {
    env: { ...process.env, CONTROL_PORT: String(address.port), CONTROL_HOST: '127.0.0.1',
      CDP_BASE: `http://127.0.0.1:${cdpAddress.port}`, PROFILE_ROOT: profile,
      CONTROL_CDP_TIMEOUT_MS: String(options.cdpTimeout || 1000),
      CDP_FIXTURE_NEVER_OPEN: options.neverOpen ? '1' : '',
      X11_SOCKET: `${root}/absent-x11.sock`, WORKER_CONTROL_SOCKET: options.native === false ? '' : socket },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let errors = ''
  child.stderr.on('data', chunk => { errors += chunk })
  t.after(async () => {
    if (child.exitCode === null) {
      const exited = once(child, 'exit')
      child.kill('SIGTERM')
      await exited
    }
    await Promise.all([supervisor, cdp].map(server => new Promise(resolve => {
      server.closeAllConnections()
      server.close(resolve)
    })))
    await fs.rm(root, { recursive: true, force: true })
  })
  await Promise.race([
    once(child.stdout, 'data'),
    once(child, 'exit').then(() => { throw new Error(`sidecar exited: ${errors}`) }),
  ])
  const request = (path, body = {}, headers = {}) => new Promise((resolve, reject) => {
    const req = http.request({ hostname: '127.0.0.1', port: address.port, path,
      method: 'POST', headers: { 'Content-Type': 'application/json', ...headers } }, res => {
      const chunks = []
      res.on('data', chunk => chunks.push(chunk))
      res.on('error', reject)
      res.on('end', () => resolve(new Response(Buffer.concat(chunks), { status: res.statusCode, headers: res.headers })))
    })
    req.setTimeout(5000, () => req.destroy(new Error('test request deadline')))
    req.on('error', reject)
    req.end(JSON.stringify(body))
  })
  return { request, calls, profile, paused, cookies: () => cookies }
}

for (const headers of [{ Origin: 'https://untrusted.example.test' }, { Origin: 'null' }, { Host: 'untrusted.example.test' }]) {
  test(`native loopback control rejects browser-origin or rebinding requests ${JSON.stringify(headers)}`, async t => {
    const f = await fixture(t)
    const response = await f.request('/wipe', {}, headers)
    assert.equal(response.status, 403)
    assert.deepEqual(f.calls, [])
  })
}

test('native viewer returns the worker-owned lease link', async t => {
  const f = await fixture(t)
  const response = await f.request('/viewer')
  assert.equal(response.status, 200)
  assert.equal((await response.json()).view_url, 'https://synthetic-view.trycloudflare.com')
  assert.deepEqual(f.calls, ['/viewer'])
})

test('native viewer failure is not reported as a usable link', async t => {
  const f = await fixture(t, { reject: '/viewer' })
  const response = await f.request('/viewer')
  assert.equal(response.status, 500)
  const body = await response.json()
  assert.equal(body.view_url, undefined)
  assert.equal(body.reason, 'tunnel_process_exited')
})

test('legacy sidecar does not expose the native viewer endpoint', async t => {
  const f = await fixture(t, { native: false })
  assert.equal((await f.request('/viewer')).status, 404)
  assert.deepEqual(f.calls, [])
})

test('native wipe resets the worker and verifies restarted CDP', async t => {
  const f = await fixture(t)
  const response = await f.request('/wipe')
  assert.equal(response.status, 200)
  const body = await response.json()
  assert.equal(body.clean, true)
  assert.equal(body.generation, 2)
  assert.deepEqual(f.calls, ['/reset'])
})

test('native wipe never reports clean when reset fails', async t => {
  const f = await fixture(t, { reject: '/reset' })
  const response = await f.request('/wipe')
  assert.equal(response.status, 500)
  assert.match((await response.json()).error, /503/)
})

test('native wipe retains a negative cleanup result', async t => {
  const f = await fixture(t, { dirtyReset: true })
  const body = await (await f.request('/wipe')).json()
  assert.equal(body.clean, false)
  assert.deepEqual(f.calls, ['/reset'])
})

test('native wipe cannot mark a stopped browser clean', async t => {
  const f = await fixture(t, { deadAfterReset: true })
  const body = await (await f.request('/wipe')).json()
  assert.equal(body.clean, false)
  assert.deepEqual(f.calls, ['/reset'])
})

test('native snapshot and restore preserve state through explicit pause/resume', async t => {
  const f = await fixture(t)
  const response = await f.request('/snapshot')
  assert.equal(response.status, 200)
  const snapshot = await response.json()
  assert.equal(snapshot.schema, 'browser-pool/profile-tar@v1')
  assert.ok(snapshot.paths.includes('Default/Preferences'))
  assert.deepEqual(f.calls, ['/pause', '/resume'])
  await fs.writeFile(`${f.profile}/Default/Preferences`, '{"synthetic":"changed"}')
  const restored = await f.request('/restore', { tar_b64: snapshot.tar_b64 })
  assert.equal(restored.status, 200)
  assert.equal((await restored.json()).restored, true)
  assert.equal(await fs.readFile(`${f.profile}/Default/Preferences`, 'utf8'), '{"synthetic":"saved-state"}')
  assert.deepEqual(f.calls, ['/pause', '/resume', '/pause', '/resume'])
})

test('native snapshot preserves session cookies in the source and restored profile', async t => {
  const session = { name: 'synthetic-session', value: 'fixture-only', domain: 'example.test',
    path: '/', secure: true, httpOnly: true, session: true, expires: -1, sameSite: 'Lax' }
  const f = await fixture(t, { cookies: [session] })
  const response = await f.request('/snapshot')
  assert.equal(response.status, 200)
  const snapshot = await response.json()
  assert.ok(f.cookies().some(cookie => cookie.name === session.name && cookie.session))
  await f.request('/wipe')
  assert.deepEqual(f.cookies(), [])
  const restored = await f.request('/restore', { tar_b64: snapshot.tar_b64 })
  assert.equal(restored.status, 200)
  const cookie = f.cookies().find(item => item.name === session.name)
  assert.equal(cookie?.value, 'fixture-only')
  assert.equal(cookie?.session, true)
  assert.equal(cookie?.httpOnly, true)
})

test('CPU snapshot preserves session cookies in the source and a fresh restored profile', async t => {
  const session = { name: 'cpu-session', value: 'fixture-only', domain: 'example.test',
    path: '/', secure: true, httpOnly: true, session: true, expires: -1 }
  const source = await fixture(t, { native: false, cookies: [session] })
  const response = await source.request('/snapshot')
  assert.equal(response.status, 200)
  const snapshot = await response.json()
  assert.ok(snapshot.paths.includes('Default/.browser-pool-session-cookies.json'))
  assert.equal(source.cookies().find(cookie => cookie.name === session.name)?.session, true)
  const target = await fixture(t, { native: false })
  assert.equal((await target.request('/restore', { tar_b64: snapshot.tar_b64 })).status, 200)
  const restored = target.cookies().find(cookie => cookie.name === session.name)
  assert.equal(restored?.value, 'fixture-only')
  assert.equal(restored?.session, true)
  assert.equal(restored?.httpOnly, true)
})

test('native session cookie snapshots keep partition keys and private file permissions', async t => {
  const partitionKey = { topLevelSite: 'https://top.example.test', hasCrossSiteAncestor: false }
  const f = await fixture(t, { cookies: [{ name: 'partitioned', value: 'fixture-only',
    domain: 'example.test', path: '/', secure: true, session: true, partitionKey }] })
  const response = await f.request('/snapshot')
  assert.equal(response.status, 200)
  assert.deepEqual(f.cookies()[0].partitionKey, partitionKey)
  const stat = await fs.stat(`${f.profile}/Default/.browser-pool-session-cookies.json`)
  assert.equal(stat.mode & 0o777, 0o600)
})

for (const [name, options] of [
  ['transport close', { disconnectCookieRead: true }],
  ['missing command response', { dropCookieReply: true, cdpTimeout: 50 }],
  ['opening timeout', { neverOpen: true, cdpTimeout: 50 }],
  ['HTTP metadata timeout', { dropVersionReplyOnce: true, cdpTimeout: 50 }],
]) {
  test(`native lifecycle queue recovers after CDP ${name}`, async t => {
    const f = await fixture(t, options)
    const response = await f.request('/snapshot')
    assert.equal(response.status, 500)
    assert.deepEqual(f.calls, [])
    const wipe = await f.request('/wipe')
    assert.equal(wipe.status, 200)
    assert.equal((await wipe.json()).clean, true)
  })
}

test('native snapshot refuses opaque session-cookie partitions before stopping Chrome', async t => {
  const f = await fixture(t, { cookies: [{ name: 'opaque', value: 'fixture-only',
    domain: 'example.test', path: '/', session: true, partitionKeyOpaque: true }] })
  const response = await f.request('/snapshot')
  assert.equal(response.status, 500)
  assert.deepEqual(f.calls, [])
  assert.equal(f.cookies()[0].partitionKeyOpaque, true)
})

test('loading an older tar does not reuse a previous session-cookie checkpoint', async t => {
  const f = await fixture(t, { cookies: [{ name: 'old-login', value: 'fixture-only',
    domain: 'example.test', path: '/', session: true }] })
  const olderTar = execFileSync('tar', ['-czf', '-', '-C', f.profile, 'Default/Preferences'])
  assert.equal((await f.request('/snapshot')).status, 200)
  await f.request('/wipe')
  const response = await f.request('/restore', { tar_b64: olderTar.toString('base64') })
  assert.equal(response.status, 200)
  assert.deepEqual(f.cookies(), [])
  await assert.rejects(fs.stat(`${f.profile}/Default/.browser-pool-session-cookies.json`), { code: 'ENOENT' })
})

test('native snapshot resumes the worker even when profile capture fails', async t => {
  const f = await fixture(t, { removeProfileOnPause: true })
  const response = await f.request('/snapshot')
  assert.equal(response.status, 500)
  assert.match((await response.json()).error, /no profile paths/)
  assert.deepEqual(f.calls, ['/pause', '/resume'])
})

test('native snapshot rejects a resume claim when CDP is still unavailable', async t => {
  const f = await fixture(t, { deadAfterResume: true })
  const response = await f.request('/snapshot')
  assert.equal(response.status, 500)
  assert.equal((await response.json()).tar_b64, undefined)
})

test('native reset waits until snapshot has resumed the worker', async t => {
  const f = await fixture(t, { pauseDelayMs: 100 })
  const snapshotPromise = f.request('/snapshot')
  await f.paused
  const wipePromise = f.request('/wipe')
  const [snapshot, wipe] = await Promise.all([snapshotPromise, wipePromise])
  assert.equal(snapshot.status, 200)
  assert.equal(wipe.status, 200)
  assert.deepEqual(f.calls, ['/pause', '/resume', '/reset'])
})

test('native snapshot rejects unsuccessful pause without archiving data', async t => {
  const f = await fixture(t, { reject: '/pause' })
  const response = await f.request('/snapshot')
  assert.equal(response.status, 500)
  const body = await response.json()
  assert.equal(body.tar_b64, undefined)
  assert.match(body.error, /503/)
})
