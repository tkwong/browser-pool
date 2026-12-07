import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import vm from 'node:vm'

const source = await fs.readFile(new URL('../scripts/control-sidecar.mjs', import.meta.url), 'utf8')
const wipe = source.match(/async function wipe\(\) \{[\s\S]*?\n\}/)?.[0]
assert(wipe)

async function fixture(t) {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), 'cpu-checkpoint-'))
  t.after(() => fs.rm(root, { recursive: true, force: true }))
  await fs.mkdir(path.join(root, 'Default'))
  const checkpoint = path.join(root, 'Default/.browser-pool-session-cookies.json')
  const invoke = vm.runInNewContext(wipe + ';wipe', {
    fs, PROFILE_ROOT: root, SESSION_COOKIES_PATH: 'Default/.browser-pool-session-cookies.json',
    browserClient: async () => { throw Error('synthetic CDP unavailable') },
  })
  return { root, checkpoint, invoke }
}

test('wipe removes the session-cookie checkpoint even when CDP is unavailable', async t => {
  const f = await fixture(t)
  await fs.writeFile(f.checkpoint, '{"cookies":[{"value":"synthetic-only"}]}', { mode: 0o600 })
  await assert.rejects(f.invoke(), /synthetic CDP unavailable/)
  await assert.rejects(fs.stat(f.checkpoint), { code: 'ENOENT' })
})

test('wipe unlinks a checkpoint symlink without deleting its target', async t => {
  const f = await fixture(t)
  const target = path.join(f.root, 'unrelated')
  await fs.writeFile(target, 'keep')
  await fs.symlink(target, f.checkpoint)
  await assert.rejects(f.invoke(), /synthetic CDP unavailable/)
  await assert.rejects(fs.lstat(f.checkpoint), { code: 'ENOENT' })
  assert.equal(await fs.readFile(target, 'utf8'), 'keep')
})

test('checkpoint removal failures prevent a successful wipe', async t => {
  const f = await fixture(t)
  await fs.mkdir(f.checkpoint)
  await assert.rejects(f.invoke(), error => error.code === 'ERR_FS_EISDIR' || error.code === 'EISDIR')
})
