import assert from 'node:assert/strict'
import { chmod, mkdir, mkdtemp, open, readdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, it } from 'node:test'
import writeFileAtomic from '../lib/atomic-write.js'
import config from '../lib/config.js'
import main from '../lib/main.js'
import ring from '../lib/ring.js'
import state from '../lib/state.js'
import utils from '../lib/utils.js'

function snapshotState() {
    return {
        valid: state.valid,
        writeTimer: state.writeTimer,
        dirty: state.dirty,
        tokenDirty: state.tokenDirty,
        flushPromise: state.flushPromise,
        lastFileIdentity: state.lastFileIdentity,
        file: state.file,
        data: state.data,
        envRingToken: config.envRingToken,
    }
}

function restoreState(snap) {
    if (state.writeTimer) {
        clearTimeout(state.writeTimer)
    }
    state.valid = snap.valid
    state.writeTimer = snap.writeTimer
    state.dirty = snap.dirty
    state.tokenDirty = snap.tokenDirty
    state.flushPromise = snap.flushPromise
    state.lastFileIdentity = snap.lastFileIdentity
    state.file = snap.file
    state.data = snap.data
    config.envRingToken = snap.envRingToken
}

describe('G5 invariants: serialized durable state persistence & external 2FA coordination', () => {
    it('F19: flushIfDirty awaits in-flight flush and serializes concurrent mutations without reordering', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-f19-'))
        const snap = snapshotState()
        try {
            const stateFile = join(dir, 'ring-state.json')
            config.envRingToken = ''
            await writeFile(stateFile, JSON.stringify({
                ring_token: 'tok-initial',
                systemId: 'sys-f19',
                devices: {},
            }))
            state.valid = false
            await state.init(stateFile)

            // Start flushStateFile (clears writeTimer synchronously, disk write is now in flight)
            state.updateToken('tok-inflight')
            const p1 = state.flushStateFile()
            // Immediately invoke shutdown flushIfDirty while p1 is still in flight
            await state.flushIfDirty()

            const afterFirst = JSON.parse(await readFile(stateFile, 'utf8'))
            assert.equal(afterFirst.ring_token, 'tok-inflight', 'flushIfDirty must wait for in-flight write to finish')
            await p1

            // Concurrent mutation during an in-flight write must never be overwritten by the older write
            state.updateToken('tok-older')
            const pOlder = state.flushStateFile()
            state.updateToken('tok-newer')
            await state.flushIfDirty()
            await pOlder

            const afterSecond = JSON.parse(await readFile(stateFile, 'utf8'))
            assert.equal(afterSecond.ring_token, 'tok-newer', 'newer mutation must win over earlier in-flight write')
        } finally {
            restoreState(snap)
            await rm(dir, { recursive: true, force: true })
        }
    })

    it('F20: preserves dirty flag across transient write failure and succeeds on retry', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-f20-'))
        const snap = snapshotState()
        try {
            const missingSubdir = join(dir, 'not-created-yet')
            const stateFile = join(missingSubdir, 'ring-state.json')
            state.file = stateFile
            state.valid = true
            state.dirty = false
            state.data = { ring_token: 'old', systemId: 'sys-f20', devices: {} }

            state.updateToken('must-survive-transient-error')
            await state.flushStateFile()
            assert.equal(state.dirty, true, 'dirty flag must remain true after write failure')

            // Clear transient error (directory now exists) and flush again
            await mkdir(missingSubdir, { recursive: true })
            await state.flushIfDirty()

            const persisted = JSON.parse(await readFile(stateFile, 'utf8'))
            assert.equal(persisted.ring_token, 'must-survive-transient-error')
            assert.equal(state.dirty, false)
        } finally {
            restoreState(snap)
            await rm(dir, { recursive: true, force: true })
        }
    })

    it('F21: coordinates external 2FA token updates across State, Main retry loop, and init-ring-mqtt.js', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-f21-'))
        const snap = snapshotState()
        const prevSleep = utils.sleep
        const prevRingInit = ring.init
        const prevMainShuttingDown = main.shuttingDown

        try {
            const stateFile = join(dir, 'ring-state.json')
            config.envRingToken = ''
            await writeFile(stateFile, JSON.stringify({
                ring_token: 'revoked-token',
                systemId: 'sys-f21',
                devices: { existing: { chirp: 'ding' } },
            }))
            state.valid = false
            await state.init(stateFile)

            // 21a: External CLI writes a fresh token while ring-mqtt only updates device state
            await writeFileAtomic(stateFile, JSON.stringify({
                ring_token: 'fresh-external-2fa-token',
                systemId: 'sys-f21',
                devices: { existing: { chirp: 'ding' } },
            }), { mode: 0o600 })

            state.setDeviceSavedState('sensor-1', { bypass_mode: 'Always' })
            await state.flushIfDirty()

            const merged = JSON.parse(await readFile(stateFile, 'utf8'))
            assert.equal(merged.ring_token, 'fresh-external-2fa-token', 'State write must not clobber newer external 2FA token')
            assert.deepEqual(merged.devices['sensor-1'], { bypass_mode: 'Always' })

            // 21b: Main.attemptRingConnection reloads state file between retries
            await writeFile(stateFile, JSON.stringify({
                ring_token: 'stale-token-before-2fa',
                systemId: 'sys-f21',
                devices: {},
            }))
            await state.loadStateData()
            assert.equal(state.data.ring_token, 'stale-token-before-2fa')

            const seenTokens = []
            utils.sleep = async () => {
                // Simulate user completing `node init-ring-mqtt.js` during 60s retry sleep
                await writeFileAtomic(stateFile, JSON.stringify({
                    ring_token: 'reloaded-after-2fa',
                    systemId: 'sys-f21',
                    devices: {},
                }), { mode: 0o600 })
            }
            ring.init = async (s) => {
                seenTokens.push(s.data.ring_token)
                return s.data.ring_token === 'reloaded-after-2fa' ? { ok: true } : null
            }
            main.shuttingDown = false

            await main.attemptRingConnection()
            assert.deepEqual(seenTokens, ['stale-token-before-2fa', 'reloaded-after-2fa'])

            // 21c: init-ring-mqtt.js re-reads latest state file before writing ring_token so concurrent device updates survive
            await writeFile(stateFile, JSON.stringify({
                ring_token: 'old-token',
                systemId: 'sys-f21',
                devices: { concurrentSensor: { bypass_mode: 'Faulted' } },
            }))
            const { saveTokenToStateFile } = await import('../init-ring-mqtt.js')
            await saveTokenToStateFile(stateFile, 'cli-new-token', 'sys-f21')

            const cliSaved = JSON.parse(await readFile(stateFile, 'utf8'))
            assert.equal(cliSaved.ring_token, 'cli-new-token')
            assert.deepEqual(cliSaved.devices.concurrentSensor, { bypass_mode: 'Faulted' })
        } finally {
            utils.sleep = prevSleep
            ring.init = prevRingInit
            main.shuttingDown = prevMainShuttingDown
            restoreState(snap)
            await rm(dir, { recursive: true, force: true })
        }
    })

    it('F22: writeFileAtomic fsyncs file handle before rename and cleans temp files on failure', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-f22-'))
        const probePath = join(dir, 'probe')
        const probeFh = await open(probePath, 'w')
        const FileHandleProto = Object.getPrototypeOf(probeFh)
        await probeFh.close()
        await rm(probePath)

        const origSync = FileHandleProto.sync
        let syncCalls = 0
        FileHandleProto.sync = function wrappedSync(...args) {
            syncCalls++
            return origSync.apply(this, args)
        }

        try {
            const target = join(dir, 'ring-state.json')
            await writeFileAtomic(target, '{"durable":true}', { mode: 0o600 })
            assert.ok(syncCalls >= 1, 'writeFileAtomic must call FileHandle.sync() before rename')
            assert.equal(await readFile(target, 'utf8'), '{"durable":true}')

            // Verify temp cleanup on rename error (target is a directory)
            const blockerDir = join(dir, 'is-a-dir')
            await mkdir(blockerDir)
            await assert.rejects(() => writeFileAtomic(blockerDir, '{"x":1}', { mode: 0o600 }))
            const entries = await readdir(dir)
            assert.equal(entries.some((name) => name.endsWith('.tmp')), false, 'temp files must be cleaned up on failure')
        } finally {
            FileHandleProto.sync = origSync
            await rm(dir, { recursive: true, force: true })
        }
    })

    it('F23: quarantines corrupt or non-object state files and fails closed while self-healing malformed devices maps', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-f23-'))
        const snap = snapshotState()
        try {
            const stateFile = join(dir, 'ring-state.json')
            state.file = stateFile

            for (const badPayload of ['{truncated-json', '"hello"', 'null', '[]', '42']) {
                await writeFile(stateFile, badPayload)
                config.envRingToken = 'env-token-must-not-overwrite'
                await assert.rejects(
                    () => state.init(stateFile),
                    (err) => {
                        assert.equal(err.code, 'ECORRUPTSTATE')
                        assert.ok(err.quarantinePath && err.quarantinePath.includes('ring-state.json.corrupt.'))
                        return true
                    },
                    `Expected ECORRUPTSTATE for corrupt payload ${badPayload}`
                )
                assert.equal(state.valid, false)
                const entries = await readdir(dir)
                const quarantined = entries.filter((name) => name.startsWith('ring-state.json.corrupt.'))
                assert.ok(quarantined.length >= 1, 'corrupt state file must be renamed to .corrupt.<ts>')
                assert.equal(entries.includes('ring-state.json'), false, 'corrupt state file must not be silently overwritten')
                // Verify latest quarantined copy preserves exact original bytes
                const latest = quarantined.sort().at(-1)
                assert.equal(await readFile(join(dir, latest), 'utf8'), badPayload)
                await rm(join(dir, latest))
            }

            // Valid root object with non-object devices primitive still self-heals cleanly
            config.envRingToken = ''
            await writeFile(stateFile, JSON.stringify({
                ring_token: 'tok',
                systemId: 'sys-f23',
                devices: 'corrupted-string',
            }))
            await state.loadStateData()
            assert.equal(state.valid, true)
            assert.deepEqual(state.data.devices, {})
            state.setDeviceSavedState('d1', { bypass_mode: 'Never' })
            assert.deepEqual(state.getDeviceSavedState('d1'), { bypass_mode: 'Never' })
        } finally {
            restoreState(snap)
            await rm(dir, { recursive: true, force: true })
        }
    })

    it('N7: retains dirty rotated token across loadStateData and Main.attemptRingConnection retries until disk recovers', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-n7-'))
        const snap = snapshotState()
        const prevSleep = utils.sleep
        const prevRingInit = ring.init
        const prevMainShuttingDown = main.shuttingDown

        try {
            const stateFile = join(dir, 'ring-state.json')
            config.envRingToken = ''
            await writeFile(stateFile, JSON.stringify({
                ring_token: 'old-token',
                systemId: 'sys-n7',
                devices: {},
            }))
            state.valid = false
            await state.init(stateFile)
            assert.equal(state.data.ring_token, 'old-token')

            // Make parent directory read-only so readFile succeeds (stale 'old-token') while writeFileAtomic fails
            await chmod(dir, 0o500)

            state.updateToken('rotated-token')
            await state.flushStateFile()
            assert.equal(state.dirty, true)
            assert.equal(state.tokenDirty, true)
            assert.equal(state.data.ring_token, 'rotated-token')

            // Direct loadStateData() while dirty must NOT clobber the unflushed rotated token with stale disk data
            await state.loadStateData()
            assert.equal(state.data.ring_token, 'rotated-token', 'loadStateData must not overwrite dirty rotated token')

            // Main.attemptRingConnection() retry path: retry 1 while disk still unwritable, retry 2 after disk recovers
            const seenTokens = []
            let sleepCount = 0
            utils.sleep = async () => {
                sleepCount++
                if (sleepCount === 2) {
                    await chmod(dir, 0o700)
                }
            }
            ring.init = async (s) => {
                seenTokens.push(s.data.ring_token)
                return seenTokens.length >= 3 ? { ok: true } : null
            }
            main.shuttingDown = false

            await main.attemptRingConnection()
            assert.deepEqual(
                seenTokens,
                ['rotated-token', 'rotated-token', 'rotated-token'],
                'attemptRingConnection must preserve dirty rotated token across retries'
            )
            assert.equal(state.dirty, false)
            assert.equal(state.tokenDirty, false)

            const persisted = JSON.parse(await readFile(stateFile, 'utf8'))
            assert.equal(persisted.ring_token, 'rotated-token', 'rotated token must flush to disk once writes recover')

            // External 2FA reload still works when state is clean (!dirty && !tokenDirty)
            await writeFileAtomic(stateFile, JSON.stringify({
                ring_token: 'external-2fa-token',
                systemId: 'sys-n7',
                devices: {},
            }), { mode: 0o600 })
            await state.loadStateData()
            assert.equal(state.data.ring_token, 'external-2fa-token', 'clean state must still reload external 2FA token')
        } finally {
            await chmod(dir, 0o700).catch(() => {})
            utils.sleep = prevSleep
            ring.init = prevRingInit
            main.shuttingDown = prevMainShuttingDown
            restoreState(snap)
            await rm(dir, { recursive: true, force: true })
        }
    })
})
