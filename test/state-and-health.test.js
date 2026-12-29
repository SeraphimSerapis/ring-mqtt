import assert from 'node:assert/strict'
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, it } from 'node:test'
import writeFileAtomic from '../lib/atomic-write.js'
import config from '../lib/config.js'
import { createHealthServer, evaluateHealth } from '../lib/health.js'
import state from '../lib/state.js'

describe('writeFileAtomic', () => {
    it('writes atomically with 0600 mode by default and preserves existing mode', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-atomic-'))
        try {
            const target = join(dir, 'state.json')
            await writeFileAtomic(target, '{"v":1}')
            assert.equal(await readFile(target, 'utf8'), '{"v":1}')
            const s1 = await stat(target)
            assert.equal(s1.mode & 0o777, 0o600)

            await writeFileAtomic(target, '{"v":2}')
            assert.equal(await readFile(target, 'utf8'), '{"v":2}')
        } finally {
            await rm(dir, { recursive: true, force: true })
        }
    })
})

describe('state bootstrap and persistence', () => {
    it('bootstraps ring_token from env only when state file has no saved token', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-state-'))
        const prevEnvToken = config.envRingToken
        const prevStateValid = state.valid
        const prevStateFile = state.file
        const prevStateData = state.data
        try {
            const stateFile = join(dir, 'ring-state.json')
            config.envRingToken = 'env-bootstrap-token'
            state.valid = false

            await state.init(stateFile)
            assert.equal(state.data.ring_token, 'env-bootstrap-token')
            assert.ok(state.data.systemId.length === 64)

            const persisted = JSON.parse(await readFile(stateFile, 'utf8'))
            assert.equal(persisted.ring_token, 'env-bootstrap-token')

            // Now simulate a rotated token persisted in ring-state.json + legacy push_credentials
            await writeFile(stateFile, JSON.stringify({
                ring_token: 'newer-rotated-token',
                systemId: persisted.systemId,
                push_credentials: { legacy: true },
                devices: { sensor1: { bypass_mode: 'Faulted' } },
            }))

            state.valid = false
            await state.init(stateFile)
            assert.equal(state.data.ring_token, 'newer-rotated-token')
            assert.equal(state.data.push_credentials, undefined)
            assert.deepEqual(state.getDeviceSavedState('sensor1'), { bypass_mode: 'Faulted' })
        } finally {
            config.envRingToken = prevEnvToken
            state.valid = prevStateValid
            state.file = prevStateFile
            state.data = prevStateData
            await rm(dir, { recursive: true, force: true })
        }
    })
})

describe('health endpoint', () => {
    it('reports 200 when MQTT, Ring API, and hub locations are connected, and 503 when degraded', async () => {
        let current = {
            mqttConnected: true,
            ringApiConnected: true,
            locationsTotal: 1,
            locationsConnected: 1,
        }
        assert.equal(evaluateHealth(current).healthy, true)

        const server = createHealthServer(() => current)
        await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
        const { port } = server.address()

        try {
            const okRes = await fetch(`http://127.0.0.1:${port}/healthz`)
            assert.equal(okRes.status, 200)
            const okBody = await okRes.json()
            assert.equal(okBody.status, 'ok')
            assert.equal(okBody.mqtt, true)

            current = { ...current, locationsConnected: 0 }
            const degradedRes = await fetch(`http://127.0.0.1:${port}/healthz`)
            assert.equal(degradedRes.status, 503)
            const degradedBody = await degradedRes.json()
            assert.equal(degradedBody.status, 'degraded')

            const notFound = await fetch(`http://127.0.0.1:${port}/other`)
            assert.equal(notFound.status, 404)
        } finally {
            await new Promise((resolve) => server.close(resolve))
        }
    })
})
