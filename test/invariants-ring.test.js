import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import config from '../lib/config.js'
import { evaluateHealth } from '../lib/health.js'
import { BehaviorSubject, Subject } from '../lib/observable.js'
import ring from '../lib/ring.js'
import { RingDeviceType } from '../lib/ring-client/ring-types.js'
import state from '../lib/state.js'
import utils from '../lib/utils.js'

function snapshotRing() {
    return {
        locations: ring.locations,
        devices: ring.devices,
        client: ring.client,
        ringApiConnected: ring.ringApiConnected,
        mqttConnected: ring.mqttConnected,
        republishCount: ring.republishCount,
        refreshToken: ring.refreshToken,
        shuttingDown: ring.shuttingDown,
        subscriptions: ring.subscriptions,
        republishLoops: ring.republishLoops,
        discoveryPromise: ring.discoveryPromise,
    }
}

function restoreRing(snap) {
    ring.locations = snap.locations
    ring.devices = snap.devices
    ring.client = snap.client
    ring.ringApiConnected = snap.ringApiConnected
    ring.mqttConnected = snap.mqttConnected
    ring.republishCount = snap.republishCount
    ring.refreshToken = snap.refreshToken
    ring.shuttingDown = snap.shuttingDown
    ring.subscriptions = snap.subscriptions
    ring.republishLoops = snap.republishLoops
    ring.discoveryPromise = snap.discoveryPromise
    if (ring.tokenWatchInterval) {
        clearInterval(ring.tokenWatchInterval)
        ring.tokenWatchInterval = null
    }
}

describe('G4 invariants: RingMqtt startup token capture, discovery, multi-location republish & health', () => {
    it('F14: captures and flushes rotated refresh token even if getProfile() fails during RingMqtt.init()', async () => {
        const snap = snapshotRing()
        const origFetch = globalThis.fetch
        const prevSleep = utils.sleep
        const prevConfig = config.data

        config.data = { ...config.data, location_ids: [] }
        utils.sleep = async () => {}
        ring.client = null
        ring.subscriptions = []
        ring.ringApiConnected = false

        globalThis.fetch = async (url) => {
            if (String(url).includes('oauth.ring.com')) {
                return new Response(JSON.stringify({
                    access_token: 'acc-boot',
                    refresh_token: 'rotated-during-boot',
                    expires_in: 3600,
                }), { status: 200, headers: { 'content-type': 'application/json' } })
            }
            // clients_api/profile or session fails with HTTP 500 after OAuth succeeded
            return new Response(JSON.stringify({ error: 'profile_unavailable' }), {
                status: 500,
                headers: { 'content-type': 'application/json' },
            })
        }

        const updatedTokens = []
        let flushCalls = 0
        const mockState = {
            data: { ring_token: 'initial-boot-token', systemId: 'sys-f14-12345' },
            updateToken(tok) { updatedTokens.push(tok) },
            async flushIfDirty() { flushCalls++ },
        }

        try {
            const client = await ring.init(mockState)
            assert.equal(client, null)
            assert.equal(ring.ringApiConnected, false)
            assert.equal(updatedTokens.length, 1, 'rotated refresh token must be saved even when getProfile fails')
            const decoded = JSON.parse(Buffer.from(updatedTokens[0], 'base64').toString('ascii'))
            assert.equal(decoded.rt, 'rotated-during-boot')
            assert.equal(flushCalls, 1, 'rotated refresh token must be flushed on init failure')
            assert.equal(ring.subscriptions.length, 0, 'failed init must not leak token subscriptions')
        } finally {
            globalThis.fetch = origFetch
            utils.sleep = prevSleep
            config.data = prevConfig
            restoreRing(snap)
        }
    })

    it('F15: serializes concurrent initRingData calls, catches mqtt_state errors, and retries failed locations', async () => {
        const snap = snapshotRing()
        const prevSleep = utils.sleep
        const prevConfig = config.data
        const prevStateData = state.data
        const prevSave = state.saveStateFile

        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }
        state.data = { ring_token: '', systemId: 'sys-f15', devices: {} }
        state.saveStateFile = () => {}
        utils.sleep = async () => {}

        ring.registerListeners()
        ring.locations = []
        ring.devices = []
        ring.shuttingDown = false
        ring.discoveryPromise = null

        let getLocationsCalls = 0
        let getDevicesCalls = 0
        let rejectFirstDevices
        const firstDevicesPromise = new Promise((_, reject) => { rejectFirstDevices = reject })

        const fakeLocation = {
            id: 'loc-f15',
            locationId: 'loc-f15',
            name: 'Home',
            hasHubs: true,
            offlineAssets: [],
            assets: [],
            onConnected: new BehaviorSubject(true),
            onDataUpdate: new Subject(),
            getDevices() {
                getDevicesCalls++
                if (getDevicesCalls === 1) {
                    return firstDevicesPromise
                }
                const onData = new BehaviorSubject({
                    zid: 'dev-1',
                    name: 'Front Door',
                    deviceType: RingDeviceType.ContactSensor,
                    subCategoryId: 1,
                    commStatus: 'ok',
                    faulted: false,
                })
                return Promise.resolve([{
                    id: 'dev-1',
                    zid: 'dev-1',
                    name: 'Front Door',
                    deviceType: RingDeviceType.ContactSensor,
                    location: fakeLocation,
                    onData,
                    get data() { return onData.getValue() },
                }])
            },
        }

        ring.client = {
            async getLocations() {
                getLocationsCalls++
                return [fakeLocation]
            },
        }

        const unhandled = []
        const onUnhandled = (err) => unhandled.push(err)
        process.on('unhandledRejection', onUnhandled)

        let rejectedFirst = false
        const failFirst = (err) => {
            if (!rejectedFirst) {
                rejectedFirst = true
                rejectFirstDevices(err)
            }
        }

        try {
            // Fire two concurrent mqtt_state connected events while discovery is in flight
            utils.event.emit('mqtt_state', 'connected')
            utils.event.emit('mqtt_state', 'connected')
            await new Promise((r) => setImmediate(r))

            assert.equal(getLocationsCalls, 1, 'concurrent MQTT flaps must not launch overlapping initRingData runs')

            // Fail first getDevices()
            failFirst(new Error('temporary hub timeout'))
            await new Promise((r) => setTimeout(r, 15))

            assert.equal(unhandled.length, 0, 'mqtt_state handler must catch initRingData errors')
            assert.equal(ring.locations.length, 0, 'failed location must not be added to this.locations')

            // Next MQTT reconnect retries discovery cleanly and succeeds
            utils.event.emit('mqtt_state', 'connected')
            await new Promise((r) => setTimeout(r, 20))

            assert.equal(ring.locations.length, 1)
            assert.equal(ring.devices.length, 1)
        } finally {
            ring.shuttingDown = true
            failFirst(new Error('cleanup'))
            await Promise.allSettled([...ring.republishLoops.values()].map((l) => l.promise))
            await new Promise((r) => setImmediate(r))
            ring.subscriptions.forEach((s) => s.unsubscribe())
            process.off('unhandledRejection', onUnhandled)
            ring.devices.forEach((d) => d.stop?.())
            utils.sleep = prevSleep
            config.data = prevConfig
            state.data = prevStateData
            state.saveStateFile = prevSave
            restoreRing(snap)
        }
    })

    it('F16: isolates per-location republish counts and republishes both active and idle locations on ha_status online', async () => {
        const snap = snapshotRing()
        const prevSleep = utils.sleep

        ring.registerListeners()
        ring.shuttingDown = false
        ring.mqttConnected = true
        ring.republishLoops = new Map()

        const locA = { locationId: 'loc-a', id: 'loc-a', hasHubs: true, isSubscribed: true, onConnected: new BehaviorSubject(true) }
        const locB = { locationId: 'loc-b', id: 'loc-b', hasHubs: true, isSubscribed: true, onConnected: new BehaviorSubject(true) }
        let callsA = 0
        let callsB = 0

        ring.locations = [locA, locB]
        ring.devices = [
            { locationId: 'loc-a', publish: () => { callsA++ } },
            { locationId: 'loc-b', publish: () => { callsB++ } },
        ]

        // Use short controllable sleeps instead of 30s
        utils.sleep = () => new Promise((r) => setTimeout(r, 5))

        try {
            // 16a: locA running must not decrement locB's initial republish count
            ring.republishCount = 3
            const pA = ring.publishDevices(locA, 0.01)
            await new Promise((r) => setTimeout(r, 8)) // locA completes >= 1 tick
            const pB = ring.publishDevices(locB, 0.01)
            await Promise.all([pA, pB])
            assert.equal(callsA, 3)
            assert.equal(callsB, 3, 'locB must receive full 3 cycles unaffected by locA decrement')

            // 16b: ha_status online while locA is active and locB is idle must republish BOTH locA and locB
            callsA = 0
            callsB = 0
            ring.republishCount = 2
            const pActiveA = ring.publishDevices(locA, 0.02)
            await new Promise((r) => setTimeout(r, 3))
            // locA is active in republishLoops; locB is NOT in republishLoops
            assert.equal(ring.republishLoops.has('loc-a'), true)
            assert.equal(ring.republishLoops.has('loc-b'), false)

            utils.event.emit('ha_status', 'homeassistant/status', 'online')
            await pActiveA
            // Wait for locB's triggered loop too
            const pIdleB = ring.republishLoops.get('loc-b')?.promise
            if (pIdleB) {
                await pIdleB
            }

            assert.equal(callsA, 7, 'active locA gets initial tick + 6 HA birth cycles')
            assert.equal(callsB, 6, 'idle locB must also be republished 6 times on HA birth')
        } finally {
            utils.sleep = prevSleep
            restoreRing(snap)
        }
    })

    it('F17: getHealth excludes device-less beams_bridge locations and reflects Ring OAuth invalidation', () => {
        const snap = snapshotRing()
        try {
            ring.ringApiConnected = true
            ring.client = { restClient: { refreshToken: 'valid-token' } }
            ring.locations = [
                { locationId: 'loc-alarm', hasHubs: true, isConnected: true },
                { locationId: 'loc-beams-only', hasHubs: true, isConnected: false },
            ]
            ring.devices = [
                { locationId: 'loc-alarm', deviceId: 'panel-1' },
            ]

            const h1 = ring.getHealth()
            assert.equal(h1.locationsTotal, 1, 'device-less bridge-only location must not count toward locationsTotal')
            assert.equal(h1.locationsConnected, 1)
            assert.equal(h1.ringApiConnected, true)
            assert.equal(evaluateHealth({ mqttConnected: true, ...h1 }).healthy, true)

            // Simulate Ring OAuth invalid_grant clearing refreshToken
            ring.client.restClient.refreshToken = undefined
            const h2 = ring.getHealth()
            assert.equal(h2.ringApiConnected, false, 'health must reflect cleared Ring OAuth refreshToken')
            assert.equal(evaluateHealth({ mqttConnected: true, ...h2 }).healthy, false)
        } finally {
            restoreRing(snap)
        }
    })
})
