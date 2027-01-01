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
        disconnectTimers: ring.disconnectTimers,
        disconnectGraceMs: ring.disconnectGraceMs,
        discoveryPromise: ring.discoveryPromise,
        discoveryComplete: ring.discoveryComplete,
    }
}

function restoreRing(snap) {
    if (ring.disconnectTimers) {
        for (const timer of ring.disconnectTimers.values()) {
            clearTimeout(timer)
        }
        ring.disconnectTimers.clear()
    }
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
    ring.disconnectTimers = snap.disconnectTimers
    ring.disconnectGraceMs = snap.disconnectGraceMs
    ring.discoveryPromise = snap.discoveryPromise
    ring.discoveryComplete = snap.discoveryComplete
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

    it('N3: isolates partial multi-location discovery failures and retries missing locations without duplicating existing ones', async () => {
        const snap = snapshotRing()
        const prevSleep = utils.sleep
        const prevConfig = config.data
        const prevStateData = state.data
        const prevSave = state.saveStateFile

        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }
        state.data = { ring_token: '', systemId: 'sys-n3', devices: {} }
        state.saveStateFile = () => {}
        utils.sleep = async () => {}

        ring.registerListeners()
        ring.locations = []
        ring.devices = []
        ring.subscriptions = []
        ring.republishLoops = new Map()
        ring.republishCount = 1
        ring.shuttingDown = false
        ring.discoveryPromise = null
        ring.discoveryComplete = false

        const mkSensor = (id, name, location) => {
            const onData = new BehaviorSubject({
                zid: id,
                name,
                deviceType: RingDeviceType.ContactSensor,
                subCategoryId: 1,
                commStatus: 'ok',
                faulted: false,
            })
            return {
                id,
                zid: id,
                name,
                deviceType: RingDeviceType.ContactSensor,
                location,
                onData,
                get data() { return onData.getValue() },
            }
        }

        let loc1Attempts = 0
        let loc2Attempts = 0
        let getLocationsCalls = 0

        const loc1 = {
            id: 'loc-n3-1',
            locationId: 'loc-n3-1',
            name: 'Berlin',
            hasHubs: true,
            offlineAssets: [],
            assets: [],
            onConnected: new BehaviorSubject(true),
            onDataUpdate: new Subject(),
            async getDevices() {
                loc1Attempts++
                return [mkSensor('dev-n3-1', 'Berlin Door', loc1)]
            },
        }
        const loc2 = {
            id: 'loc-n3-2',
            locationId: 'loc-n3-2',
            name: 'Anreppen',
            hasHubs: true,
            offlineAssets: [],
            assets: [],
            onConnected: new BehaviorSubject(true),
            onDataUpdate: new Subject(),
            async getDevices() {
                loc2Attempts++
                if (loc2Attempts === 1) {
                    throw new Error('Loc2 hub temporarily unreachable')
                }
                return [mkSensor('dev-n3-2', 'Anreppen Door', loc2)]
            },
        }

        ring.client = {
            async getLocations() {
                getLocationsCalls++
                return [loc1, loc2]
            },
        }

        const waitForDiscoveryIdle = async () => {
            await new Promise((r) => setImmediate(r))
            if (ring.discoveryPromise) {
                await ring.discoveryPromise.catch(() => {})
            }
            await new Promise((r) => setImmediate(r))
            await Promise.allSettled([...ring.republishLoops.values()].map((l) => l.promise))
            await new Promise((r) => setImmediate(r))
        }

        try {
            // Attempt 1: Loc1 succeeds, Loc2 fails -> Loc1 must still publish immediately, discoveryComplete stays false
            utils.event.emit('mqtt_state', 'connected')
            await waitForDiscoveryIdle()

            assert.equal(getLocationsCalls, 1)
            assert.equal(loc1Attempts, 1)
            assert.equal(loc2Attempts, 1)
            assert.equal(ring.locations.length, 1)
            assert.equal(ring.locations[0].locationId, 'loc-n3-1')
            assert.equal(ring.devices.length, 1)
            assert.equal(loc1.isSubscribed, true, 'healthy Loc1 must still be published on attempt 1')
            assert.equal(loc1.isConnected, true, 'healthy Loc1 must be marked connected on attempt 1')
            assert.equal(ring.discoveryComplete, false, 'discoveryComplete must remain false after partial failure')

            // Attempt 2: Next MQTT reconnect retries discovery and discovers + publishes Loc2 without duplicating Loc1
            utils.event.emit('mqtt_state', 'connected')
            await waitForDiscoveryIdle()

            assert.equal(getLocationsCalls, 2)
            assert.equal(loc2Attempts, 2)
            assert.equal(ring.locations.length, 2, 'Loc2 must be discovered on retry without duplicating Loc1')
            assert.equal(ring.devices.length, 2, 'Loc1 device must not be duplicated when Loc2 is discovered')
            assert.deepEqual(
                ring.devices.map((d) => d.deviceId).sort(),
                ['dev-n3-1', 'dev-n3-2']
            )
            assert.equal(loc2.isSubscribed, true, 'Loc2 must be subscribed and published after retry')
            assert.equal(loc2.isConnected, true, 'Loc2 must be marked connected after retry')
            assert.equal(ring.discoveryComplete, true, 'discoveryComplete must flip true once all locations succeed')

            // Attempt 3: Subsequent reconnect skips redundant discovery once discoveryComplete is true
            utils.event.emit('mqtt_state', 'connected')
            await waitForDiscoveryIdle()
            assert.equal(getLocationsCalls, 2, 'completed discovery must not re-run on subsequent reconnects')
        } finally {
            ring.shuttingDown = true
            await Promise.allSettled([...ring.republishLoops.values()].map((l) => l.promise))
            await new Promise((r) => setImmediate(r))
            ring.subscriptions.forEach((s) => s.unsubscribe())
            ring.devices.forEach((d) => d.stop?.())
            utils.sleep = prevSleep
            config.data = prevConfig
            state.data = prevStateData
            state.saveStateFile = prevSave
            restoreRing(snap)
        }
    })

    it('F18: cancels prior disconnect grace timer on reconnect so rapid flaps require a full continuous outage window', async () => {
        const snap = snapshotRing()
        ring.shuttingDown = false
        ring.mqttConnected = true
        ring.subscriptions = []
        ring.republishLoops = new Map()
        ring.disconnectTimers = new Map()
        ring.disconnectGraceMs = 40
        ring.republishCount = 1

        let offlineCalls = 0
        const onConnected = new BehaviorSubject(true)
        const loc = {
            id: 'loc-f18',
            locationId: 'loc-f18',
            hasHubs: true,
            isSubscribed: false,
            isConnected: false,
            onConnected,
        }
        ring.locations = [loc]
        ring.devices = [
            {
                locationId: 'loc-f18',
                publish: () => {},
                offline: () => { offlineCalls++ },
                stop: () => {},
            },
        ]

        try {
            await ring.publishLocations()
            assert.equal(loc.isConnected, true)
            assert.equal(offlineCalls, 0)

            // Disconnect #1, wait 25ms (< 40ms grace), reconnect (must cancel timer #1), then disconnect #2
            onConnected.next(false)
            await new Promise((r) => setTimeout(r, 25))
            onConnected.next(true)
            assert.equal(ring.disconnectTimers.size, 0, 'reconnect must cancel pending disconnect grace timer')
            onConnected.next(false)

            // Wait 25ms after disconnect #2 (total 50ms since disconnect #1, but only 25ms since disconnect #2)
            await new Promise((r) => setTimeout(r, 25))
            assert.equal(loc.isConnected, true, 'stale timer #1 must not prematurely mark location offline')
            assert.equal(offlineCalls, 0)

            // Wait another 30ms (now > 40ms continuous outage since disconnect #2) -> must mark offline
            await new Promise((r) => setTimeout(r, 30))
            assert.equal(loc.isConnected, false)
            assert.equal(offlineCalls, 1)

            // Reconnect, disconnect #3, then shutdown() must clear timer so offline is never called post-shutdown
            onConnected.next(true)
            assert.equal(loc.isConnected, true)
            onConnected.next(false)
            assert.equal(ring.disconnectTimers.size, 1)
            ring.shutdown()
            assert.equal(ring.disconnectTimers.size, 0, 'shutdown must clear pending disconnect grace timers')
            await new Promise((r) => setTimeout(r, 55))
            assert.equal(offlineCalls, 1)
        } finally {
            ring.shuttingDown = true
            await Promise.allSettled([...ring.republishLoops.values()].map((l) => l.promise))
            ring.subscriptions.forEach((s) => s.unsubscribe())
            restoreRing(snap)
        }
    })
})
