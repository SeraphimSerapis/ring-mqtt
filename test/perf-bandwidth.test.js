import assert from 'node:assert/strict'
import net from 'node:net'
import { describe, it } from 'node:test'
import BinarySensor from '../devices/binary-sensor.js'
import SecurityPanel from '../devices/security-panel.js'
import config from '../lib/config.js'
import { MqttClient } from '../lib/mqtt-client/client.js'
import { encodePublish } from '../lib/mqtt-client/packet.js'
import { BehaviorSubject, Subject } from '../lib/observable.js'
import { RingApi } from '../lib/ring-client/api.js'
import { RingDeviceType } from '../lib/ring-client/ring-types.js'
import state from '../lib/state.js'
import utils from '../lib/utils.js'

describe('performance and bandwidth optimizations', () => {
    it('deduplicates unchanged live ticks and 5-minute timers while always honoring forced publish()', async () => {
        const prevConfig = config.data
        const prevStateData = state.data
        const prevSave = state.saveStateFile
        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }
        state.data = { ring_token: '', systemId: 'sys-perf-1', devices: {} }
        state.saveStateFile = () => {}

        const published = []
        const onPublish = (topic, msg) => published.push({ topic, msg })
        utils.event.on('mqtt_publish', onPublish)

        const location = {
            locationId: 'loc-perf',
            id: 'loc-perf',
            name: 'Berlin',
            onConnected: new BehaviorSubject(true),
            onDataUpdate: new Subject(),
        }
        const onData = new BehaviorSubject({
            zid: 'contact-perf',
            name: 'Front Door',
            deviceType: RingDeviceType.ContactSensor,
            subCategoryId: 1,
            commStatus: 'ok',
            batteryLevel: 100,
            tamperStatus: 'ok',
            faulted: false,
        })
        const rawSensor = {
            id: 'contact-perf',
            zid: 'contact-perf',
            name: 'Front Door',
            deviceType: RingDeviceType.ContactSensor,
            location,
            onData,
            get data() { return onData.getValue() },
        }

        const sensor = new BinarySensor({ device: rawSensor })
        try {
            await sensor.publishDiscovery()
            await sensor.online()
            published.length = 0

            // 1. First forced publish() emits contact/state, bypass_mode/state, info/state, battery/attributes
            sensor.publishState()
            const firstCount = published.length
            assert.equal(firstCount, 4)

            // 2. Identical live onData update (!isPublish) publishes ZERO redundant MQTT messages
            published.length = 0
            onData.next({ ...onData.getValue() })
            assert.equal(published.length, 0, 'identical live onData tick should emit zero redundant publishes')

            // 3. Periodic attributeTimer (publishAttributes without force) also emits ZERO redundant messages
            await sensor.publishAttributes()
            assert.equal(published.length, 0, 'unchanged 5-minute attribute refresh should emit zero redundant publishes')

            // 4. Genuine state change (faulted: true) emits contact/state immediately (attributes unchanged -> skipped)
            onData.next({ ...onData.getValue(), faulted: true })
            assert.deepEqual(
                published.map((p) => [p.topic, p.msg]),
                [['ring/loc-perf/alarm/contact-perf/contact/state', 'ON']]
            )

            // 5. Explicit forced republish (e.g. HA startup cycle 2..6 or HA restart) ALWAYS emits all topics
            published.length = 0
            sensor.publishState()
            assert.equal(published.length, 4, 'forced publishState() must always publish full state for non-retained HA discovery')

            // 6. offline() clears dedup cache so post-reconnect live ticks are never suppressed
            sensor.offline()
            assert.equal(sensor.lastPublishedPayloads.size, 0)
        } finally {
            utils.event.off('mqtt_publish', onPublish)
            sensor.stop()
            config.data = prevConfig
            state.data = prevStateData
            state.saveStateFile = prevSave
        }
    })

    it('caches getUserInfo per device with bounded LRU/TTL and never caches errors or falsy responses', async () => {
        const prevConfig = config.data
        const prevStateData = state.data
        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }
        state.data = { ring_token: '', systemId: 'sys-perf-2', devices: {} }

        let apiCalls = 0
        let nextMode = 'ok'
        const location = {
            locationId: 'loc-cache',
            id: 'loc-cache',
            name: 'Berlin',
            onConnected: new BehaviorSubject(true),
            onDataUpdate: new Subject(),
            getHistory: async () => [],
            restClient: {
                request: async ({ json }) => {
                    apiCalls++
                    if (nextMode === 'throw') {
                        throw new Error('transient ring 503')
                    }
                    if (nextMode === 'empty') {
                        return []
                    }
                    return [{ id: json[0], firstName: 'Tim', lastName: `User${json[0]}` }]
                },
            },
        }
        const onData = new BehaviorSubject({
            zid: 'panel-cache',
            name: 'Security Panel',
            deviceType: RingDeviceType.SecurityPanel,
            commStatus: 'ok',
            mode: 'none',
            supportedAlarmTypes: ['burglar-alarm'],
            siren: { state: 'off' },
        })
        const rawPanel = {
            id: 'panel-cache',
            zid: 'panel-cache',
            name: 'Security Panel',
            deviceType: RingDeviceType.SecurityPanel,
            location,
            onData,
            get data() { return onData.getValue() },
        }

        const panel = new SecurityPanel({ device: rawPanel })
        try {
            // 1. Valid user response is cached across repeated lookups
            const u1 = await panel.getUserInfo('user-1')
            const u1Again = await panel.getUserInfo('user-1')
            assert.deepEqual(u1, { id: 'user-1', firstName: 'Tim', lastName: 'Useruser-1' })
            assert.deepEqual(u1Again, u1)
            assert.equal(apiCalls, 1)

            // 2. Empty/falsy response is NOT cached
            nextMode = 'empty'
            assert.equal(await panel.getUserInfo('user-empty'), false)
            nextMode = 'ok'
            const recovered = await panel.getUserInfo('user-empty')
            assert.equal(recovered.firstName, 'Tim')
            assert.equal(apiCalls, 3)

            // 3. Rejected request is NOT cached
            nextMode = 'throw'
            await assert.rejects(() => panel.getUserInfo('user-err'), /transient ring 503/)
            nextMode = 'ok'
            const afterErr = await panel.getUserInfo('user-err')
            assert.equal(afterErr.firstName, 'Tim')
            assert.equal(apiCalls, 5)

            // 4. Bounded at 32 entries (LRU eviction)
            for (let i = 0; i < 40; i++) {
                await panel.getUserInfo(`u-${i}`)
            }
            assert.equal(panel.userInfoCache.size, 32)

            // 5. stop() clears userInfoCache
            panel.stop()
            assert.equal(panel.userInfoCache.size, 0)
        } finally {
            panel.stop()
            config.data = prevConfig
            state.data = prevStateData
        }
    })

    it('fetches raw locations and ring devices in parallel during discovery', async () => {
        let inFlight = 0
        let maxInFlight = 0
        let releaseBoth
        const barrier = new Promise((resolve) => { releaseBoth = resolve })

        const fakeRestClient = {
            onRefreshTokenUpdated: new Subject(),
            close() {},
            async request({ url }) {
                inFlight++
                maxInFlight = Math.max(maxInFlight, inFlight)
                if (inFlight === 2) {
                    releaseBoth()
                }
                await barrier
                inFlight--
                if (url.includes('locations')) {
                    return { user_locations: [{ location_id: 'loc-1', name: 'Berlin' }] }
                }
                return { base_stations: [{ location_id: 'loc-1' }], beams_bridges: [] }
            },
        }

        const api = new RingApi({ refreshToken: 'tok' }, fakeRestClient)
        try {
            const locations = await api.getLocations()
            assert.equal(maxInFlight, 2, 'fetchRawLocations and fetchRingDevices must run concurrently via Promise.all')
            assert.equal(locations.length, 1)
            assert.equal(locations[0].hasAlarmBaseStation, true)
        } finally {
            api.disconnect()
        }
    })

    it('releases backing ArrayBuffer slabs in MqttClient.rxBuffer when packets drain', async () => {
        const srv = net.createServer((sock) => {
            sock.setNoDelay(true)
            sock.once('data', () => {
                // CONNACK (sessionPresent=0, rc=0) + large PUBLISH inside one slab
                const connack = Buffer.from([0x20, 0x02, 0x00, 0x00])
                const pub = encodePublish({
                    topic: 'ring/slab/test',
                    payload: Buffer.alloc(16384, 0x41),
                    qos: 0,
                })
                sock.write(Buffer.concat([connack, pub]))
            })
        })
        await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve))
        const { port } = srv.address()

        const client = new MqttClient(`mqtt://127.0.0.1:${port}`, { keepalive: 60 })
        try {
            const received = await new Promise((resolve, reject) => {
                client.once('error', reject)
                client.once('message', (topic, payload) => resolve({ topic, len: payload.length }))
            })
            assert.deepEqual(received, { topic: 'ring/slab/test', len: 16384 })
            assert.equal(client.rxBuffer.length, 0)
            assert.equal(
                client.rxBuffer.buffer.byteLength,
                0,
                'drained rxBuffer must reference EMPTY_BUFFER (0-byte slab), not retain 16 KiB backing ArrayBuffer'
            )
        } finally {
            await client.endAsync()
            await new Promise((resolve) => srv.close(resolve))
        }
    })

    it('online() completes without a 2-second sleep', async () => {
        const prevConfig = config.data
        const prevStateData = state.data
        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }
        state.data = { ring_token: '', systemId: 'sys-perf-3', devices: {} }

        const location = { locationId: 'loc-fast', id: 'loc-fast', name: 'Berlin', onConnected: new BehaviorSubject(true) }
        const onData = new BehaviorSubject({
            zid: 'fast-1',
            name: 'Fast Sensor',
            deviceType: RingDeviceType.ContactSensor,
            subCategoryId: 1,
            commStatus: 'ok',
            faulted: false,
        })
        const sensor = new BinarySensor({
            device: {
                id: 'fast-1',
                zid: 'fast-1',
                name: 'Fast Sensor',
                deviceType: RingDeviceType.ContactSensor,
                location,
                onData,
                get data() { return onData.getValue() },
            },
        })

        try {
            const t0 = performance.now()
            await sensor.online()
            const elapsedMs = performance.now() - t0
            assert.equal(sensor.availabilityState, 'online')
            assert.ok(elapsedMs < 200, `online() should not incur 2s sleep (took ${elapsedMs.toFixed(1)}ms)`)
        } finally {
            sensor.stop()
            config.data = prevConfig
            state.data = prevStateData
        }
    })
})
