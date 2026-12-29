import assert from 'node:assert/strict'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, it } from 'node:test'
import { BehaviorSubject, Subject } from '../lib/observable.js'
import BaseStation from '../devices/base-station.js'
import BinarySensor from '../devices/binary-sensor.js'
import Keypad from '../devices/keypad.js'
import SecurityPanel from '../devices/security-panel.js'
import config, { loadConfig } from '../lib/config.js'
import { parseMqttOptions } from '../lib/mqtt.js'
import { flattenDeviceData, Location } from '../lib/ring-client/location.js'
import { RingDeviceType, RingRestClient } from '../lib/ring-client/index.js'
import state from '../lib/state.js'

// Deterministic Mulberry32 PRNG for reproducible offline fuzzing
function makeRng(seed) {
    let s = seed >>> 0
    return () => {
        s = (s + 0x6D2B79F5) >>> 0
        let t = Math.imul(s ^ (s >>> 15), 1 | s)
        t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296
    }
}

function randomString(rng, maxLen = 40) {
    const alphabet = 'abcXYZ0123-_=,:/@.?#[]{}() \t\n\0"\'\\'
    const len = Math.floor(rng() * maxLen)
    let out = ''
    for (let i = 0; i < len; i++) {
        out += alphabet[Math.floor(rng() * alphabet.length)]
    }
    return out
}

describe('fuzz and boundary hardening', () => {
    it('rejects prototype pollution keys and malformed strings in parseMqttOptions', () => {
        const polluted = parseMqttOptions('--__proto__=evil,--constructor=evil,--prototype=evil,--keepalive=60')
        assert.equal(({}).polluted, undefined)
        assert.equal(Object.prototype.hasOwnProperty.call(polluted, '__proto__'), false)
        assert.equal(Object.prototype.hasOwnProperty.call(polluted, 'constructor'), false)
        assert.equal(polluted.keepalive, '60')

        const rng = makeRng(0xC0FFEE)
        for (let i = 0; i < 200; i++) {
            const input = randomString(rng, 80)
            const out = parseMqttOptions(input, () => Buffer.alloc(0))
            assert.equal(typeof out, 'object')
            assert.equal(Object.prototype.hasOwnProperty.call(out, '__proto__'), false)
        }
    })

    it('rejects non-object config.json and out-of-range ports cleanly', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-fuzz-'))
        try {
            for (const badJson of ['null', '[]', '"hello"', '42']) {
                await writeFile(join(dir, 'config.json'), badJson)
                await assert.rejects(
                    () => loadConfig({ RUNMODE: 'docker', MQTTHOST: 'mosquitto' }, { dataDir: dir }),
                    /must contain a JSON object/
                )
            }

            await writeFile(join(dir, 'config.json'), '{}')
            for (const badPort of ['-1', '0', '65536', '99999', 'abc', '18.5']) {
                await assert.rejects(
                    () => loadConfig({ RUNMODE: 'docker', MQTTHOST: 'mosquitto', MQTTPORT: badPort }, { dataDir: dir }),
                    /Invalid MQTT_PORT/
                )
            }
            for (const badHealthPort of ['-1', '65536', 'abc', '80.8']) {
                await assert.rejects(
                    () => loadConfig({ RUNMODE: 'docker', MQTTHOST: 'mosquitto', HEALTH_PORT: badHealthPort }, { dataDir: dir }),
                    /Invalid HEALTH_PORT/
                )
            }
        } finally {
            await rm(dir, { recursive: true, force: true })
        }
    })

    it('never crashes RingRestClient auth token parser on arbitrary seeded inputs', () => {
        const rng = makeRng(0xBEEF)
        const edgeTokens = ['', 'null', '[]', '{}', Buffer.from('null').toString('base64'), Buffer.from('{}').toString('base64')]
        for (let i = 0; i < 150; i++) {
            const tok = i < edgeTokens.length ? edgeTokens[i] : randomString(rng, 64)
            const client = new RingRestClient({ refreshToken: tok, systemId: 'sys' })
            client.close()
        }
    })

    it('keeps Location.onDeviceDataUpdate alive across null/malformed device payloads', () => {
        const location = new Location(
            { location_id: 'loc-1', name: 'Test' },
            { hasHubs: true, hasAlarmBaseStation: true },
            { request: async () => ({}) }
        )
        const received = []
        const sub = location.onDeviceDataUpdate.subscribe((d) => received.push(d))
        try {
            assert.deepEqual(flattenDeviceData(null), {})
            assert.deepEqual(flattenDeviceData(undefined), {})
            assert.deepEqual(flattenDeviceData('bad'), {})

            // Malformed frames must not terminate the RxJS stream
            location.onDataUpdate.next(null)
            location.onDataUpdate.next({ datatype: 'DeviceInfoDocType', body: 'not-an-array' })
            location.onDataUpdate.next({ datatype: 'DeviceInfoDocType', body: [null, 'bad', { general: { v2: { zid: 'z1' } }, device: { v1: { faulted: true } } }] })

            assert.equal(received.length, 1)
            assert.equal(received[0].zid, 'z1')
            assert.equal(received[0].faulted, true)
        } finally {
            sub.unsubscribe()
            location.disconnect()
        }
    })

    it('handles empty/whitespace/invalid MQTT commands on sensors, keypad, base station, and panel', async () => {
        const prevConfig = config.data
        const prevStateData = state.data
        const prevSave = state.saveStateFile
        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }
        state.data = { ring_token: '', systemId: 'sys', devices: {} }
        state.saveStateFile = () => {}

        const location = {
            locationId: 'loc-1',
            id: 'loc-1',
            name: 'Test',
            onDataUpdate: new Subject(),
            getHistory: async () => [],
            restClient: { request: async () => [] },
        }
        const mkDev = (id, deviceType, extra = {}) => {
            const onData = new BehaviorSubject({ zid: id, name: id, deviceType, commStatus: 'ok', ...extra })
            const calls = []
            return {
                id,
                zid: id,
                name: id,
                deviceType,
                location,
                onData,
                calls,
                get data() { return onData.getValue() },
                setVolume: async (v) => { calls.push(v) },
                setInfo: async (b) => { calls.push(b) },
            }
        }

        const sensorRaw = mkDev('s1', RingDeviceType.ContactSensor, { subCategoryId: 1 })
        const keypadRaw = mkDev('k1', RingDeviceType.Keypad, { volume: 0.5 })
        const baseRaw = mkDev('b1', RingDeviceType.BaseStation, { volume: 0.4, acStatus: 'ok' })
        const panelRaw = mkDev('p1', RingDeviceType.SecurityPanel, { mode: 'none', supportedAlarmTypes: ['burglar-alarm'] })

        const sensor = new BinarySensor({ device: sensorRaw })
        const keypad = new Keypad({ device: keypadRaw })
        const base = new BaseStation({ device: baseRaw })
        const panel = new SecurityPanel({ device: panelRaw })

        try {
            // Blank bypass mode / chirp tone must not throw
            await sensor.setBypassMode('')
            await sensor.setBypassMode('   ')
            await sensor.setBypassMode(null)
            await sensor.setChirpTone('')

            // Blank / whitespace / non-finite volume must NOT set volume to 0
            keypadRaw.calls.length = 0
            baseRaw.calls.length = 0
            for (const bad of ['', '   ', 'NaN', 'Infinity', '-1', '101', null, undefined]) {
                keypad.setVolumeLevel(bad)
                base.setVolumeLevel(bad)
            }
            assert.equal(keypadRaw.calls.length, 0)
            assert.equal(baseRaw.calls.length, 0)

            // Non-finite or absurd timestamps must not throw RangeError
            for (const badTs of [Number.NaN, Number.POSITIVE_INFINITY, 1e20, 'bad']) {
                await panel.updateAlarmAttributes({ context: { initiatingEntityType: 'keypad', eventOccurredTsMs: badTs } }, 'lastArmed')
                assert.ok(!Number.isNaN(Date.parse(panel.data.attributes.lastArmedTime)))
            }
        } finally {
            sensor.stop()
            keypad.stop()
            base.stop()
            panel.stop()
            config.data = prevConfig
            state.data = prevStateData
            state.saveStateFile = prevSave
        }
    })
})
