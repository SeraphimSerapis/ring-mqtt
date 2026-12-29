import assert from 'node:assert/strict'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, it } from 'node:test'
import { loadConfig, maskMqttUrl } from '../lib/config.js'
import { parseMqttOptions } from '../lib/mqtt.js'

describe('loadConfig', () => {
    it('loads purely from env vars when config.json does not exist', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-cfg-'))
        try {
            const res = await loadConfig({
                RUNMODE: 'docker',
                MQTTHOST: 'mosquitto',
                MQTTPORT: '1883',
                MQTTUSER: 'homeuser',
                MQTTPASSWORD: 'p@ss:word/1#',
                RINGTOKEN: 'bootstrap-token',
                DISARM_CODE: '1234',
                ENABLE_PANIC: 'true',
                LOCATION_IDS: ' loc-1 , , loc-2 ',
                HEALTH_PORT: '8081',
            }, { dataDir: dir })

            assert.equal(res.loadedFromFile, false)
            assert.equal(res.envRingToken, 'bootstrap-token')
            assert.equal(res.data.ring_topic, 'ring')
            assert.equal(res.data.hass_topic, 'homeassistant/status')
            assert.equal(res.data.disarm_code, '1234')
            assert.equal(res.data.enable_panic, true)
            assert.deepEqual(res.data.location_ids, ['loc-1', 'loc-2'])
            assert.equal(res.data.health_port, 8081)

            const parsed = new URL(res.data.mqtt_url)
            assert.equal(parsed.protocol, 'mqtt:')
            assert.equal(parsed.hostname, 'mosquitto')
            assert.equal(parsed.port, '1883')
            assert.equal(parsed.username, 'homeuser')
            assert.equal(decodeURIComponent(parsed.password), 'p@ss:word/1#')

            assert.equal(maskMqttUrl(res.data.mqtt_url), 'mqtt://homeuser:********@mosquitto:1883')
        } finally {
            await rm(dir, { recursive: true, force: true })
        }
    })

    it('lets env vars override config.json and sanitizes empty location_ids', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-cfg-'))
        try {
            await writeFile(join(dir, 'config.json'), JSON.stringify({
                mqtt_url: 'mqtt://olduser:oldpass@oldhost:1883',
                disarm_code: '9999',
                enable_panic: false,
                location_ids: [''],
                ring_topic: 'custom_ring',
            }))

            const res = await loadConfig({
                RUNMODE: 'docker',
                MQTTHOST: 'mosquitto',
                MQTTUSER: 'infisical_user',
                MQTTPASSWORD: 'infisical_password',
            }, { dataDir: dir })

            assert.equal(res.loadedFromFile, true)
            assert.equal(res.data.disarm_code, '9999')
            assert.equal(res.data.ring_topic, 'custom_ring')
            assert.deepEqual(res.data.location_ids, [])

            const parsed = new URL(res.data.mqtt_url)
            assert.equal(parsed.hostname, 'mosquitto')
            assert.equal(parsed.username, 'infisical_user')
            assert.equal(parsed.password, 'infisical_password')
        } finally {
            await rm(dir, { recursive: true, force: true })
        }
    })

    it('prefers MQTT_URL over component env vars', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-cfg-'))
        try {
            const res = await loadConfig({
                MQTT_URL: 'mqtts://broker.internal:8883',
                MQTTHOST: 'ignored-host',
            }, { dataDir: dir })

            assert.equal(res.data.mqtt_url, 'mqtts://broker.internal:8883')
            assert.equal(maskMqttUrl(res.data.mqtt_url), 'mqtts://broker.internal:8883')
        } finally {
            await rm(dir, { recursive: true, force: true })
        }
    })

    it('throws when neither config.json nor MQTT env vars are supplied', async () => {
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-cfg-'))
        try {
            await assert.rejects(() => loadConfig({ RUNMODE: 'docker' }, { dataDir: dir }), /No MQTT configuration found/)
        } finally {
            await rm(dir, { recursive: true, force: true })
        }
    })
})

describe('parseMqttOptions', () => {
    it('parses flags, booleans, and cert file paths without minimist', () => {
        const fakeRead = (p) => Buffer.from(`contents:${p}`)
        const opts = parseMqttOptions('--rejectUnauthorized=false,--keepalive,30,--clean,--ca=/data/ca.pem', fakeRead)
        assert.equal(opts.rejectUnauthorized, false)
        assert.equal(opts.keepalive, '30')
        assert.equal(opts.clean, true)
        assert.deepEqual(opts.ca, Buffer.from('contents:/data/ca.pem'))
    })
})
