import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import { BehaviorSubject, Subject } from '../lib/observable.js'
import BaseStation from '../devices/base-station.js'
import BinarySensor from '../devices/binary-sensor.js'
import Keypad from '../devices/keypad.js'
import RangeExtender from '../devices/range-extender.js'
import SecurityPanel from '../devices/security-panel.js'
import config from '../lib/config.js'
import ring from '../lib/ring.js'
import { RingDeviceType } from '../lib/ring-client/index.js'
import state from '../lib/state.js'
import utils from '../lib/utils.js'

function makeMockLocation() {
    return {
        locationId: 'loc-berlin',
        id: 'loc-berlin',
        name: 'Berlin',
        onDataUpdate: new Subject(),
        getHistory: async () => [],
        armHome: async () => {},
        armAway: async () => {},
        disarm: async () => {},
        soundSiren: async () => {},
        silenceSiren: async () => {},
        restClient: { request: async () => [] },
    }
}

function makeMockDevice(location, overrides) {
    const data = {
        zid: overrides.id,
        name: overrides.name,
        deviceType: overrides.deviceType,
        commStatus: 'ok',
        batteryLevel: 100,
        tamperStatus: 'ok',
        ...overrides.data,
    }
    const onData = new BehaviorSubject(data)
    const calls = []
    return {
        id: overrides.id,
        zid: overrides.id,
        name: overrides.name,
        deviceType: overrides.deviceType,
        location,
        onData,
        calls,
        get data() {
            return onData.getValue()
        },
        setVolume: async (v) => {
            calls.push({ method: 'setVolume', arg: v })
            onData.next({ ...onData.getValue(), volume: v })
        },
        setInfo: async (body) => {
            calls.push({ method: 'setInfo', arg: body })
        },
    }
}

describe('Alarm devices and HA discovery', () => {
    it('publishes exact HA discovery schemas for Tims 7 alarm device types and fixes missing timestamp bug', async () => {
        const prevConfig = config.data
        const prevStateData = state.data
        const prevSave = state.saveStateFile
        config.data = {
            ring_topic: 'ring',
            hass_topic: 'homeassistant/status',
            disarm_code: '',
            enable_panic: false,
            location_ids: [],
        }
        state.data = { ring_token: '', systemId: 'sys', devices: {} }
        state.saveStateFile = () => {}

        const published = []
        const onPublish = (topic, message) => published.push({ topic, message })
        utils.event.on('mqtt_publish', onPublish)

        const location = makeMockLocation()
        const panelRaw = makeMockDevice(location, {
            id: 'panel-1',
            name: 'Security Panel',
            deviceType: RingDeviceType.SecurityPanel,
            data: {
                mode: 'none',
                supportedAlarmTypes: ['burglar-alarm'],
                siren: { state: 'off' },
                chirps: { 'contact-1': { type: 'cowbell' } },
            },
        })
        const contactRaw = makeMockDevice(location, {
            id: 'contact-1',
            name: 'Kitchen Contact',
            deviceType: RingDeviceType.ContactSensor,
            data: { subCategoryId: 2, faulted: false },
        })
        const motionRaw = makeMockDevice(location, {
            id: 'motion-1',
            name: 'Hall Motion',
            deviceType: RingDeviceType.MotionSensor,
            data: { faulted: false },
        })
        const glassRaw = makeMockDevice(location, {
            id: 'glass-1',
            name: 'Ring Glass Break Sensor',
            deviceType: RingDeviceType.GlassbreakSensor,
            data: { faulted: false },
        })
        const keypadRaw = makeMockDevice(location, {
            id: 'keypad-1',
            name: 'Hall Keypad',
            deviceType: RingDeviceType.Keypad,
            data: { volume: 0.5, chirps: 'disabled' },
        })
        const baseRaw = makeMockDevice(location, {
            id: 'base-1',
            name: 'Base Station',
            deviceType: RingDeviceType.BaseStation,
            data: { acStatus: 'ok', volume: 0.24 },
        })
        const extenderRaw = makeMockDevice(location, {
            id: 'ext-1',
            name: 'Range Extender',
            deviceType: RingDeviceType.RangeExtender,
            data: { acStatus: 'ok' },
        })
        const ignoredAdapter = makeMockDevice(location, {
            id: 'zwave-1',
            name: 'Z-Wave Adapter',
            deviceType: RingDeviceType.ZWaveAdapter,
        })

        const allRaw = [panelRaw, contactRaw, motionRaw, glassRaw, keypadRaw, baseRaw, extenderRaw, ignoredAdapter]
        const created = allRaw.map((d) => ring.createDevice(d, allRaw))

        try {
            assert.ok(created[0] instanceof SecurityPanel)
            assert.ok(created[1] instanceof BinarySensor)
            assert.ok(created[2] instanceof BinarySensor)
            assert.ok(created[3] instanceof BinarySensor)
            assert.ok(created[4] instanceof Keypad)
            assert.ok(created[5] instanceof BaseStation)
            assert.ok(created[6] instanceof RangeExtender)
            assert.equal(created[7], 'ignore')

            // Publish discovery for all created devices
            for (const dev of created.slice(0, 7)) {
                await dev.publishDiscovery()
            }

            const alarmCfg = published.find((p) => p.topic === 'homeassistant/alarm_control_panel/loc-berlin/panel-1_alarm/config')
            assert.ok(alarmCfg)
            const alarmJson = JSON.parse(alarmCfg.message)
            assert.equal(alarmJson.unique_id, 'panel-1')
            assert.equal(alarmJson.state_topic, 'ring/loc-berlin/alarm/panel-1/alarm/state')
            assert.equal(alarmJson.command_topic, 'ring/loc-berlin/alarm/panel-1/alarm/command')
            assert.equal(alarmJson.availability_topic, 'ring/loc-berlin/alarm/panel-1/status')
            assert.equal(alarmJson.device.mdl, 'Alarm Control Panel')

            const contactCfg = published.find((p) => p.topic === 'homeassistant/binary_sensor/loc-berlin/contact-1_contact/config')
            assert.ok(contactCfg)
            const contactJson = JSON.parse(contactCfg.message)
            assert.equal(contactJson.device_class, 'window')
            assert.equal(contactJson.device.mdl, 'Contact Sensor')

            const motionCfg = published.find((p) => p.topic === 'homeassistant/binary_sensor/loc-berlin/motion-1_motion/config')
            assert.equal(JSON.parse(motionCfg.message).device_class, 'motion')

            const glassCfg = published.find((p) => p.topic === 'homeassistant/binary_sensor/loc-berlin/glass-1_glassbreak/config')
            assert.equal(JSON.parse(glassCfg.message).device.mdl, 'Glassbreak Sensor')

            // Verify chirp tone translation ("Dinner Bell" -> "cowbell")
            await created[1].setChirpTone('Dinner Bell')
            assert.deepEqual(panelRaw.calls[0].arg, { device: { v1: { chirps: { 'contact-1': { type: 'cowbell' } } } } })

            // Regression test: missing eventOccurredTsMs must not throw ReferenceError (was `new Date(now)`)
            await created[0].updateAlarmAttributes({ context: { initiatingEntityType: 'keypad' } }, 'lastDisarmed')
            assert.equal(created[0].data.attributes.lastDisarmedBy, 'keypad')
            assert.ok(!Number.isNaN(Date.parse(created[0].data.attributes.lastDisarmedTime)))
        } finally {
            utils.event.off('mqtt_publish', onPublish)
            created.slice(0, 7).forEach((d) => d.stop())
            config.data = prevConfig
            state.data = prevStateData
            state.saveStateFile = prevSave
        }
    })
})
