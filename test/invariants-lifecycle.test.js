import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { mkdtemp, rm } from 'node:fs/promises'
import net from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, it } from 'node:test'
import { fileURLToPath } from 'node:url'
import BaseStation from '../devices/base-station.js'
import BinarySensor from '../devices/binary-sensor.js'
import Keypad from '../devices/keypad.js'
import SecurityPanel from '../devices/security-panel.js'
import config from '../lib/config.js'
import health from '../lib/health.js'
import main from '../lib/main.js'
import { connect, decodeRemainingLength, encodePublish, PacketType } from '../lib/mqtt-client/index.js'
import mqtt from '../lib/mqtt.js'
import { BehaviorSubject, Subject } from '../lib/observable.js'
import processHandlers from '../lib/process-handlers.js'
import ring from '../lib/ring.js'
import { Location } from '../lib/ring-client/location.js'
import { RingDevice as ClientRingDevice } from '../lib/ring-client/ring-device.js'
import { RingDeviceType } from '../lib/ring-client/ring-types.js'
import state from '../lib/state.js'
import utils from '../lib/utils.js'

async function getFreePort() {
    const srv = net.createServer()
    await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve))
    const { port } = srv.address()
    await new Promise((resolve) => srv.close(resolve))
    return port
}

describe('G7 invariants: device lifecycle, BaseStation volume probe & shutdown ordering', () => {
    it('F24: BaseStation re-publishes discovery when volume entity appears, never publishes to undefined topic, and restores origVolume on stop()', async () => {
        const prevConfig = config.data
        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }

        const published = []
        const onPublish = (topic, msg) => published.push({ topic, msg })
        utils.event.on('mqtt_publish', onPublish)

        // 24a: Discovery runs BEFORE detectVolumeAccess completes -> must re-publish discovery and populate volume.state_topic
        const location = { locationId: 'loc-f24', id: 'loc-f24', name: 'Home', onConnected: new BehaviorSubject(true), onDataUpdate: new Subject() }
        const onData = new BehaviorSubject({
            zid: 'base-1',
            name: 'Base Station',
            deviceType: RingDeviceType.BaseStation,
            commStatus: 'ok',
            acStatus: 'ok',
            volume: 0.4,
        })
        const volumeCalls = []
        const rawBase = {
            id: 'base-1',
            zid: 'base-1',
            name: 'Base Station',
            deviceType: RingDeviceType.BaseStation,
            location,
            onData,
            get data() { return onData.getValue() },
            setVolume: async (v) => {
                volumeCalls.push(v)
                onData.next({ ...onData.getValue(), volume: v })
            },
        }

        const origWait = BaseStation.prototype.waitVolumeProbe
        let releaseProbe
        BaseStation.prototype.waitVolumeProbe = function () {
            return new Promise((resolve) => {
                this.resolveVolumeDetectWait = resolve
                releaseProbe = resolve
            })
        }

        try {
            const base = new BaseStation({ device: rawBase })
            try {
                // Let setVolume(testVolume) run and pause inside waitVolumeProbe
                await new Promise((r) => setImmediate(r))
                // Run publishDiscovery BEFORE volume entity exists
                await base.publishDiscovery()
                base.availabilityState = 'online'
                assert.equal(base.entity.volume, undefined)

                // Now complete volume probe
                releaseProbe()
                await new Promise((r) => setImmediate(r))
                await new Promise((r) => setImmediate(r))

                assert.ok(base.entity.volume, 'volume entity should be added after successful probe')
                assert.equal(
                    base.entity.volume.state_topic,
                    'ring/loc-f24/alarm/base-1/volume/state',
                    'volume.state_topic must be populated via re-published discovery'
                )

                published.length = 0
                base.publishState()
                assert.equal(
                    published.some((p) => p.topic === undefined),
                    false,
                    'publishState must never publish to undefined topic'
                )
                assert.ok(published.some((p) => p.topic === 'ring/loc-f24/alarm/base-1/volume/state'))
            } finally {
                base.stop()
            }

            // 24b: Calling stop() mid-probe after setVolume(testVolume) must restore origVolume
            const volumeCalls2 = []
            const onData2 = new BehaviorSubject({
                zid: 'base-2',
                name: 'Base Station 2',
                deviceType: RingDeviceType.BaseStation,
                commStatus: 'ok',
                acStatus: 'ok',
                volume: 0.5,
            })
            const rawBase2 = {
                id: 'base-2',
                zid: 'base-2',
                name: 'Base Station 2',
                deviceType: RingDeviceType.BaseStation,
                location,
                onData: onData2,
                get data() { return onData2.getValue() },
                setVolume: async (v) => {
                    volumeCalls2.push(v)
                    onData2.next({ ...onData2.getValue(), volume: v })
                },
            }
            const base2 = new BaseStation({ device: rawBase2 })
            try {
                await new Promise((r) => setImmediate(r))
                assert.deepEqual(volumeCalls2, [0.51])
                // Stop while probe wait is in flight
                base2.stop()
                await new Promise((r) => setImmediate(r))
                assert.deepEqual(volumeCalls2, [0.51, 0.5], 'stop() mid-probe must restore origVolume')
            } finally {
                base2.stop()
            }
        } finally {
            BaseStation.prototype.waitVolumeProbe = origWait
            utils.event.off('mqtt_publish', onPublish)
            config.data = prevConfig
        }
    })

    it('F25: RingSocketDevice.publish() aborts if location disconnects or shutdown begins mid-sleep', async () => {
        const prevConfig = config.data
        const prevStateData = state.data
        const prevSleep = utils.sleep
        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }
        state.data = { ring_token: '', systemId: 'sys-f25', devices: {} }

        const published = []
        const onPublish = (topic, msg) => published.push({ topic, msg })
        utils.event.on('mqtt_publish', onPublish)

        const location = { locationId: 'loc-f25', id: 'loc-f25', name: 'Home', onConnected: new BehaviorSubject(true) }
        const onData = new BehaviorSubject({
            zid: 'sens-f25',
            name: 'Window',
            deviceType: RingDeviceType.ContactSensor,
            subCategoryId: 2,
            commStatus: 'ok',
            faulted: false,
        })
        const rawSensor = {
            id: 'sens-f25',
            zid: 'sens-f25',
            name: 'Window',
            deviceType: RingDeviceType.ContactSensor,
            location,
            onData,
            get data() { return onData.getValue() },
        }

        let nextSleepResolver = null
        let blockNextSleep = true
        utils.sleep = () => {
            if (!blockNextSleep) {
                return Promise.resolve()
            }
            blockNextSleep = false
            return new Promise((resolve) => { nextSleepResolver = resolve })
        }

        const sensor = new BinarySensor({ device: rawSensor })
        try {
            // 25a: Location disconnects during sleep after publishDiscovery
            blockNextSleep = true
            const p1 = sensor.publish(true)
            await new Promise((r) => setImmediate(r))
            location.onConnected.next(false)
            published.length = 0
            nextSleepResolver()
            await p1

            assert.notEqual(sensor.availabilityState, 'online', 'must not flip online after location disconnected mid-publish')
            assert.equal(
                published.some((p) => p.topic === sensor.availabilityTopic && p.msg === 'online'),
                false
            )

            // 25b: Shutdown begins during sleep after publishDiscovery
            location.onConnected.next(true)
            blockNextSleep = true
            const p2 = sensor.publish(true)
            await new Promise((r) => setImmediate(r))
            sensor.shutdown = true
            published.length = 0
            nextSleepResolver()
            await p2

            assert.notEqual(sensor.availabilityState, 'online', 'must not flip online after shutdown began mid-publish')
            assert.equal(published.length, 0, 'must not publish online or state after shutdown began')
        } finally {
            nextSleepResolver?.()
            sensor.stop()
            utils.sleep = prevSleep
            utils.event.off('mqtt_publish', onPublish)
            config.data = prevConfig
            state.data = prevStateData
        }
    })

    it('F26: RingDevice.stop() detaches utils.event command listeners and blocks post-stop processCommand', async () => {
        const prevConfig = config.data
        const prevStateData = state.data
        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }
        state.data = { ring_token: '', systemId: 'sys-f26', devices: {} }

        const location = { locationId: 'loc-f26', id: 'loc-f26', name: 'Home', onConnected: new BehaviorSubject(true) }
        const onData = new BehaviorSubject({
            zid: 'sens-f26',
            name: 'Door',
            deviceType: RingDeviceType.ContactSensor,
            subCategoryId: 1,
            commStatus: 'ok',
            faulted: false,
        })
        const rawSensor = {
            id: 'sens-f26',
            zid: 'sens-f26',
            name: 'Door',
            deviceType: RingDeviceType.ContactSensor,
            location,
            onData,
            get data() { return onData.getValue() },
        }

        const sensor = new BinarySensor({ device: rawSensor })
        let commandCalls = 0
        sensor.processCommand = () => { commandCalls++ }

        try {
            await sensor.publishDiscovery()
            const cmdTopic = sensor.entity.bypass_mode.command_topic
            assert.equal(utils.event.listenerCount(cmdTopic), 1)

            sensor.stop()
            assert.equal(utils.event.listenerCount(cmdTopic), 0, 'stop() must remove command listeners from utils.event')

            utils.event.emit(cmdTopic, 'bypass_mode/command', 'Always')
            assert.equal(commandCalls, 0, 'stopped device must never execute processCommand')
        } finally {
            sensor.stop()
            config.data = prevConfig
            state.data = prevStateData
        }
    })

    it('F29: HealthService.stop() closes stuck open sockets promptly instead of blocking shutdown', async () => {
        const port = await getFreePort()
        await health.start(port, () => ({
            mqttConnected: true,
            ringApiConnected: true,
            locationsTotal: 1,
            locationsConnected: 1,
        }))

        const clientSock = net.createConnection({ host: '127.0.0.1', port })
        try {
            await new Promise((resolve, reject) => {
                clientSock.once('connect', resolve)
                clientSock.once('error', reject)
            })
            // Send an incomplete HTTP request so the connection stays active (non-idle)
            clientSock.write('GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\n')
            await new Promise((r) => setTimeout(r, 15))

            await Promise.race([
                health.stop(),
                new Promise((_, reject) => setTimeout(() => reject(new Error('health.stop() hung on active open socket')), 300)),
            ])
        } finally {
            clientSock.destroy()
            if (health.server) {
                health.server.closeAllConnections?.()
                health.server.close()
                health.server = null
            }
        }
    })

    it('F30: ProcessHandlers.shutdown() marks ring and all devices shutting down before health.stop() and guarantees process.exit', async () => {
        const prevPhShuttingDown = processHandlers.shuttingDown
        const prevMainShuttingDown = main.shuttingDown
        const prevRingShuttingDown = ring.shuttingDown
        const prevRingDevices = ring.devices
        const prevHealthStop = health.stop
        const prevRingShutdown = ring.shutdown
        const prevStateFlush = state.flushIfDirty
        const prevMqttShutdown = mqtt.shutdown
        const prevMsleep = utils.msleep
        const prevExit = process.exit

        const events = []
        const exitCodes = []
        let stateDuringHealthStop = null

        const devOnline = {
            availabilityState: 'online',
            shutdown: false,
            offline() { events.push('offline:online-dev'); this.availabilityState = 'offline' },
        }
        const devUnpublished = {
            availabilityState: 'unpublished',
            shutdown: false,
            offline() { events.push('offline:unpub-dev') },
        }

        processHandlers.shuttingDown = false
        main.shuttingDown = false
        ring.shuttingDown = false
        ring.devices = [devOnline, devUnpublished]
        utils.msleep = async () => {}
        health.stop = async () => {
            stateDuringHealthStop = {
                ringShuttingDown: ring.shuttingDown,
                onlineDevShutdown: devOnline.shutdown,
                unpublishedDevShutdown: devUnpublished.shutdown,
            }
            events.push('health.stop')
            throw new Error('simulated health stop error')
        }
        ring.shutdown = () => { events.push('ring.shutdown') }
        state.flushIfDirty = async () => { events.push('state.flushIfDirty') }
        mqtt.shutdown = async () => { events.push('mqtt.shutdown') }
        process.exit = (code) => { exitCodes.push(code) }

        try {
            await processHandlers.shutdown(7)

            assert.deepEqual(stateDuringHealthStop, {
                ringShuttingDown: true,
                onlineDevShutdown: true,
                unpublishedDevShutdown: true,
            }, 'ring.shuttingDown and all device.shutdown flags must be set BEFORE awaiting health.stop()')
            assert.ok(events.includes('offline:online-dev'))
            assert.ok(!events.includes('offline:unpub-dev'))
            assert.ok(events.includes('ring.shutdown'))
            assert.ok(events.includes('state.flushIfDirty'))
            assert.ok(events.includes('mqtt.shutdown'))
            assert.deepEqual(exitCodes, [7], 'process.exit(exitCode) must be guaranteed even when a teardown step throws')
        } finally {
            processHandlers.shuttingDown = prevPhShuttingDown
            main.shuttingDown = prevMainShuttingDown
            ring.shuttingDown = prevRingShuttingDown
            ring.devices = prevRingDevices
            health.stop = prevHealthStop
            ring.shutdown = prevRingShutdown
            state.flushIfDirty = prevStateFlush
            mqtt.shutdown = prevMqttShutdown
            utils.msleep = prevMsleep
            process.exit = prevExit
        }
    })

    it('N2: contains command dispatch throws/rejections without tearing down MQTT or leaking unhandled rejections', async () => {
        const prevConfig = config.data
        const prevStateData = state.data
        const prevSave = state.saveStateFile
        const prevMqttClient = mqtt.client
        const prevMqttConnected = mqtt.connected
        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: true }
        state.data = { ring_token: '', systemId: 'sys-n2', devices: {} }
        state.saveStateFile = () => {}

        const sockets = new Set()
        let brokerSock = null
        const server = net.createServer((sock) => {
            sock.setNoDelay(true)
            sockets.add(sock)
            sock.once('close', () => sockets.delete(sock))
            let rx = Buffer.alloc(0)
            sock.on('data', (chunk) => {
                rx = Buffer.concat([rx, chunk])
                while (rx.length >= 2) {
                    const type = rx[0] >> 4
                    const rem = decodeRemainingLength(rx, 1)
                    if (!rem || rx.length < 1 + rem.bytesRead + rem.value) {
                        break
                    }
                    const total = 1 + rem.bytesRead + rem.value
                    rx = rx.subarray(total)
                    if (type === PacketType.CONNECT) {
                        brokerSock = sock
                        sock.write(Buffer.from([0x20, 0x02, 0x00, 0x00]))
                    }
                }
            })
        })
        await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
        const { port } = server.address()

        const client = connect(`mqtt://127.0.0.1:${port}`, { keepalive: 60 })
        const socketErrors = []
        const socketCloses = []
        client.on('error', (err) => socketErrors.push(err))
        client.on('close', () => socketCloses.push(true))

        const loc = new Location(
            { location_id: 'loc-n2', name: 'Home' },
            { hasHubs: true, hasAlarmBaseStation: true },
            { request: async () => [] }
        )
        loc.assets = []

        // Real ClientRingDevice with volume: undefined -> supportsVolume === false
        const rawKeypadNoVol = new ClientRingDevice(
            { zid: 'kp-n2', name: 'Keypad', deviceType: RingDeviceType.Keypad, commStatus: 'ok' },
            loc,
            'asset-1'
        )
        const keypadNoVol = new Keypad({ device: rawKeypadNoVol })

        // Throwing listener on utils.event to verify lib/mqtt.js transport isolation
        const throwTopic = 'ring/loc-n2/alarm/boom/cmd'
        const throwingListener = () => { throw new Error('listener boom') }
        utils.event.on(throwTopic, throwingListener)

        // Probe topic delivered AFTER the throwing commands to verify live socket stays healthy
        const probeTopic = 'ring/loc-n2/alarm/probe/cmd'
        let probeReceived = null
        let resolveProbe
        const probeDone = new Promise((resolve) => { resolveProbe = resolve })
        const probeListener = (cmd, payload) => {
            probeReceived = { cmd, payload }
            resolveProbe()
        }
        utils.event.on(probeTopic, probeListener)

        const rawPanel = new ClientRingDevice(
            {
                zid: 'panel-n2',
                name: 'Panel',
                deviceType: RingDeviceType.SecurityPanel,
                mode: 'none',
                supportedAlarmTypes: ['burglar-alarm'],
                chirps: { 'sens-n2': { type: 'none' } },
            },
            loc,
            'asset-1'
        )
        const panel = new SecurityPanel({ device: rawPanel })

        // Devices with rejecting setVolume / setInfo to verify zero unhandledRejections
        const rejectErr = new Error('ws reconnecting')
        const rawKeypadRej = {
            id: 'kp-rej',
            zid: 'kp-rej',
            name: 'Keypad Rej',
            deviceType: RingDeviceType.Keypad,
            location: loc,
            supportsVolume: true,
            onData: new BehaviorSubject({ zid: 'kp-rej', name: 'Keypad Rej', deviceType: RingDeviceType.Keypad, volume: 0.5 }),
            get data() { return this.onData.getValue() },
            setVolume: () => Promise.reject(rejectErr),
            setInfo: () => Promise.reject(rejectErr),
        }
        const keypadRej = new Keypad({ device: rawKeypadRej })

        const rawBaseRej = {
            id: 'base-rej',
            zid: 'base-rej',
            name: 'Base Rej',
            deviceType: RingDeviceType.BaseStation,
            location: loc,
            supportsVolume: true,
            onData: new BehaviorSubject({ zid: 'base-rej', name: 'Base Rej', deviceType: RingDeviceType.BaseStation, volume: 0.5, acStatus: 'ok' }),
            get data() { return this.onData.getValue() },
            setVolume: () => Promise.reject(rejectErr),
        }
        const baseRej = new BaseStation({ device: rawBaseRej })

        const rawPanelRej = {
            id: 'panel-rej',
            zid: 'panel-rej',
            name: 'Panel Rej',
            deviceType: RingDeviceType.SecurityPanel,
            location: loc,
            onData: new BehaviorSubject({
                zid: 'panel-rej',
                name: 'Panel Rej',
                deviceType: RingDeviceType.SecurityPanel,
                chirps: { 'sens-n2': { type: 'none' } },
            }),
            get data() { return this.onData.getValue() },
            setInfo: () => Promise.reject(rejectErr),
        }
        const rawSensorRej = {
            id: 'sens-n2',
            zid: 'sens-n2',
            name: 'Door Rej',
            deviceType: RingDeviceType.ContactSensor,
            location: loc,
            onData: new BehaviorSubject({
                zid: 'sens-n2',
                name: 'Door Rej',
                deviceType: RingDeviceType.ContactSensor,
                subCategoryId: 1,
                commStatus: 'ok',
                faulted: false,
            }),
            get data() { return this.onData.getValue() },
        }
        const sensorRej = new BinarySensor({ device: rawSensorRej, securityPanel: rawPanelRej })

        const unhandled = []
        const onUnhandled = (reason) => unhandled.push(reason)
        process.on('unhandledRejection', onUnhandled)

        try {
            mqtt.client = client
            mqtt.connected = false
            mqtt.start()

            await new Promise((resolve, reject) => {
                client.once('connect', resolve)
                client.once('error', reject)
            })

            await keypadNoVol.publishDiscovery()
            const volCmdTopic = keypadNoVol.entity.volume.command_topic
            assert.equal(volCmdTopic, 'ring/loc-n2/alarm/kp-n2/volume/command')

            // (a) Inbound MQTT command for Keypad with volume: undefined + throwing listener must NOT tear down socket
            brokerSock.write(encodePublish({ topic: volCmdTopic, payload: '50', qos: 0 }))
            brokerSock.write(encodePublish({ topic: throwTopic, payload: 'x', qos: 0 }))
            brokerSock.write(encodePublish({ topic: probeTopic, payload: 'ok', qos: 0 }))

            await Promise.race([
                probeDone,
                new Promise((_, reject) => setTimeout(() => reject(new Error('MQTT socket tore down or dropped follow-up message')), 500)),
            ])
            assert.deepEqual(probeReceived, { cmd: 'probe/cmd', payload: 'ok' })
            assert.equal(client.connected, true, 'MQTT socket must remain connected')
            assert.equal(socketErrors.length, 0, 'MQTT client must not emit socket errors from command handlers')
            assert.equal(socketCloses.length, 0, 'MQTT socket must not close from command handler errors')

            // (b) SecurityPanel panic with empty location.assets must reject inside Location.triggerAlarm and be caught cleanly
            await panel.setPoliceMode('ON')
            await panel.setFireMode('ON')

            // (c) Rejecting setVolume / setInfo calls must be caught with zero unhandledRejections
            keypadRej.setVolumeLevel('50')
            keypadRej.setChirpsState('ON')
            baseRej.setVolumeLevel('50')
            await sensorRej.setChirpTone('Ding Dong')

            await new Promise((r) => setTimeout(r, 20))
            assert.equal(unhandled.length, 0, `Expected zero unhandled rejections, got: ${unhandled.map((e) => e?.message).join(', ')}`)
        } finally {
            process.off('unhandledRejection', onUnhandled)
            utils.event.off(throwTopic, throwingListener)
            utils.event.off(probeTopic, probeListener)
            keypadNoVol.stop()
            panel.stop()
            keypadRej.stop()
            baseRej.stop()
            sensorRej.stop()
            loc.disconnect()
            await client.endAsync()
            for (const s of sockets) {
                s.destroy()
            }
            await new Promise((resolve) => server.close(resolve))
            mqtt.client = prevMqttClient
            mqtt.connected = prevMqttConnected
            config.data = prevConfig
            state.data = prevStateData
            state.saveStateFile = prevSave
        }
    })

    it('N5: exits with non-zero code when Main.start() fails fatally (e.g. health port EADDRINUSE)', async () => {
        const blocker = net.createServer()
        await new Promise((resolve) => blocker.listen(0, '127.0.0.1', resolve))
        const { port } = blocker.address()
        const dir = await mkdtemp(join(tmpdir(), 'ring-mqtt-n5-'))
        const entryPath = fileURLToPath(new URL('../ring-mqtt.js', import.meta.url))

        try {
            const result = await new Promise((resolve, reject) => {
                const child = spawn(process.execPath, [entryPath], {
                    env: {
                        ...process.env,
                        MQTTHOST: '127.0.0.1',
                        RINGTOKEN: 'test-token',
                        HEALTH_PORT: String(port),
                        RING_DATA_DIR: dir,
                    },
                    stdio: ['ignore', 'pipe', 'pipe'],
                })
                let stderr = ''
                child.stderr.on('data', (chunk) => { stderr += chunk.toString() })
                const timer = setTimeout(() => {
                    child.kill('SIGKILL')
                    reject(new Error('ring-mqtt.js child timed out on startup failure'))
                }, 5000)
                child.once('error', (err) => {
                    clearTimeout(timer)
                    reject(err)
                })
                child.once('exit', (code, signal) => {
                    clearTimeout(timer)
                    resolve({ code, signal, stderr })
                })
            })

            assert.equal(result.signal, null)
            assert.equal(result.code, 1, `Expected exit code 1 on fatal startup EADDRINUSE, got ${result.code}`)
            assert.match(result.stderr, /Fatal startup error/i)
        } finally {
            await new Promise((resolve) => blocker.close(resolve))
            await rm(dir, { recursive: true, force: true })
        }
    })
})
