import { styleText } from 'node:util'
import debugModule from './debug.js'
import BaseStation from '../devices/base-station.js'
import BinarySensor from '../devices/binary-sensor.js'
import Keypad from '../devices/keypad.js'
import RangeExtender from '../devices/range-extender.js'
import SecurityPanel from '../devices/security-panel.js'
import { RingApi, RingDeviceType } from './ring-client/index.js'
import utils from './utils.js'

const debug = debugModule('ring-mqtt')

const ignoredDeviceTypes = new Set([
    'access-code',
    'access-code.vault',
    'adapter.sidewalk',
    'adapter.zigbee',
    'adapter.zwave',
    'adapter.shadow',
    'adapter.ringnet',
    'thermostat-operating-status',
])

export default new class RingMqtt {
    constructor() {
        this.locations = []
        this.devices = []
        this.client = null
        this.ringApiConnected = false
        this.mqttConnected = false
        this.republishCount = 6
        this.refreshToken = undefined
        this.shuttingDown = false
        this.tokenWatchInterval = null
        this.listenersRegistered = false
        this.subscriptions = []
        this.republishLoops = new Map()
        this.discoveryPromise = null
    }

    registerListeners() {
        if (this.listenersRegistered) {
            return
        }
        this.listenersRegistered = true

        utils.event.on('mqtt_state', async (mqttState) => {
            if (mqttState === 'connected') {
                this.mqttConnected = true
                try {
                    if (this.locations.length > 0) {
                        debug('MQTT connection re-established, republishing Ring locations...')
                        await this.publishLocations()
                    } else {
                        debug('MQTT connection established, processing Ring locations...')
                        await this.initRingData()
                        if (this.mqttConnected && !this.shuttingDown) {
                            await this.publishLocations()
                        }
                    }
                } catch (error) {
                    debug(styleText('yellowBright', `Failed to initialize or publish Ring locations: ${error?.message || error}`))
                }
            } else {
                this.mqttConnected = false
            }
        })

        utils.event.on('ha_status', async (topic, message) => {
            debug(`Home Assistant state topic ${topic} received message: ${message}`)
            if (message === 'online') {
                if (this.republishLoops.size > 0) {
                    debug('Home Assistant restart detected during existing republish cycle')
                    debug('Resetting device config/state republish count')
                    this.republishCount = 6
                    for (const loopState of this.republishLoops.values()) {
                        loopState.remaining = 6
                        loopState.pending = true
                    }
                    for (const location of this.locations) {
                        if (!this.republishLoops.has(location.locationId) &&
                            this.devices.some((d) => d.locationId === location.locationId)) {
                            this.publishDevices(location, undefined, 6)
                        }
                    }
                } else {
                    debug('Home Assistant restart detected, resending device config/state in 15 seconds')
                    await utils.sleep(15)
                    if (this.shuttingDown) {
                        return
                    }
                    this.republishCount = 6
                    this.publishLocations()
                }
            }
        })

        // Recover if Ring service outage cleared the in-memory refreshToken
        this.tokenWatchInterval = setInterval(() => {
            if (this.client && !this.client.restClient.refreshToken && this.refreshToken) {
                debug(styleText('yellow', 'Possible Ring service outage detected, restoring refresh token from latest state'))
                this.client.restClient.setRefreshToken(this.refreshToken)
            }
        }, 60000)
        this.tokenWatchInterval.unref?.()
    }

    async init(state, generatedToken) {
        this.registerListeners()

        if (generatedToken) {
            this.refreshToken = generatedToken
            state.updateToken(generatedToken)
        } else {
            this.refreshToken = state.data.ring_token
        }

        if (this.client) {
            try {
                debug('A new refresh token was generated, attempting to re-establish connection to Ring API')
                this.client.restClient.setRefreshToken(this.refreshToken)
                await utils.sleep(2)
                await this.client.getProfile()
                this.ringApiConnected = true
                debug('Successfully re-established connection to Ring API using generated refresh token')
            } catch (error) {
                debug(styleText('yellowBright', error.message))
                debug(styleText('yellowBright', 'Failed to re-establish connection to Ring API using generated refresh token'))
            }
        } else {
            const locationIds = utils.config().location_ids
            const ringAuth = {
                refreshToken: this.refreshToken,
                systemId: state.data.systemId,
                controlCenterDisplayName: `ring-mqtt-${state.data.systemId.slice(-5)}`,
                ...(Array.isArray(locationIds) && locationIds.length > 0 ? { locationIds } : {}),
            }

            let tokenSub = null
            let tokenRotated = false
            try {
                debug(`Attempting connection to Ring API using ${generatedToken ? 'generated' : 'saved'} refresh token...`)
                this.client = new RingApi(ringAuth)
                tokenSub = this.client.onRefreshTokenUpdated.subscribe(({ newRefreshToken, oldRefreshToken }) => {
                    if (!oldRefreshToken) {
                        return
                    }
                    debug('Received updated refresh token')
                    tokenRotated = true
                    this.refreshToken = newRefreshToken
                    state.updateToken(newRefreshToken)
                })
                await utils.sleep(2)
                await this.client.getProfile()
                this.subscriptions.push(tokenSub)
                tokenSub = null
                this.ringApiConnected = true
                utils.event.emit('ring_api_state', 'connected')
                debug(`Successfully established connection to Ring API using ${generatedToken ? 'generated' : 'saved'} token`)
            } catch (error) {
                if (tokenSub) {
                    tokenSub.unsubscribe()
                }
                if (tokenRotated) {
                    await state.flushIfDirty?.()
                }
                if (this.client) {
                    this.client.disconnect()
                }
                this.client = null
                this.ringApiConnected = false
                debug(styleText('yellowBright', error.message))
                debug(styleText('yellowBright', `Failed to establish connection to Ring API using ${generatedToken ? 'generated' : 'saved'} refresh token`))
            }
        }

        return this.client
    }

    initRingData() {
        if (this.discoveryPromise) {
            return this.discoveryPromise
        }
        this.discoveryPromise = this._runDiscovery().finally(() => {
            this.discoveryPromise = null
        })
        return this.discoveryPromise
    }

    async _runDiscovery() {
        await utils.sleep(2)

        const locations = await this.client.getLocations()

        debug(styleText('green', '-'.repeat(90)))
        debug(styleText('white', 'This account has access to the following locations:'))
        locations.forEach((location) => {
            debug(`           ${styleText('green', location.name)}${styleText('cyan', ` (${location.id})`)}`)
        })
        debug(styleText('green', '-'.repeat(90)))
        debug(styleText('white', 'Starting Device Discovery...'))

        for (const location of locations) {
            const unsupportedDevices = []
            const existingLocation = this.locations.find((l) => l.locationId === location.locationId)

            if (existingLocation) {
                debug(`${styleText('white', 'Existing location: ')}${styleText('green', location.name)}${styleText('cyan', ` (${location.id})`)}`)
            } else {
                debug(`${styleText('white', 'New location: ')}${styleText('green', location.name)}${styleText('cyan', ` (${location.id})`)}`)
            }

            let suppressInterval = 0
            const logInterval = setInterval(() => {
                if (suppressInterval % 30 === 0 && location.offlineAssets.length > 0) {
                    debug(`Location ${styleText('green', location.name)} is waiting for the following hubs to be fully online:`)
                    location.offlineAssets.forEach((offlineAssetUuid) => {
                        const asset = location.assets && location.assets.find((a) => a.uuid === offlineAssetUuid)
                        if (!asset) {
                            return
                        }
                        const assetName = asset.kind.startsWith('base_station')
                            ? 'Alarm Base Station'
                            : asset.kind.startsWith('beams_bridge')
                                ? 'Smart Lighting Bridge'
                                : asset.kind
                        debug(`  ${assetName} ${styleText('cyan', `(${asset.uuid})`)} status: ${styleText('red', asset.status)}`)
                    })
                }
                suppressInterval++
            }, 10000)
            logInterval.unref?.()

            let devices
            try {
                devices = await location.getDevices()
            } finally {
                clearInterval(logInterval)
            }

            if (!existingLocation) {
                location.isSubscribed = false
                location.isConnected = false
                this.locations.push(location)
            }

            for (const device of devices) {
                const deviceId = device.id
                let foundMessage = '  New device: '
                let ringDevice = this.devices.find((d) => d.deviceId === deviceId && d.locationId === location.locationId)
                if (ringDevice) {
                    foundMessage = '  Existing device: '
                } else {
                    ringDevice = this.createDevice(device, devices)
                    if (ringDevice === 'not-supported') {
                        unsupportedDevices.push(device.deviceType)
                        ringDevice = null
                    } else if (ringDevice === 'ignore') {
                        ringDevice = null
                    } else {
                        this.devices.push(ringDevice)
                    }
                }

                if (ringDevice) {
                    debug(`${styleText('white', foundMessage)}${styleText('green', ringDevice.deviceData.name)}${styleText('cyan', ` (${ringDevice.deviceId})`)}`)
                    const indent = ' '.repeat(foundMessage.length)
                    debug(styleText('gray', `${indent}${ringDevice.device.deviceType}`))
                }
            }

            unsupportedDevices.forEach((deviceType) => {
                debug(styleText('yellow', `  Unsupported device: ${deviceType}`))
            })
            await utils.sleep(1)
        }

        debug(styleText('white', 'Device Discovery Complete!'))
        debug(styleText('green', '-'.repeat(90)))
        await utils.sleep(1)
    }

    createDevice(device, allDevices) {
        const deviceInfo = { device }

        switch (device.deviceType) {
            case RingDeviceType.ContactSensor:
            case RingDeviceType.MotionSensor:
            case RingDeviceType.GlassbreakSensor:
                deviceInfo.securityPanel = allDevices.find((d) => d.deviceType === RingDeviceType.SecurityPanel)
                return new BinarySensor(deviceInfo)
            case RingDeviceType.SecurityPanel:
                if (device.data.supportedAlarmTypes?.includes('burglar-alarm')) {
                    deviceInfo.bypassCapableDevices = allDevices.filter((d) =>
                        d.deviceType === RingDeviceType.ContactSensor ||
                        d.deviceType === RingDeviceType.MotionSensor ||
                        d.deviceType === RingDeviceType.GlassbreakSensor
                    )
                    return new SecurityPanel(deviceInfo)
                }
                return 'ignore'
            case RingDeviceType.Keypad:
                return new Keypad(deviceInfo)
            case RingDeviceType.BaseStation:
            case RingDeviceType.BaseStationPro:
                return new BaseStation(deviceInfo)
            case RingDeviceType.RangeExtender:
                return new RangeExtender(deviceInfo)
            default:
                if (ignoredDeviceTypes.has(device.deviceType)) {
                    return 'ignore'
                }
                return 'not-supported'
        }
    }

    async publishLocations() {
        for (const location of this.locations) {
            const devices = this.devices.filter((d) => d.locationId === location.locationId)
            if (devices.length === 0) {
                debug(`No devices found for location ID ${location.id}`)
                continue
            }

            if (location.hasHubs && !location.isSubscribed) {
                location.isSubscribed = true
                this.subscriptions.push(
                    location.onConnected.subscribe(async (connected) => {
                        if (this.shuttingDown) {
                            return
                        }
                        if (connected) {
                            if (!location.isConnected) {
                                location.isConnected = true
                                debug(`Websocket for location id ${location.locationId} is connected`)
                                this.publishDevices(location)
                            }
                        } else {
                            await utils.sleep(30)
                            if (this.shuttingDown) {
                                return
                            }
                            if (!location.onConnected.getValue()) {
                                location.isConnected = false
                                debug(`Websocket for location id ${location.locationId} is disconnected`)
                                this.devices.forEach((device) => {
                                    if (device.locationId === location.locationId) {
                                        device.offline()
                                    }
                                })
                            }
                        }
                    })
                )
            } else {
                this.publishDevices(location)
            }
        }
    }

    publishDevices(location, intervalSec = 30, count = Math.max(this.republishCount, 1)) {
        const targetCount = Math.max(count, 1)
        const existing = this.republishLoops.get(location.locationId)
        if (existing) {
            existing.remaining = Math.max(existing.remaining, targetCount)
            existing.pending = true
            return existing.promise
        }

        const loopState = { remaining: targetCount, pending: false, promise: null }
        const run = async () => {
            try {
                while ((loopState.remaining > 0 || loopState.pending) && this.mqttConnected && !this.shuttingDown) {
                    loopState.pending = false
                    try {
                        const devices = this.devices.filter((d) => d.locationId === location.locationId)
                        const locationConnected = location.onConnected.getValue()
                        devices.forEach((device) => {
                            device.publish(locationConnected)
                        })
                    } catch (error) {
                        debug(error)
                    }
                    loopState.remaining = Math.max(0, loopState.remaining - 1)
                    if ((loopState.remaining > 0 || loopState.pending) && this.mqttConnected && !this.shuttingDown) {
                        await utils.sleep(intervalSec)
                    }
                }
            } finally {
                this.republishLoops.delete(location.locationId)
                if (this.republishLoops.size === 0) {
                    this.republishCount = 0
                }
            }
        }

        loopState.promise = run()
        this.republishLoops.set(location.locationId, loopState)
        return loopState.promise
    }

    getHealth() {
        const managedHubLocations = this.locations.filter(
            (l) => l.hasHubs && this.devices.some((d) => d.locationId === l.locationId)
        )
        return {
            ringApiConnected: Boolean(this.ringApiConnected && this.client?.restClient?.refreshToken),
            locationsTotal: managedHubLocations.length,
            locationsConnected: managedHubLocations.filter((l) => l.isConnected).length,
        }
    }

    shutdown() {
        this.shuttingDown = true
        this.ringApiConnected = false
        if (this.tokenWatchInterval) {
            clearInterval(this.tokenWatchInterval)
            this.tokenWatchInterval = null
        }
        this.subscriptions.forEach((sub) => sub.unsubscribe())
        this.subscriptions.length = 0
        this.devices.forEach((device) => device.stop?.())
        if (this.client) {
            this.client.disconnect()
            this.client = null
        }
    }
}()
