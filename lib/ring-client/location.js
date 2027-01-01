// Derived from ring-client-api@15.0.1 (MIT License, Copyright (c) 2022 Dusty Greif)
// Alarm-only Ring Location device registry and command API.

import { firstValueFrom, ReplaySubject, Subject } from '../observable.js'
import { appApi } from './http.js'
import { getReconnectDelay, LocationSocket } from './location-socket.js'
import { RingDevice } from './ring-device.js'
import { DispatchSignalType, RingDeviceType } from './ring-types.js'
import { Subscribed } from './subscribed.js'
import { generateUuid, getSearchQueryString, logError, logInfo } from './util.js'

export { getReconnectDelay }

const deviceListMessageType = 'DeviceInfoDocGetList'

export function flattenDeviceData(data) {
    if (!data || typeof data !== 'object') {
        return {}
    }
    return Object.assign({}, data.general && data.general.v2, data.device && data.device.v1)
}

export class Location extends Subscribed {
    seq = 1
    onMessage = new Subject()
    onDataUpdate = new Subject()
    onDeviceDataUpdate = new Subject()
    onDevices = new ReplaySubject(1)
    onSessionInfo = new Subject()
    securityPanel
    assets
    receivedAssetDeviceLists = []
    lastPublishedDeviceCount = -1
    offlineAssets = []
    trackedDevices = new Map()
    hasHubs
    hasAlarmBaseStation
    locationDetails
    options
    restClient
    socketManager

    constructor(locationDetails, options, restClient) {
        super()
        this.locationDetails = locationDetails
        this.options = options
        this.restClient = restClient
        this.hasHubs = this.options.hasHubs
        this.hasAlarmBaseStation = this.options.hasAlarmBaseStation

        this.socketManager = new LocationSocket({
            locationId: this.locationId,
            locationName: this.name,
            hasHubs: this.hasHubs,
            restClient: this.restClient,
            connectTimeoutMs: this.options.connectTimeoutMs,
            livenessIntervalMs: this.options.livenessIntervalMs,
            livenessTimeoutMs: this.options.livenessTimeoutMs,
            onAssetsUpdated: (supportedAssets) => {
                this.assets = supportedAssets
                this.receivedAssetDeviceLists.length = 0
                this.offlineAssets.length = 0
            },
            onOpen: (supportedAssets) => {
                supportedAssets.forEach((asset) => {
                    this.requestList(deviceListMessageType, asset.uuid).catch(() => {})
                })
            },
            onLivenessProbe: (supportedAssets) => {
                if (supportedAssets.length > 0) {
                    this.requestList(deviceListMessageType, supportedAssets[0].uuid).catch(() => {})
                }
            },
            onMessage: (message, channel, reconnect) => {
                this.onMessage.next(message)
                if (message.datatype === 'HubDisconnectionEventType') {
                    logInfo('Location connection told to reconnect')
                    reconnect()
                    return
                }
                if (channel === 'DataUpdate') {
                    this.onDataUpdate.next(message)
                }
            },
        })

        this.addSubscriptions(
            this.onMessage.subscribe((m) => {
                if (m?.msg === deviceListMessageType && Array.isArray(m.body)) {
                    this.handleDeviceList(m.body, m.src)
                }
            }),
            this.onDataUpdate.subscribe((message) => {
                if (message?.datatype === 'DeviceInfoDocType' && Array.isArray(message.body)) {
                    for (const item of message.body) {
                        if (item && typeof item === 'object') {
                            this.onDeviceDataUpdate.next(flattenDeviceData(item))
                        }
                    }
                }
                if (message?.msg === 'SessionInfo' && Array.isArray(message.body)) {
                    this.onSessionInfo.next(message.body)
                }
            }),
            this.onSessionInfo.subscribe((sessions) => {
                sessions.forEach(({ connectionStatus, assetUuid }) => {
                    const assetWasOffline = this.offlineAssets.includes(assetUuid)
                    const asset = this.assets && this.assets.find((x) => x.uuid === assetUuid)
                    if (!asset) {
                        return
                    }
                    if (connectionStatus === 'online') {
                        if (assetWasOffline) {
                            this.requestList(deviceListMessageType, assetUuid).catch(() => {})
                            this.offlineAssets = this.offlineAssets.filter((id) => id !== assetUuid)
                            logInfo(`Ring ${asset.kind} ${assetUuid} has come back online`)
                        }
                    } else if (!assetWasOffline) {
                        logError(`Ring ${asset.kind} ${assetUuid} is offline or on cellular backup. Waiting for status to change`)
                        this.offlineAssets.push(assetUuid)
                    }
                })
            })
        )
    }

    get onConnected() {
        return this.socketManager.onConnected
    }

    get reconnecting() {
        return this.socketManager.reconnecting
    }

    get reconnectAttempt() {
        return this.socketManager.reconnectAttempt
    }

    get reconnectTimer() {
        return this.socketManager.reconnectTimer
    }

    get activeSocket() {
        return this.socketManager.activeSocket
    }

    get disconnected() {
        return this.socketManager.disconnected
    }

    get connectionPromise() {
        return this.socketManager.connectionPromise
    }

    set connectionPromise(value) {
        this.socketManager.connectionPromise = value
    }

    scheduleReconnect(socket) {
        return this.socketManager.scheduleReconnect(socket)
    }

    createConnection() {
        return this.socketManager.createConnection()
    }

    getConnection() {
        return this.socketManager.getConnection()
    }

    handleDeviceList(deviceList, src) {
        if (!this.receivedAssetDeviceLists.includes(src)) {
            this.receivedAssetDeviceLists.push(src)
        }
        for (const data of deviceList) {
            const flatData = flattenDeviceData(data)
            if (!flatData.zid) {
                continue
            }
            const existingDevice = this.trackedDevices.get(flatData.zid)
            if (existingDevice) {
                existingDevice.updateData(flatData)
            } else {
                const device = new RingDevice(flatData, this, src)
                this.trackedDevices.set(device.zid, device)
            }
        }
        if (
            this.assets &&
            this.assets.every((asset) => this.receivedAssetDeviceLists.includes(asset.uuid)) &&
            this.trackedDevices.size !== this.lastPublishedDeviceCount
        ) {
            this.lastPublishedDeviceCount = this.trackedDevices.size
            this.onDevices.next([...this.trackedDevices.values()])
        }
    }

    get id() {
        return this.locationId
    }

    get locationId() {
        return this.locationDetails.location_id
    }

    get name() {
        return this.locationDetails.name
    }

    async sendMessage(message) {
        const connection = await this.getConnection()
        if (this.disconnected || connection?.disconnected) {
            throw new Error(`Location ${this.name} websocket is disconnected`)
        }
        if (connection.readyState !== WebSocket.OPEN) {
            throw new Error(`Location ${this.name} websocket is not open (readyState=${connection.readyState})`)
        }
        message.seq = this.seq++
        connection.send(JSON.stringify({
            channel: 'message',
            msg: message,
        }))
    }

    async sendCommandToSecurityPanel(commandType, data) {
        const securityPanel = await this.getSecurityPanel()
        return securityPanel.sendCommand(commandType, data)
    }

    async setAlarmMode(alarmMode, bypassSensorZids, timeoutMs = 15000) {
        const securityPanel = await this.getSecurityPanel()
        const controller = new AbortController()
        const updatedDataPromise = firstValueFrom(securityPanel.onData, {
            skip: 1,
            timeoutMs,
            signal: controller.signal,
        })
        updatedDataPromise.catch(() => {})
        try {
            await this.sendCommandToSecurityPanel('security-panel.switch-mode', {
                mode: alarmMode,
                bypass: bypassSensorZids,
            })
        } catch (err) {
            controller.abort()
            throw err
        }
        const updatedData = await updatedDataPromise
        if (updatedData.mode !== alarmMode) {
            throw new Error(`Failed to set alarm mode to "${alarmMode}". Sensors may require bypass.`)
        }
    }

    soundSiren() {
        return this.sendCommandToSecurityPanel('security-panel.sound-siren')
    }

    silenceSiren() {
        return this.sendCommandToSecurityPanel('security-panel.silence-siren')
    }

    requestList(listType, assetId) {
        return this.sendMessage({ msg: listType, dst: assetId })
    }

    async getDevices() {
        if (!this.hasHubs) {
            return []
        }
        if (!this.connectionPromise) {
            await this.getConnection()
        }
        return firstValueFrom(this.onDevices)
    }

    async getSecurityPanel() {
        if (this.securityPanel) {
            return this.securityPanel
        }
        const devices = await this.getDevices()
        const securityPanel = devices.find((device) => device.data.deviceType === RingDeviceType.SecurityPanel)
        if (!securityPanel) {
            throw new Error(`Could not find a security panel for location ${this.name} - ${this.id}`)
        }
        this.securityPanel = securityPanel
        return securityPanel
    }

    disarm() {
        return this.setAlarmMode('none')
    }

    armHome(bypassSensorZids) {
        return this.setAlarmMode('some', bypassSensorZids)
    }

    armAway(bypassSensorZids) {
        return this.setAlarmMode('all', bypassSensorZids)
    }

    getHistory(options = {}) {
        const query = {
            accountId: this.id,
            maxLevel: options.maxLevel || 50,
            ...options,
        }
        return this.restClient.request({
            url: appApi(`rs/history${getSearchQueryString(query)}`),
        })
    }

    async triggerAlarm(signalType) {
        const now = Date.now()
        const alarmSessionUuid = generateUuid()
        const baseStationAsset = this.assets && this.assets.find((x) => x.kind.startsWith('base_station'))
        if (!baseStationAsset) {
            throw new Error('Cannot dispatch panic events without an alarm base station')
        }
        return this.restClient.request({
            method: 'POST',
            url: appApi(`rs/monitoring/accounts/${this.id}/assets/${baseStationAsset.uuid}/userAlarm`),
            json: {
                alarmSessionUuid,
                currentTsMs: now,
                eventOccurredTime: now,
                signalType,
            },
        })
    }

    triggerBurglarAlarm() {
        return this.triggerAlarm(DispatchSignalType.Burglar)
    }

    triggerFireAlarm() {
        return this.triggerAlarm(DispatchSignalType.Fire)
    }

    disconnect() {
        this.socketManager.disconnect()
        this.unsubscribe()
        for (const device of this.trackedDevices.values()) {
            device.disconnect()
        }
        this.trackedDevices.clear()
        this.onDevices.complete()
    }
}
