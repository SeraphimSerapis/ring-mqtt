// Derived from ring-client-api@15.0.1 (MIT License, Copyright (c) 2022 Dusty Greif)
// Alarm-only location WebSocket client using Node's native global WebSocket.

import { BehaviorSubject, firstValueFrom, ReplaySubject, Subject } from '../observable.js'
import { appApi } from './rest-client.js'
import { RingDevice } from './ring-device.js'
import { DispatchSignalType, isWebSocketSupportedAsset, RingDeviceType } from './ring-types.js'
import { Subscribed } from './subscribed.js'
import { generateUuid, getSearchQueryString, logDebug, logError, logInfo } from './util.js'

const deviceListMessageType = 'DeviceInfoDocGetList'
const wsReconnectBaseMs = 1000
const wsReconnectMaxMs = 60 * 1000

export function getReconnectDelay(attempt, random = Math.random) {
    const wait = Math.min(wsReconnectBaseMs * 2 ** attempt, wsReconnectMaxMs)
    const minWait = wait * 0.8
    const maxWait = Math.min(wait * 1.2, wsReconnectMaxMs)
    return Math.round(minWait + (maxWait - minWait) * random())
}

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
    onConnected = new BehaviorSubject(false)
    reconnecting = false
    reconnectAttempt = 0
    reconnectTimer = null
    resolveReconnectWait = null
    abortConnect = null
    activeSocket = null
    disconnected = false
    connectionPromise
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

    constructor(locationDetails, options, restClient) {
        super()
        this.locationDetails = locationDetails
        this.options = options
        this.restClient = restClient
        this.hasHubs = this.options.hasHubs
        this.hasAlarmBaseStation = this.options.hasAlarmBaseStation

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

    scheduleReconnect(socket) {
        if (this.disconnected) {
            this.onConnected.next(false)
            return Promise.resolve({ disconnected: true })
        }
        if (socket && this.activeSocket && socket !== this.activeSocket) {
            return this.connectionPromise || Promise.resolve({ disconnected: true })
        }
        if (this.reconnecting && this.connectionPromise) {
            return this.connectionPromise
        }
        this.onConnected.next(false)
        this.reconnecting = true
        const targetSocket = socket || this.activeSocket
        if (targetSocket && this.activeSocket === targetSocket) {
            this.activeSocket = null
        }
        if (targetSocket) {
            try {
                targetSocket.close()
            } catch {
                // ignore already closed socket
            }
        }
        const waitMs = getReconnectDelay(this.reconnectAttempt++)
        logInfo(`Reconnecting location websocket connection in ${Math.round(waitMs / 1000)}s`)
        this.connectionPromise = new Promise((resolve) => {
            this.resolveReconnectWait = resolve
            this.reconnectTimer = setTimeout(() => {
                this.reconnectTimer = null
                this.resolveReconnectWait = null
                resolve()
            }, waitMs)
            this.reconnectTimer.unref?.()
        }).then(() => {
            this.reconnecting = false
            if (this.disconnected) {
                return { disconnected: true }
            }
            return this.createConnection()
        })
        return this.connectionPromise
    }

    async createConnection() {
        if (this.disconnected) {
            return { disconnected: true }
        }

        let assets
        let ticket
        let host
        try {
            logInfo('Creating location websocket connection - ' + this.name)
            ;({ assets, ticket, host } = await this.restClient.request({
                url: appApi(`clap/tickets?locationID=${this.id}&enableExtendedEmergencyCellUsage=true&requestedTransport=ws`),
            }))
        } catch (err) {
            logError(`Failed to acquire websocket ticket for location ${this.name}: ${err?.message || err}`)
            return this.scheduleReconnect()
        }

        if (this.disconnected) {
            return { disconnected: true }
        }

        const supportedAssets = Array.isArray(assets) ? assets.filter(isWebSocketSupportedAsset) : []
        this.assets = supportedAssets
        this.receivedAssetDeviceLists.length = 0
        this.offlineAssets.length = 0

        if (!supportedAssets.length) {
            const errorMessage = `No assets (alarm hubs or beam bridges) found for location ${this.name} - ${this.id}`
            logError(errorMessage)
            return this.scheduleReconnect()
        }

        if (this.activeSocket) {
            try {
                this.activeSocket.close()
            } catch {
                // ignore already closed socket
            }
        }

        const url = `wss://${host}/ws?authcode=${ticket}&ack=false`
        const socket = new WebSocket(url)
        this.activeSocket = socket
        const reconnect = () => this.scheduleReconnect(socket)

        socket.addEventListener('message', (event) => {
            if (this.activeSocket !== socket || this.disconnected) {
                return
            }
            try {
                const parsed = JSON.parse(event.data)
                if (!parsed || typeof parsed !== 'object' || !parsed.msg || typeof parsed.msg !== 'object') {
                    return
                }
                const { msg: message, channel } = parsed
                this.onMessage.next(message)
                if (message.datatype === 'HubDisconnectionEventType') {
                    logInfo('Location connection told to reconnect')
                    reconnect()
                    return
                }
                if (channel === 'DataUpdate') {
                    this.onDataUpdate.next(message)
                }
            } catch {
                logError('Error parsing message from server: ' + event.data)
            }
        })

        socket.addEventListener('error', (error) => {
            if (this.activeSocket !== socket || this.disconnected) {
                return
            }
            logDebug('WebSocket error: ' + (error?.message || error))
            reconnect()
        })

        socket.addEventListener('close', (event) => {
            if (this.activeSocket !== socket || this.disconnected) {
                return
            }
            logDebug(`WebSocket connection closed: ${event.code}, ${event.reason}`)
            reconnect()
        })

        this.reconnecting = false
        return new Promise((resolve, reject) => {
            let settled = false
            const abort = () => {
                if (settled) {
                    return
                }
                settled = true
                if (this.abortConnect === abort) {
                    this.abortConnect = null
                }
                resolve({ disconnected: true })
            }
            this.abortConnect = abort

            socket.addEventListener('open', () => {
                if (settled) {
                    return
                }
                settled = true
                if (this.abortConnect === abort) {
                    this.abortConnect = null
                }
                if (this.disconnected || this.activeSocket !== socket) {
                    try {
                        socket.close()
                    } catch {
                        // ignore
                    }
                    resolve({ disconnected: true })
                    return
                }
                this.reconnectAttempt = 0
                resolve(socket)
                this.onConnected.next(true)
                logInfo('Ring connected to websocket server')
                supportedAssets.forEach((asset) => {
                    this.requestList(deviceListMessageType, asset.uuid).catch(() => {})
                })
            }, { once: true })
            socket.addEventListener('error', (err) => {
                if (!settled) {
                    settled = true
                    if (this.abortConnect === abort) {
                        this.abortConnect = null
                    }
                    if (this.disconnected) {
                        resolve({ disconnected: true })
                        return
                    }
                    reject(err)
                }
            }, { once: true })
            socket.addEventListener('close', () => {
                if (!settled) {
                    settled = true
                    if (this.abortConnect === abort) {
                        this.abortConnect = null
                    }
                    if (this.disconnected) {
                        resolve({ disconnected: true })
                        return
                    }
                    reject(new Error('WebSocket closed before opening'))
                }
            }, { once: true })
        }).catch(reconnect)
    }

    getConnection() {
        if (!this.hasHubs) {
            return Promise.reject(new Error(`Location ${this.name} does not have any hubs`))
        }
        if (this.connectionPromise) {
            return this.connectionPromise
        }
        this.connectionPromise = this.createConnection()
        return this.connectionPromise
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

    triggerAlarm(signalType) {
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
        this.disconnected = true
        this.reconnecting = false
        if (this.reconnectTimer) {
            clearTimeout(this.reconnectTimer)
            this.reconnectTimer = null
        }
        if (this.resolveReconnectWait) {
            const resolveWait = this.resolveReconnectWait
            this.resolveReconnectWait = null
            resolveWait()
        }
        if (this.abortConnect) {
            const abort = this.abortConnect
            this.abortConnect = null
            abort()
        }
        const socket = this.activeSocket
        this.activeSocket = null
        if (socket) {
            try {
                socket.close()
            } catch {
                // ignore already closed socket
            }
        }
        this.onConnected.next(false)
        this.unsubscribe()
        for (const device of this.trackedDevices.values()) {
            device.disconnect()
        }
        this.trackedDevices.clear()
        this.onDevices.complete()
        if (this.connectionPromise) {
            this.connectionPromise
                .then((connection) => {
                    if (connection && typeof connection.close === 'function') {
                        connection.close()
                    }
                })
                .catch(logError)
        }
    }
}
