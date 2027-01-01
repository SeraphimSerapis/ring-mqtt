// Derived from ring-client-api@15.0.1 (MIT License, Copyright (c) 2022 Dusty Greif)
// WebSocket transport, ticket acquisition, socket ownership, and backoff reconnection for a Ring Location.

import { BehaviorSubject } from '../observable.js'
import { appApi } from './http.js'
import { isWebSocketSupportedAsset } from './ring-types.js'
import { logDebug, logError, logInfo } from './util.js'

const wsReconnectBaseMs = 1000
const wsReconnectMaxMs = 60 * 1000
const defaultConnectTimeoutMs = 30 * 1000
const defaultLivenessIntervalMs = 5 * 60 * 1000
const defaultLivenessTimeoutMs = 30 * 1000

export function getReconnectDelay(attempt, random = Math.random) {
    const wait = Math.min(wsReconnectBaseMs * 2 ** attempt, wsReconnectMaxMs)
    const minWait = wait * 0.8
    const maxWait = Math.min(wait * 1.2, wsReconnectMaxMs)
    return Math.round(minWait + (maxWait - minWait) * random())
}

export class LocationSocket {
    onConnected = new BehaviorSubject(false)
    reconnecting = false
    reconnectAttempt = 0
    reconnectTimer = null
    resolveReconnectWait = null
    abortConnect = null
    connectTimer = null
    livenessTimer = null
    livenessProbeTimer = null
    lastMessageAt = 0
    activeSocket = null
    disconnected = false
    connectionPromise

    constructor({
        locationId,
        locationName,
        hasHubs,
        restClient,
        onAssetsUpdated,
        onOpen,
        onMessage,
        onLivenessProbe,
        connectTimeoutMs = defaultConnectTimeoutMs,
        livenessIntervalMs = defaultLivenessIntervalMs,
        livenessTimeoutMs = defaultLivenessTimeoutMs,
    }) {
        this.locationId = locationId
        this.locationName = locationName
        this.hasHubs = hasHubs
        this.restClient = restClient
        this.onAssetsUpdated = onAssetsUpdated
        this.onOpen = onOpen
        this.onMessage = onMessage
        this.onLivenessProbe = onLivenessProbe
        this.connectTimeoutMs = connectTimeoutMs
        this.livenessIntervalMs = livenessIntervalMs
        this.livenessTimeoutMs = livenessTimeoutMs
    }

    clearConnectTimer() {
        if (this.connectTimer) {
            clearTimeout(this.connectTimer)
            this.connectTimer = null
        }
    }

    clearLivenessTimers() {
        if (this.livenessTimer) {
            clearInterval(this.livenessTimer)
            this.livenessTimer = null
        }
        if (this.livenessProbeTimer) {
            clearTimeout(this.livenessProbeTimer)
            this.livenessProbeTimer = null
        }
    }

    startLivenessMonitor(socket, supportedAssets) {
        this.clearLivenessTimers()
        if (this.livenessIntervalMs <= 0) {
            return
        }
        this.livenessTimer = setInterval(() => {
            if (this.disconnected || this.activeSocket !== socket) {
                this.clearLivenessTimers()
                return
            }
            if (Date.now() - this.lastMessageAt < this.livenessIntervalMs) {
                return
            }
            if (this.livenessProbeTimer) {
                return
            }
            try {
                this.onLivenessProbe?.(supportedAssets)
            } catch {
                // probe failures are handled by the probe timeout below
            }
            this.livenessProbeTimer = setTimeout(() => {
                this.livenessProbeTimer = null
                if (this.disconnected || this.activeSocket !== socket) {
                    return
                }
                logError(`Location websocket liveness probe timed out after ${this.livenessTimeoutMs}ms for ${this.locationName}, reconnecting...`)
                this.scheduleReconnect(socket)
            }, this.livenessTimeoutMs)
            this.livenessProbeTimer.unref?.()
        }, this.livenessIntervalMs)
        this.livenessTimer.unref?.()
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
        this.clearConnectTimer()
        this.clearLivenessTimers()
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
            logInfo('Creating location websocket connection - ' + this.locationName)
            ;({ assets, ticket, host } = await this.restClient.request({
                url: appApi(`clap/tickets?locationID=${this.locationId}&enableExtendedEmergencyCellUsage=true&requestedTransport=ws`),
            }))
        } catch (err) {
            logError(`Failed to acquire websocket ticket for location ${this.locationName}: ${err?.message || err}`)
            return this.scheduleReconnect()
        }

        if (this.disconnected) {
            return { disconnected: true }
        }

        if (typeof host !== 'string' || !host.trim() || typeof ticket !== 'string' || !ticket.trim()) {
            logError(`Invalid websocket ticket response for location ${this.locationName} - ${this.locationId}`)
            return this.scheduleReconnect()
        }

        const supportedAssets = Array.isArray(assets) ? assets.filter(isWebSocketSupportedAsset) : []
        if (!supportedAssets.length) {
            const errorMessage = `No assets (alarm hubs or beam bridges) found for location ${this.locationName} - ${this.locationId}`
            logError(errorMessage)
            return this.scheduleReconnect()
        }

        const url = `wss://${host}/ws?authcode=${ticket}&ack=false`
        let socket
        try {
            socket = new WebSocket(url)
        } catch (err) {
            logError(`Failed to open websocket for location ${this.locationName}: ${err?.message || err}`)
            return this.scheduleReconnect()
        }

        this.onAssetsUpdated(supportedAssets)

        if (this.activeSocket) {
            try {
                this.activeSocket.close()
            } catch {
                // ignore already closed socket
            }
        }

        this.activeSocket = socket
        const reconnect = () => this.scheduleReconnect(socket)

        socket.addEventListener('message', (event) => {
            if (this.activeSocket !== socket || this.disconnected) {
                return
            }
            this.lastMessageAt = Date.now()
            if (this.livenessProbeTimer) {
                clearTimeout(this.livenessProbeTimer)
                this.livenessProbeTimer = null
            }
            try {
                const parsed = JSON.parse(event.data)
                if (!parsed || typeof parsed !== 'object' || !parsed.msg || typeof parsed.msg !== 'object') {
                    return
                }
                const { msg: message, channel } = parsed
                this.onMessage(message, channel, reconnect)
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
        this.clearConnectTimer()
        this.clearLivenessTimers()
        return new Promise((resolve, reject) => {
            let settled = false
            const abort = () => {
                if (settled) {
                    return
                }
                settled = true
                this.clearConnectTimer()
                if (this.abortConnect === abort) {
                    this.abortConnect = null
                }
                resolve({ disconnected: true })
            }
            this.abortConnect = abort

            if (this.connectTimeoutMs > 0) {
                this.connectTimer = setTimeout(() => {
                    this.connectTimer = null
                    if (settled) {
                        return
                    }
                    settled = true
                    if (this.abortConnect === abort) {
                        this.abortConnect = null
                    }
                    if (this.disconnected) {
                        resolve({ disconnected: true })
                        return
                    }
                    logError(`Location websocket connect timeout after ${this.connectTimeoutMs}ms for ${this.locationName}`)
                    try {
                        socket.close()
                    } catch {
                        // ignore
                    }
                    reject(new Error(`Location websocket connect timeout after ${this.connectTimeoutMs}ms`))
                }, this.connectTimeoutMs)
                this.connectTimer.unref?.()
            }

            socket.addEventListener('open', () => {
                if (settled) {
                    return
                }
                settled = true
                this.clearConnectTimer()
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
                this.lastMessageAt = Date.now()
                this.startLivenessMonitor(socket, supportedAssets)
                resolve(socket)
                this.onConnected.next(true)
                logInfo('Ring connected to websocket server')
                this.onOpen(supportedAssets)
            }, { once: true })

            socket.addEventListener('error', (err) => {
                if (!settled) {
                    settled = true
                    this.clearConnectTimer()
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
                    this.clearConnectTimer()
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
            return Promise.reject(new Error(`Location ${this.locationName} does not have any hubs`))
        }
        if (this.connectionPromise) {
            return this.connectionPromise
        }
        this.connectionPromise = this.createConnection()
        return this.connectionPromise
    }

    disconnect() {
        this.disconnected = true
        this.reconnecting = false
        this.clearConnectTimer()
        this.clearLivenessTimers()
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
