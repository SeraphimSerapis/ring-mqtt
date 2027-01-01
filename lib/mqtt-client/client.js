// Minimal zero-dependency OASIS MQTT 3.1.1 TCP/TLS client using node:net and node:tls.

import { randomBytes } from 'node:crypto'
import { EventEmitter } from 'node:events'
import net from 'node:net'
import tls from 'node:tls'
import {
    ConnackReason,
    decodePacket,
    encodeConnect,
    encodeDisconnect,
    encodePingreq,
    encodePuback,
    encodePublish,
    encodeSubscribe,
    PacketType,
} from './packet.js'

const MAX_IN_FLIGHT = 1024
const MAX_PENDING_QUEUE = 1024
const RECONNECT_BASE_MS = 1000
const RECONNECT_MAX_MS = 30000
const EMPTY_BUFFER = Buffer.alloc(0)

export function getMqttReconnectDelay(attempt, random = Math.random) {
    const wait = Math.min(RECONNECT_BASE_MS * 2 ** attempt, RECONNECT_MAX_MS)
    const minWait = wait * 0.8
    const maxWait = Math.min(wait * 1.2, RECONNECT_MAX_MS)
    return Math.round(minWait + (maxWait - minWait) * random())
}

function parseKeepalive(raw) {
    if (raw === undefined) {
        return 60
    }
    if (raw === null || typeof raw === 'boolean') {
        throw new RangeError(`Invalid MQTT keepalive: ${String(raw)} (expected integer 1..65535)`)
    }
    const normalized = typeof raw === 'string' ? raw.trim() : raw
    if (normalized === '') {
        throw new RangeError('Invalid MQTT keepalive: empty string (expected integer 1..65535)')
    }
    const value = Number(normalized)
    if (!Number.isInteger(value) || value < 1 || value > 65535) {
        throw new RangeError(`Invalid MQTT keepalive: ${String(raw)} (expected integer 1..65535)`)
    }
    return value
}

export class MqttClient extends EventEmitter {
    constructor(brokerUrl, options = {}) {
        super()
        const parsed = new URL(brokerUrl)
        if (parsed.protocol !== 'mqtt:' && parsed.protocol !== 'mqtts:') {
            throw new Error(`Unsupported MQTT protocol: ${parsed.protocol}`)
        }

        this.isTls = parsed.protocol === 'mqtts:'
        this.host = parsed.hostname
        this.port = parsed.port ? Number(parsed.port) : (this.isTls ? 8883 : 1883)
        this.username = options.username ?? (parsed.username ? decodeURIComponent(parsed.username) : '')
        this.password = options.password ?? (parsed.password ? decodeURIComponent(parsed.password) : '')
        this.clientId = options.clientId || `ring-mqtt-${randomBytes(4).toString('hex')}`
        this.clean = options.clean !== undefined ? Boolean(options.clean) : true
        this.keepalive = parseKeepalive(options.keepalive)
        this.connectTimeoutMs = Number(options.connectTimeout) > 0 ? Number(options.connectTimeout) : 15000
        this.tlsOptions = {
            ...(options.ca ? { ca: options.ca } : {}),
            ...(options.cert ? { cert: options.cert } : {}),
            ...(options.key ? { key: options.key } : {}),
            ...(options.pfx ? { pfx: options.pfx } : {}),
            ...(options.rejectUnauthorized !== undefined ? { rejectUnauthorized: options.rejectUnauthorized } : {}),
            servername: this.host,
        }

        this.socket = null
        this.connected = false
        this.closing = false
        this.hasConnectedOnce = false
        this.reconnectAttempt = 0
        this.reconnectTimer = null
        this.connectTimer = null
        this.pingTimer = null
        this.pongTimer = null
        this.nextPacketId = 1
        this.rxBuffer = EMPTY_BUFFER
        this.subscriptions = new Set()
        this.pendingSubscribes = new Set()
        this.inFlight = new Map() // packetId -> { topic, payload, qos, retain }
        this.pendingQueue = new Map() // topic -> { topic, payload, qos, retain }

        this.openConnection()
    }

    allocatePacketId() {
        for (let i = 0; i < 65535; i++) {
            const id = this.nextPacketId
            this.nextPacketId = this.nextPacketId >= 65535 ? 1 : this.nextPacketId + 1
            if (!this.inFlight.has(id) && !this.pendingSubscribes.has(id)) {
                return id
            }
        }
        throw new Error('MQTT packet identifier space exhausted')
    }

    openConnection() {
        if (this.closing) {
            return
        }
        this.clearTimers()
        this.rxBuffer = EMPTY_BUFFER

        const socket = this.isTls
            ? tls.connect({ host: this.host, port: this.port, ...this.tlsOptions })
            : net.createConnection({ host: this.host, port: this.port })

        this.socket = socket
        socket.setNoDelay?.(true)

        const onConnectEvent = this.isTls ? 'secureConnect' : 'connect'
        socket.once(onConnectEvent, () => {
            if (this.socket !== socket || this.closing) {
                return
            }
            const connectPacket = encodeConnect({
                clientId: this.clientId,
                keepalive: this.keepalive,
                clean: this.clean,
                username: this.username,
                password: this.password,
            })
            socket.write(connectPacket)
        })

        this.connectTimer = setTimeout(() => {
            if (this.socket === socket && !this.connected) {
                const err = new Error(`MQTT connect timeout after ${this.connectTimeoutMs}ms`)
                this.emit('error', err)
                socket.destroy()
            }
        }, this.connectTimeoutMs)
        this.connectTimer.unref?.()

        socket.on('data', (chunk) => {
            if (this.socket !== socket) {
                return
            }
            this.handleData(chunk)
        })

        socket.on('error', (err) => {
            if (this.socket !== socket) {
                return
            }
            this.emit('error', err)
        })

        socket.on('close', () => {
            if (this.socket !== socket) {
                return
            }
            const wasConnected = this.connected
            this.connected = false
            this.socket = null
            this.rxBuffer = EMPTY_BUFFER
            this.clearTimers()
            this.pendingSubscribes.clear()

            if (this.clean) {
                this.requeueInFlight()
            }

            if (wasConnected) {
                this.emit('close')
            }
            if (!this.closing) {
                this.scheduleReconnect()
            }
        })
    }

    handleData(chunk) {
        if (this.closing || !this.socket || this.socket.destroyed) {
            return
        }
        this.rxBuffer = this.rxBuffer.length === 0 ? chunk : Buffer.concat([this.rxBuffer, chunk])

        try {
            while (this.rxBuffer.length >= 2) {
                if (this.closing || !this.socket || this.socket.destroyed) {
                    break
                }
                const decoded = decodePacket(this.rxBuffer)
                if (!decoded) {
                    break
                }
                this.rxBuffer = decoded.bytesConsumed === this.rxBuffer.length
                    ? EMPTY_BUFFER
                    : this.rxBuffer.subarray(decoded.bytesConsumed)
                this.handlePacket(decoded.packet)
            }
        } catch (err) {
            this.rxBuffer = EMPTY_BUFFER
            this.emit('error', err)
            this.socket?.destroy()
        }
    }

    handlePacket(packet) {
        if (this.closing) {
            return
        }
        if (packet.type === PacketType.CONNACK) {
            if (this.connectTimer) {
                clearTimeout(this.connectTimer)
                this.connectTimer = null
            }
            if (this.connected) {
                this.emit('error', new Error('Unexpected duplicate MQTT CONNACK'))
                this.socket?.destroy()
                return
            }
            if (packet.returnCode !== 0) {
                const reason = ConnackReason[packet.returnCode] || `code ${packet.returnCode}`
                this.emit('error', new Error(`MQTT CONNACK refused: ${reason}`))
                this.socket?.destroy()
                return
            }
            this.connected = true
            this.hasConnectedOnce = true
            this.reconnectAttempt = 0
            this.startKeepalive()
            if (!this.clean && packet.sessionPresent) {
                for (const [packetId, entry] of this.inFlight) {
                    if (!this.connected || !this.socket || this.closing) {
                        break
                    }
                    this.socket.write(encodePublish({
                        topic: entry.topic,
                        payload: entry.payload,
                        qos: 1,
                        retain: entry.retain,
                        dup: true,
                        packetId,
                    }))
                }
            } else if (this.inFlight.size > 0) {
                this.requeueInFlight()
            }
            this.resubscribeAll()
            this.flushPending()
            this.emit('connect')
            return
        }

        if (!this.connected) {
            this.emit('error', new Error(`Received MQTT packet type ${packet.type} before CONNACK`))
            this.socket?.destroy()
            return
        }

        switch (packet.type) {
            case PacketType.PUBLISH: {
                if (packet.qos === 1 && packet.packetId !== undefined) {
                    this.socket?.write(encodePuback(packet.packetId))
                }
                this.emit('message', packet.topic, packet.payload)
                break
            }
            case PacketType.PUBACK: {
                this.inFlight.delete(packet.packetId)
                this.flushPending()
                break
            }
            case PacketType.SUBACK: {
                this.pendingSubscribes.delete(packet.packetId)
                if (packet.returnCodes.some((rc) => rc === 0x80)) {
                    this.emit('subscribeError', new Error('MQTT broker rejected subscription'), packet)
                }
                break
            }
            case PacketType.PINGRESP: {
                if (this.pongTimer) {
                    clearTimeout(this.pongTimer)
                    this.pongTimer = null
                }
                break
            }
        }
    }

    startKeepalive() {
        if (this.pingTimer) {
            clearInterval(this.pingTimer)
        }
        const pingIntervalMs = this.keepalive * 1000
        const pongTimeoutMs = Math.min(pingIntervalMs, 15000)

        this.pingTimer = setInterval(() => {
            if (!this.connected || !this.socket || this.closing) {
                return
            }
            if (this.pongTimer) {
                return
            }
            this.socket.write(encodePingreq())
            this.pongTimer = setTimeout(() => {
                this.pongTimer = null
                if (this.connected && this.socket) {
                    this.emit('error', new Error('MQTT keepalive PINGRESP timeout'))
                    this.socket.destroy()
                }
            }, pongTimeoutMs)
            this.pongTimer.unref?.()
        }, pingIntervalMs)
        this.pingTimer.unref?.()
    }

    scheduleReconnect() {
        if (this.closing || this.reconnectTimer) {
            return
        }
        const waitMs = getMqttReconnectDelay(this.reconnectAttempt++)
        this.emit('reconnect')
        this.reconnectTimer = setTimeout(() => {
            this.reconnectTimer = null
            this.openConnection()
        }, waitMs)
        this.reconnectTimer.unref?.()
    }

    requeueInFlight() {
        // Re-queue unacknowledged QoS 1 messages ahead of newer pendingQueue entries
        const existingPending = [...this.pendingQueue.values()]
        this.pendingQueue.clear()
        for (const entry of this.inFlight.values()) {
            this.enqueuePending(entry)
        }
        for (const entry of existingPending) {
            this.enqueuePending(entry)
        }
        this.inFlight.clear()
    }

    enqueuePending(entry) {
        if (this.pendingQueue.has(entry.topic)) {
            this.pendingQueue.delete(entry.topic)
        } else if (this.pendingQueue.size >= MAX_PENDING_QUEUE) {
            const oldestKey = this.pendingQueue.keys().next().value
            this.pendingQueue.delete(oldestKey)
        }
        this.pendingQueue.set(entry.topic, entry)
    }

    flushPending() {
        if (!this.connected || !this.socket || this.closing) {
            return
        }
        for (const [topic, entry] of this.pendingQueue) {
            if (!this.connected || !this.socket || this.closing) {
                break
            }
            if (entry.qos === 1 && this.inFlight.size >= MAX_IN_FLIGHT) {
                continue
            }
            this.pendingQueue.delete(topic)
            this.publish(entry.topic, entry.payload, { qos: entry.qos, retain: entry.retain })
        }
    }

    resubscribeAll() {
        if (!this.connected || !this.socket || this.subscriptions.size === 0) {
            return
        }
        const packetId = this.allocatePacketId()
        this.pendingSubscribes.add(packetId)
        const subs = [...this.subscriptions].map((topic) => ({ topic, qos: 1 }))
        this.socket.write(encodeSubscribe({ packetId, subscriptions: subs }))
    }

    publish(topic, message, options = {}) {
        const qos = options.qos ?? 1
        const retain = Boolean(options.retain)
        const payload = Buffer.isBuffer(message) ? message : Buffer.from(String(message ?? ''), 'utf8')

        if (!this.connected || !this.socket) {
            if (!this.closing) {
                this.enqueuePending({ topic, payload, qos, retain })
            }
            return
        }

        if (qos === 1) {
            if (this.inFlight.size >= MAX_IN_FLIGHT) {
                this.enqueuePending({ topic, payload, qos, retain })
                return
            }
            const packetId = this.allocatePacketId()
            this.inFlight.set(packetId, { topic, payload, qos, retain })
            this.socket.write(encodePublish({ topic, payload, qos: 1, retain, packetId }))
        } else {
            this.socket.write(encodePublish({ topic, payload, qos: 0, retain }))
        }
    }

    subscribe(topic) {
        if (!topic || this.subscriptions.has(topic)) {
            return
        }
        this.subscriptions.add(topic)
        if (this.connected && this.socket) {
            const packetId = this.allocatePacketId()
            this.pendingSubscribes.add(packetId)
            this.socket.write(encodeSubscribe({ packetId, subscriptions: [{ topic, qos: 1 }] }))
        }
    }

    clearTimers() {
        if (this.connectTimer) {
            clearTimeout(this.connectTimer)
            this.connectTimer = null
        }
        if (this.pingTimer) {
            clearInterval(this.pingTimer)
            this.pingTimer = null
        }
        if (this.pongTimer) {
            clearTimeout(this.pongTimer)
            this.pongTimer = null
        }
        if (this.reconnectTimer) {
            clearTimeout(this.reconnectTimer)
            this.reconnectTimer = null
        }
    }

    endAsync() {
        this.closing = true
        this.clearTimers()
        this.pendingSubscribes.clear()

        const socket = this.socket
        const wasConnected = this.connected
        this.connected = false
        this.socket = null
        this.rxBuffer = EMPTY_BUFFER

        if (!socket) {
            return Promise.resolve()
        }

        return new Promise((resolve) => {
            let settled = false
            const done = () => {
                if (settled) {
                    return
                }
                settled = true
                clearTimeout(forceTimer)
                resolve()
            }

            const forceTimer = setTimeout(() => {
                socket.destroy()
                done()
            }, 1000)
            forceTimer.unref?.()

            if (socket.destroyed) {
                done()
                return
            }

            socket.once('close', done)
            try {
                if (wasConnected) {
                    socket.write(encodeDisconnect())
                }
                socket.end()
            } catch {
                socket.destroy()
                done()
            }
        })
    }
}

export function connect(brokerUrl, options = {}) {
    return new MqttClient(brokerUrl, options)
}
