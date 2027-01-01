import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import net from 'node:net'
import { describe, it } from 'node:test'
import {
    connect,
    decodeRemainingLength,
    encodeConnect,
    encodePuback,
    encodePublish,
    MqttClient,
    PacketType,
} from '../lib/mqtt-client/index.js'
import mqtt from '../lib/mqtt.js'
import utils from '../lib/utils.js'

async function startMockBroker(onPacket) {
    const sockets = new Set()
    const server = net.createServer((sock) => {
        sock.setNoDelay(true)
        sockets.add(sock)
        sock.once('close', () => sockets.delete(sock))
        let rx = Buffer.alloc(0)
        sock.on('data', (chunk) => {
            rx = Buffer.concat([rx, chunk])
            while (rx.length >= 2) {
                const first = rx[0]
                const type = first >> 4
                const rem = decodeRemainingLength(rx, 1)
                if (!rem || rx.length < 1 + rem.bytesRead + rem.value) {
                    break
                }
                const total = 1 + rem.bytesRead + rem.value
                const body = rx.subarray(1 + rem.bytesRead, total)
                rx = rx.subarray(total)
                onPacket(sock, { type, first, body })
            }
        })
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    return {
        port: server.address().port,
        sockets,
        async close() {
            for (const s of sockets) {
                s.destroy()
            }
            await new Promise((resolve) => server.close(resolve))
        },
    }
}

describe('G1 invariants: MQTT client protocol, shutdown & status sync', () => {
    it('F1: SUBACK 0x80 emits non-fatal subscribeError and never flips live Mqtt.connected to false', async () => {
        const broker = await startMockBroker((sock, pkt) => {
            if (pkt.type === PacketType.CONNECT) {
                sock.write(Buffer.from([0x20, 0x02, 0x00, 0x00]))
            } else if (pkt.type === PacketType.SUBSCRIBE) {
                const packetId = pkt.body.readUInt16BE(0)
                // Reject subscription with 0x80
                sock.write(Buffer.from([0x90, 0x03, packetId >> 8, packetId & 0xff, 0x80]))
            }
        })

        const client = connect(`mqtt://127.0.0.1:${broker.port}`, { keepalive: 60 })
        const errors = []
        const subErrors = []
        client.on('error', (err) => errors.push(err))

        const gotSubErr = new Promise((resolve) => {
            client.once('subscribeError', (err) => {
                subErrors.push(err)
                resolve()
            })
        })

        try {
            await new Promise((resolve, reject) => {
                client.once('connect', resolve)
                client.once('error', reject)
            })

            client.subscribe('ring/denied/topic')
            await Promise.race([
                gotSubErr,
                new Promise((_, reject) => setTimeout(() => reject(new Error('Expected subscribeError event')), 500)),
            ])

            assert.equal(client.connected, true)
            assert.equal(errors.length, 0)
            assert.equal(subErrors.length, 1)
        } finally {
            await client.endAsync()
            await broker.close()
        }

        // Also verify lib/mqtt.js error handler does not create connected split-brain on live client
        const prevClient = mqtt.client
        const prevConnected = mqtt.connected
        const mqttStates = []
        const onState = (s) => mqttStates.push(s)
        utils.event.on('mqtt_state', onState)
        try {
            const fakeClient = new EventEmitter()
            fakeClient.connected = true
            mqtt.client = fakeClient
            mqtt.connected = false
            mqtt.start()

            fakeClient.emit('connect')
            assert.equal(mqtt.connected, true)
            assert.deepEqual(mqttStates, ['connected'])

            // Non-fatal error while client is still connected must NOT mark Mqtt disconnected
            fakeClient.emit('error', new Error('non-fatal'))
            assert.equal(mqtt.connected, true)
            assert.deepEqual(mqttStates, ['connected'])

            // Error when client is actually disconnected MUST mark Mqtt disconnected
            fakeClient.connected = false
            fakeClient.emit('error', new Error('socket lost'))
            assert.equal(mqtt.connected, false)
            assert.deepEqual(mqttStates, ['connected', 'disconnected'])
        } finally {
            utils.event.off('mqtt_state', onState)
            mqtt.client = prevClient
            mqtt.connected = prevConnected
        }
    })

    it('F2: rejects pre-CONNACK packets, duplicate CONNACK, trailing packets after refusal, and CONNACK during endAsync', async () => {
        // 2a: Pre-CONNACK PUBLISH must be rejected (no message emitted, no PUBACK written)
        const preConnackPubacks = []
        const broker1 = await startMockBroker((sock, pkt) => {
            if (pkt.type === PacketType.CONNECT) {
                sock.write(encodePublish({ topic: 'evil/pre-connack', payload: 'boom', qos: 1, packetId: 7 }))
            } else if (pkt.type === PacketType.PUBACK) {
                preConnackPubacks.push(pkt.body.readUInt16BE(0))
            }
        })
        const client1 = connect(`mqtt://127.0.0.1:${broker1.port}`, { keepalive: 60 })
        const messages1 = []
        client1.on('message', (t, p) => messages1.push([t, p.toString()]))
        try {
            const err = await new Promise((resolve, reject) => {
                client1.once('error', resolve)
                client1.once('message', () => reject(new Error('Emitted message before CONNACK')))
                setTimeout(() => reject(new Error('Timed out waiting for pre-CONNACK error')), 500)
            })
            assert.match(err.message, /before CONNACK/i)
            assert.equal(messages1.length, 0)
            assert.equal(preConnackPubacks.length, 0)
        } finally {
            await client1.endAsync()
            await broker1.close()
        }

        // 2b: Duplicate CONNACK while already connected must emit error and destroy socket (not re-emit connect)
        let brokerSock2 = null
        const broker2 = await startMockBroker((sock, pkt) => {
            if (pkt.type === PacketType.CONNECT) {
                brokerSock2 = sock
                sock.write(Buffer.from([0x20, 0x02, 0x00, 0x00]))
            }
        })
        const client2 = connect(`mqtt://127.0.0.1:${broker2.port}`, { keepalive: 60 })
        let connectCount = 0
        client2.on('connect', () => { connectCount++ })
        try {
            await new Promise((resolve, reject) => {
                client2.once('connect', resolve)
                client2.once('error', reject)
            })
            const dupErr = await new Promise((resolve, reject) => {
                client2.once('error', resolve)
                setTimeout(() => reject(new Error('Expected error on duplicate CONNACK')), 500)
                brokerSock2.write(Buffer.from([0x20, 0x02, 0x00, 0x00]))
            })
            assert.match(dupErr.message, /duplicate.*CONNACK/i)
            assert.equal(connectCount, 1)
        } finally {
            await client2.endAsync()
            await broker2.close()
        }

        // 2c: CONNACK refused + trailing PUBLISH in the same TCP chunk must not emit message
        const broker3 = await startMockBroker((sock, pkt) => {
            if (pkt.type === PacketType.CONNECT) {
                const refused = Buffer.from([0x20, 0x02, 0x00, 0x05])
                const trailing = encodePublish({ topic: 'ring/leak', payload: 'x', qos: 0 })
                sock.write(Buffer.concat([refused, trailing]))
            }
        })
        const client3 = connect(`mqtt://127.0.0.1:${broker3.port}`, { keepalive: 60 })
        const messages3 = []
        client3.on('message', (t) => messages3.push(t))
        try {
            const err = await new Promise((resolve) => client3.once('error', resolve))
            assert.match(err.message, /CONNACK refused/i)
            await new Promise((r) => setImmediate(r))
            assert.equal(messages3.length, 0)
        } finally {
            await client3.endAsync()
            await broker3.close()
        }

        // 2d: Late CONNACK arriving during endAsync() must NOT emit connect or restart pingTimer
        let brokerSock4 = null
        let sawConnect4
        const connectSeen4 = new Promise((resolve) => { sawConnect4 = resolve })
        const broker4 = await startMockBroker((sock, pkt) => {
            if (pkt.type === PacketType.CONNECT) {
                brokerSock4 = sock
                // Hold open and write CONNACK only after client initiates FIN
                sock.on('end', () => {
                    sock.write(Buffer.from([0x20, 0x02, 0x00, 0x00]))
                    setImmediate(() => sock.end())
                })
                sawConnect4()
            }
        })
        const client4 = connect(`mqtt://127.0.0.1:${broker4.port}`, { keepalive: 60 })
        let connectedDuringClose = false
        client4.on('connect', () => { connectedDuringClose = true })
        client4.on('error', () => {})
        try {
            await connectSeen4
            assert.ok(brokerSock4)
            await client4.endAsync()
            assert.equal(connectedDuringClose, false)
            assert.equal(client4.connected, false)
            assert.equal(client4.pingTimer, null)
        } finally {
            await client4.endAsync()
            await broker4.close()
        }
    })

    it('F3: queues QoS 1 overflow into pendingQueue instead of dropping inFlight, and reserves pending SUBSCRIBE packet IDs', async () => {
        let brokerSock = null
        const brokerPublished = []
        const broker = await startMockBroker((sock, pkt) => {
            if (pkt.type === PacketType.CONNECT) {
                brokerSock = sock
                sock.write(Buffer.from([0x20, 0x02, 0x00, 0x00]))
            } else if (pkt.type === PacketType.PUBLISH) {
                const qos = (pkt.first >> 1) & 3
                const tLen = pkt.body.readUInt16BE(0)
                const topic = pkt.body.subarray(2, 2 + tLen).toString('utf8')
                const packetId = qos > 0 ? pkt.body.readUInt16BE(2 + tLen) : null
                brokerPublished.push({ topic, packetId })
                // Intentionally hold PUBACKs to test backpressure
            }
        })

        const client = connect(`mqtt://127.0.0.1:${broker.port}`, { keepalive: 60 })
        client.on('error', () => {})
        try {
            await new Promise((resolve, reject) => {
                client.once('connect', resolve)
                client.once('error', reject)
            })

            // Reserve packetId 1 with an unacknowledged SUBSCRIBE
            client.subscribe('ring/sub/1')
            assert.equal(client.pendingSubscribes?.has(1), true)

            // Force packetId wrap back to 1 and verify allocator skips pending SUBSCRIBE id 1
            client.nextPacketId = 1
            const nextId = client.allocatePacketId()
            assert.notEqual(nextId, 1)

            // Acknowledge SUBSCRIBE 1 -> clears pendingSubscribes
            brokerSock.write(Buffer.from([0x90, 0x03, 0x00, 0x01, 0x01]))
            await new Promise((resolve) => {
                const check = () => {
                    if (!client.pendingSubscribes.has(1)) {
                        resolve()
                    } else {
                        setImmediate(check)
                    }
                }
                check()
            })
            client.nextPacketId = 1
            assert.equal(client.allocatePacketId(), 1)

            // Now fill inFlight to MAX_IN_FLIGHT (1024) + 3 overflow messages
            client.nextPacketId = 1
            for (let i = 1; i <= 1027; i++) {
                client.publish(`ring/t/${i}`, `v${i}`, { qos: 1 })
            }

            assert.equal(client.inFlight.size, 1024)
            assert.equal(client.inFlight.has(1), true, 'oldest inFlight entry must not be silently evicted')
            assert.equal(client.pendingQueue.size, 3)

            // Ack packetId 1 -> frees slot and flushes ring/t/1025 from pendingQueue into inFlight
            const gotFlushed = new Promise((resolve) => {
                const origHandle = client.handlePacket.bind(client)
                client.handlePacket = (pkt) => {
                    origHandle(pkt)
                    if (pkt.type === PacketType.PUBACK && pkt.packetId === 1) {
                        resolve()
                    }
                }
            })
            brokerSock.write(encodePuback(1))
            await gotFlushed

            assert.equal(client.inFlight.has(1), false)
            assert.equal(client.inFlight.size, 1024)
            assert.equal(client.pendingQueue.size, 2)
            assert.equal(client.pendingQueue.has('ring/t/1025'), false)
            assert.equal(client.pendingQueue.has('ring/t/1026'), true)
        } finally {
            await client.endAsync()
            await broker.close()
        }
    })

    it('F4: validates keepalive synchronously in MqttClient constructor and encodeConnect', async () => {
        for (const bad of [0, -1, 1.5, 65536, 70000, Number.NaN, Number.POSITIVE_INFINITY, 'abc', '', null, true]) {
            assert.throws(
                () => new MqttClient('mqtt://127.0.0.1:1', { keepalive: bad }),
                RangeError,
                `Expected RangeError for keepalive=${String(bad)}`
            )
        }
        assert.throws(() => encodeConnect({ clientId: 'c1', keepalive: 70000 }), RangeError)
        assert.throws(() => encodeConnect({ clientId: 'c1', keepalive: -1 }), RangeError)
        assert.throws(() => encodeConnect({ clientId: 'c1', keepalive: 1.5 }), RangeError)

        // Valid numeric string keepalive (from parseMqttOptions) succeeds
        const broker = await startMockBroker((sock, pkt) => {
            if (pkt.type === PacketType.CONNECT) {
                sock.write(Buffer.from([0x20, 0x02, 0x00, 0x00]))
            }
        })
        const client = connect(`mqtt://127.0.0.1:${broker.port}`, { keepalive: '30' })
        try {
            assert.equal(client.keepalive, 30)
            await new Promise((resolve, reject) => {
                client.once('connect', resolve)
                client.once('error', reject)
            })
        } finally {
            await client.endAsync()
            await broker.close()
        }
    })

    it('N1: preserves newer pendingQueue payloads and distinct topics over older inFlight entries on socket close and reconnect', async () => {
        let connectionCount = 0
        let firstSock = null
        const reconnectPublishes = new Map()
        const broker = await startMockBroker((sock, pkt) => {
            if (pkt.type === PacketType.CONNECT) {
                connectionCount++
                if (connectionCount === 1) {
                    firstSock = sock
                }
                sock.write(Buffer.from([0x20, 0x02, 0x00, 0x00]))
            } else if (pkt.type === PacketType.PUBLISH) {
                const qos = (pkt.first >> 1) & 3
                const tLen = pkt.body.readUInt16BE(0)
                const topic = pkt.body.subarray(2, 2 + tLen).toString('utf8')
                const packetId = qos > 0 ? pkt.body.readUInt16BE(2 + tLen) : null
                const payloadOffset = 2 + tLen + (qos > 0 ? 2 : 0)
                const payload = pkt.body.subarray(payloadOffset).toString('utf8')
                if (connectionCount >= 2) {
                    reconnectPublishes.set(topic, payload)
                    if (qos === 1 && packetId !== null) {
                        sock.write(encodePuback(packetId))
                    }
                }
            }
        })

        const client = connect(`mqtt://127.0.0.1:${broker.port}`, { keepalive: 60 })
        client.on('error', () => {})
        try {
            await new Promise((resolve, reject) => {
                client.once('connect', resolve)
                client.once('error', reject)
            })

            // Fill inFlight to MAX_IN_FLIGHT (1024) without broker PUBACKs
            for (let i = 1; i <= 1024; i++) {
                client.publish(`ring/t/${i}`, `old-${i}`, { qos: 1 })
            }
            assert.equal(client.inFlight.size, 1024)

            // Queue a newer payload for an already-in-flight topic AND two newer distinct topics
            client.publish('ring/t/1', 'new-1', { qos: 1 })
            client.publish('ring/t/1025', 'new-1025', { qos: 1 })
            client.publish('ring/t/1026', 'new-1026', { qos: 1 })
            assert.equal(client.pendingQueue.size, 3)

            // Drop the socket and wait for close-time queue merge
            const closed = new Promise((resolve) => client.once('close', resolve))
            firstSock.destroy()
            await closed

            assert.equal(client.inFlight.size, 0)
            assert.equal(client.pendingQueue.size, 1024)
            assert.equal(
                client.pendingQueue.get('ring/t/1')?.payload.toString('utf8'),
                'new-1',
                'newer pendingQueue payload must survive over older unacked inFlight payload'
            )
            assert.equal(
                client.pendingQueue.get('ring/t/1025')?.payload.toString('utf8'),
                'new-1025',
                'newer distinct pendingQueue topic must not be evicted by older inFlight entries'
            )
            assert.equal(
                client.pendingQueue.get('ring/t/1026')?.payload.toString('utf8'),
                'new-1026',
                'newer distinct pendingQueue topic must not be evicted by older inFlight entries'
            )
            assert.equal(client.pendingQueue.has('ring/t/2'), false, 'oldest inFlight entry should be evicted first')
            assert.equal(client.pendingQueue.has('ring/t/3'), false, 'second-oldest inFlight entry should be evicted')

            // Trigger immediate reconnect (bypassing backoff sleep) and verify flushed wire payloads
            const reconnected = new Promise((resolve, reject) => {
                client.once('connect', resolve)
                client.once('error', reject)
            })
            client.clearTimers()
            client.openConnection()
            await reconnected

            await new Promise((resolve, reject) => {
                const deadline = setTimeout(() => reject(new Error('Timed out waiting for reconnect flushes')), 1000)
                const check = () => {
                    if (
                        reconnectPublishes.has('ring/t/1')
                        && reconnectPublishes.has('ring/t/1025')
                        && reconnectPublishes.has('ring/t/1026')
                    ) {
                        clearTimeout(deadline)
                        resolve()
                    } else {
                        setImmediate(check)
                    }
                }
                check()
            })

            assert.equal(reconnectPublishes.get('ring/t/1'), 'new-1')
            assert.equal(reconnectPublishes.get('ring/t/1025'), 'new-1025')
            assert.equal(reconnectPublishes.get('ring/t/1026'), 'new-1026')
        } finally {
            await client.endAsync()
            await broker.close()
        }
    })

    it('F5: supports clean=false DUP=1 persistent session redelivery and routes Mqtt.init() errors through fatal_error', async () => {
        // 5a: clean=false with sessionPresent=true resends inFlight with original packetId and DUP=1;
        //     sessionPresent=false falls back to requeuing with fresh packetId and DUP=0
        let connectionCount = 0
        let currentSock = null
        const seenPublishes = []
        const seenConnectFlags = []
        const broker = await startMockBroker((sock, pkt) => {
            if (pkt.type === PacketType.CONNECT) {
                connectionCount++
                currentSock = sock
                // CONNECT variable header byte 7 is connectFlags (bit 1 = cleanSession)
                seenConnectFlags.push(pkt.body[7])
                // Conn #1: sessionPresent=0; Conn #2: sessionPresent=1; Conn #3: sessionPresent=0 (broker dropped session)
                const sp = connectionCount === 2 ? 0x01 : 0x00
                sock.write(Buffer.from([0x20, 0x02, sp, 0x00]))
            } else if (pkt.type === PacketType.PUBLISH) {
                const dup = (pkt.first & 0x08) !== 0
                const qos = (pkt.first >> 1) & 3
                const tLen = pkt.body.readUInt16BE(0)
                const topic = pkt.body.subarray(2, 2 + tLen).toString('utf8')
                const packetId = qos > 0 ? pkt.body.readUInt16BE(2 + tLen) : null
                const payload = pkt.body.subarray(2 + tLen + (qos > 0 ? 2 : 0)).toString('utf8')
                seenPublishes.push({ conn: connectionCount, topic, payload, dup, packetId })
                if (connectionCount === 3 && qos === 1 && packetId !== null) {
                    sock.write(encodePuback(packetId))
                }
            }
        })

        const client = connect(`mqtt://127.0.0.1:${broker.port}`, {
            clientId: 'ring-mqtt-persistent-f5',
            clean: false,
            keepalive: 60,
        })
        client.on('error', () => {})
        try {
            await new Promise((resolve, reject) => {
                client.once('connect', resolve)
                client.once('error', reject)
            })
            assert.equal((seenConnectFlags[0] & 0x02) === 0, true, 'CONNECT must clear cleanSession flag when clean=false')

            client.publish('ring/f5/alarm', 'armed_home', { qos: 1 })
            await new Promise((resolve) => {
                const check = () => (seenPublishes.length >= 1 ? resolve() : setImmediate(check))
                check()
            })
            const firstPub = seenPublishes[0]
            assert.equal(firstPub.dup, false)
            assert.equal(firstPub.packetId, 1)

            // Drop socket without PUBACK -> clean=false must preserve inFlight across close
            const closed1 = new Promise((resolve) => client.once('close', resolve))
            currentSock.destroy()
            await closed1
            assert.equal(client.inFlight.size, 1)
            assert.equal(client.inFlight.has(1), true)

            // Reconnect #2 with sessionPresent=1 -> must resend original packetId=1 with DUP=1
            const reconnected2 = new Promise((resolve, reject) => {
                client.once('connect', resolve)
                client.once('error', reject)
            })
            client.clearTimers()
            client.openConnection()
            await reconnected2
            await new Promise((resolve) => {
                const check = () => (seenPublishes.length >= 2 ? resolve() : setImmediate(check))
                check()
            })
            assert.equal(seenPublishes[1].conn, 2)
            assert.equal(seenPublishes[1].packetId, 1, 'persistent session must keep original packetId')
            assert.equal(seenPublishes[1].dup, true, 'persistent session resend must set DUP=1')

            // Drop socket again; reconnect #3 with sessionPresent=0 -> must requeue and resend with fresh packetId and DUP=0
            const closed2 = new Promise((resolve) => client.once('close', resolve))
            currentSock.destroy()
            await closed2

            const reconnected3 = new Promise((resolve, reject) => {
                client.once('connect', resolve)
                client.once('error', reject)
            })
            client.clearTimers()
            client.openConnection()
            await reconnected3
            await new Promise((resolve) => {
                const check = () => (seenPublishes.length >= 3 ? resolve() : setImmediate(check))
                check()
            })
            assert.equal(seenPublishes[2].conn, 3)
            assert.equal(seenPublishes[2].dup, false, 'new broker session (sessionPresent=0) must send with DUP=0')
            assert.equal(seenPublishes[2].payload, 'armed_home')
        } finally {
            await client.endAsync()
            await broker.close()
        }

        // 5b: Mqtt.init() synchronous config error emits fatal_error instead of raw process.exit(1)
        const prevConfigFn = utils.config
        const prevClient = mqtt.client
        const fatalErrors = []
        const onFatal = (err) => fatalErrors.push(err)
        utils.event.on('fatal_error', onFatal)
        utils.config = () => ({ mqtt_url: 'http://invalid-protocol:1883', hass_topic: 'homeassistant/status' })
        try {
            mqtt.init()
            assert.equal(fatalErrors.length, 1, 'Mqtt.init() must emit fatal_error when listener is registered')
            assert.match(fatalErrors[0].message, /Unsupported MQTT protocol/i)
        } finally {
            utils.event.off('fatal_error', onFatal)
            utils.config = prevConfigFn
            mqtt.client = prevClient
        }
    })
})
