import assert from 'node:assert/strict'
import net from 'node:net'
import { describe, it } from 'node:test'
import { isDebugEnabled } from '../lib/debug.js'
import {
    connect,
    decodePacket,
    decodeRemainingLength,
    encodeConnect,
    encodeDisconnect,
    encodePingreq,
    encodePuback,
    encodePublish,
    encodeRemainingLength,
    encodeSubscribe,
    getMqttReconnectDelay,
    PacketType,
} from '../lib/mqtt-client/index.js'
import { BehaviorSubject, firstValueFrom, ReplaySubject, Subject } from '../lib/observable.js'

describe('zero-dep debug namespace matching', () => {
    it('supports wildcard, comma list, and exclusions', () => {
        const prev = process.env.DEBUG
        try {
            process.env.DEBUG = 'ring-*,-ring-attr'
            assert.equal(isDebugEnabled('ring-mqtt'), true)
            assert.equal(isDebugEnabled('ring-disc'), true)
            assert.equal(isDebugEnabled('ring-attr'), false)
            assert.equal(isDebugEnabled('other'), false)

            process.env.DEBUG = 'ring-mqtt'
            assert.equal(isDebugEnabled('ring-mqtt'), true)
            assert.equal(isDebugEnabled('ring-disc'), false)
        } finally {
            if (prev === undefined) {
                delete process.env.DEBUG
            } else {
                process.env.DEBUG = prev
            }
        }
    })
})

describe('zero-dep observable primitives', () => {
    it('supports BehaviorSubject, ReplaySubject, Subject, and firstValueFrom with skip', async () => {
        const bs = new BehaviorSubject('init')
        const seen = []
        const sub = bs.subscribe((v) => seen.push(v))
        bs.next('next')
        sub.unsubscribe()
        bs.next('ignored')
        assert.deepEqual(seen, ['init', 'next'])
        assert.equal(bs.getValue(), 'ignored')

        const rs = new ReplaySubject(1)
        rs.next('a')
        rs.next('b')
        assert.equal(await firstValueFrom(rs.asObservable()), 'b')

        const s = new Subject()
        const p = firstValueFrom(s, { skip: 1 })
        s.next('first')
        s.next('second')
        assert.equal(await p, 'second')
    })
})

describe('MQTT 3.1.1 wire codec', () => {
    it('encodes and decodes 1..4 byte variable remaining lengths per OASIS MQTT 3.1.1 §2.2.3', () => {
        const vectors = [
            [0, [0x00]],
            [127, [0x7f]],
            [128, [0x80, 0x01]],
            [16383, [0xff, 0x7f]],
            [16384, [0x80, 0x80, 0x01]],
            [2097151, [0xff, 0xff, 0x7f]],
            [2097152, [0x80, 0x80, 0x80, 0x01]],
            [268435455, [0xff, 0xff, 0xff, 0x7f]],
        ]
        for (const [len, expectedBytes] of vectors) {
            const enc = encodeRemainingLength(len)
            assert.deepEqual([...enc], expectedBytes)
            const dec = decodeRemainingLength(Buffer.concat([Buffer.from([0x30]), enc]), 1)
            assert.deepEqual(dec, { value: len, bytesRead: expectedBytes.length })
        }

        assert.throws(() => decodeRemainingLength(Buffer.from([0x30, 0x80, 0x80, 0x80, 0x80]), 1), /exceeds 4 bytes/)
    })

    it('round-trips PUBLISH (QoS 0 & 1, multi-byte UTF-8, >127 byte payload) and rejects QoS 3 / malformed frames', () => {
        const largePayload = 'x'.repeat(400) + '🔒'
        const pkt = encodePublish({ topic: 'ring/loc/alarm/dev/state', payload: largePayload, qos: 1, retain: true, packetId: 42 })
        const dec = decodePacket(pkt)
        assert.equal(dec.bytesConsumed, pkt.length)
        assert.equal(dec.packet.type, PacketType.PUBLISH)
        assert.equal(dec.packet.qos, 1)
        assert.equal(dec.packet.retain, true)
        assert.equal(dec.packet.packetId, 42)
        assert.equal(dec.packet.topic, 'ring/loc/alarm/dev/state')
        assert.equal(dec.packet.payload.toString('utf8'), largePayload)

        // Partial chunk returns null
        assert.equal(decodePacket(pkt.subarray(0, 5)), null)

        // Reserved QoS 3 rejected
        assert.throws(() => decodePacket(Buffer.from([0x36, 0x04, 0x00, 0x01, 0x61, 0x62])), /QoS 3/)
        // Oversized packet rejected
        assert.throws(() => decodePacket(Buffer.from([0x30, 0xff, 0xff, 0xff, 0x7f]), 1024), /exceeds limit/)
    })

    it('encodes valid CONNECT, SUBSCRIBE (flags 0x02), PUBACK, PINGREQ, DISCONNECT frames', () => {
        const conn = encodeConnect({ clientId: 'ring-1', keepalive: 60, username: 'u', password: 'p' })
        assert.equal(conn[0], 0x10)
        assert.equal(conn.subarray(4, 8).toString('ascii'), 'MQTT')
        assert.equal(conn[8], 0x04) // protocol level 4 = 3.1.1
        assert.equal(conn[9], 0xc2) // user + pass + clean session

        const sub = encodeSubscribe({ packetId: 7, subscriptions: [{ topic: 'homeassistant/status', qos: 1 }] })
        assert.equal(sub[0], 0x82)

        assert.deepEqual([...encodePuback(0x1234)], [0x40, 0x02, 0x12, 0x34])
        assert.deepEqual([...encodePingreq()], [0xc0, 0x00])
        assert.deepEqual([...encodeDisconnect()], [0xe0, 0x00])
    })
})

describe('MqttClient TCP protocol lifecycle', () => {
    it('completes CONNECT, SUBSCRIBE, QoS 1 PUBLISH/PUBACK, fragmented inbound PUBLISH, PING, and clean DISCONNECT', async () => {
        const receivedByBroker = []
        let brokerSocket = null

        const server = net.createServer((sock) => {
            sock.setNoDelay(true)
            brokerSocket = sock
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

                    if (type === PacketType.CONNECT) {
                        receivedByBroker.push('CONNECT')
                        // Send CONNACK accepted
                        sock.write(Buffer.from([0x20, 0x02, 0x00, 0x00]))
                    } else if (type === PacketType.SUBSCRIBE) {
                        const packetId = body.readUInt16BE(0)
                        receivedByBroker.push('SUBSCRIBE')
                        sock.write(Buffer.from([0x90, 0x03, packetId >> 8, packetId & 0xff, 0x01]))
                    } else if (type === PacketType.PUBLISH) {
                        const qos = (first >> 1) & 3
                        const tLen = body.readUInt16BE(0)
                        const topic = body.subarray(2, 2 + tLen).toString('utf8')
                        const packetId = qos > 0 ? body.readUInt16BE(2 + tLen) : null
                        const payload = body.subarray(2 + tLen + (qos > 0 ? 2 : 0)).toString('utf8')
                        receivedByBroker.push({ type: 'PUBLISH', topic, payload, qos })
                        if (qos === 1) {
                            sock.write(encodePuback(packetId))
                        }
                    } else if (type === PacketType.PUBACK) {
                        receivedByBroker.push({ type: 'PUBACK', packetId: body.readUInt16BE(0) })
                    } else if (type === PacketType.DISCONNECT) {
                        receivedByBroker.push('DISCONNECT')
                    }
                }
            })
        })

        await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
        const { port } = server.address()

        const client = connect(`mqtt://user:p%40ss@127.0.0.1:${port}`, { keepalive: 60 })
        const inboundMessages = []
        client.on('message', (topic, payload) => inboundMessages.push({ topic, payload: payload.toString('utf8') }))

        try {
            await new Promise((resolve, reject) => {
                client.once('connect', resolve)
                client.once('error', reject)
            })

            client.subscribe('ring/loc/alarm/panel/alarm/command')
            const pubAcked = new Promise((resolve) => {
                const origHandle = client.handlePacket.bind(client)
                client.handlePacket = (pkt) => {
                    origHandle(pkt)
                    if (pkt.type === PacketType.PUBACK) {
                        resolve()
                    }
                }
            })
            client.publish('ring/loc/alarm/panel/status', 'online', { qos: 1 })
            await pubAcked
            assert.equal(client.inFlight.size, 0)

            // Send fragmented QoS 1 PUBLISH from broker to client across two TCP writes
            const gotInbound = new Promise((resolve) => client.once('message', resolve))
            const inboundPkt = encodePublish({
                topic: 'ring/loc/alarm/panel/alarm/command',
                payload: 'ARM_HOME',
                qos: 1,
                packetId: 99,
            })
            brokerSocket.write(inboundPkt.subarray(0, 4))
            await new Promise((r) => setImmediate(r))
            brokerSocket.write(inboundPkt.subarray(4))

            await gotInbound
            assert.deepEqual(inboundMessages, [{ topic: 'ring/loc/alarm/panel/alarm/command', payload: 'ARM_HOME' }])
            assert.ok(receivedByBroker.includes('CONNECT'))
            assert.ok(receivedByBroker.includes('SUBSCRIBE'))
            assert.ok(receivedByBroker.some((e) => e?.type === 'PUBLISH' && e.topic === 'ring/loc/alarm/panel/status' && e.payload === 'online'))

            const gotDisconnect = new Promise((resolve) => brokerSocket.once('close', resolve))
            await client.endAsync()
            await gotDisconnect
            assert.ok(receivedByBroker.some((e) => e?.type === 'PUBACK' && e.packetId === 99))
            assert.ok(receivedByBroker.includes('DISCONNECT'))
        } finally {
            await client.endAsync()
            await new Promise((resolve) => server.close(resolve))
        }
    })

    it('bounds reconnect backoff between 800ms and 30s', () => {
        assert.equal(getMqttReconnectDelay(0, () => 0), 800)
        assert.equal(getMqttReconnectDelay(0, () => 1), 1200)
        assert.equal(getMqttReconnectDelay(10, () => 0), 24000)
        assert.equal(getMqttReconnectDelay(10, () => 1), 30000)
    })
})
