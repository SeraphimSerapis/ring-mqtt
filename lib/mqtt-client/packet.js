// OASIS MQTT Version 3.1.1 wire packet codec (http://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html)

export const PacketType = Object.freeze({
    CONNECT: 1,
    CONNACK: 2,
    PUBLISH: 3,
    PUBACK: 4,
    SUBSCRIBE: 8,
    SUBACK: 9,
    PINGREQ: 12,
    PINGRESP: 13,
    DISCONNECT: 14,
})

export const ConnackReason = Object.freeze({
    0: 'Connection Accepted',
    1: 'Unacceptable protocol level',
    2: 'Identifier rejected',
    3: 'Server unavailable',
    4: 'Bad user name or password',
    5: 'Not authorized',
})

export const MAX_PACKET_SIZE = 4 * 1024 * 1024 // 4 MiB defensive cap

export function encodeRemainingLength(length) {
    if (!Number.isInteger(length) || length < 0 || length > 268435455) {
        throw new RangeError(`Invalid MQTT remaining length: ${length}`)
    }
    const bytes = []
    let x = length
    do {
        let encodedByte = x % 128
        x = Math.floor(x / 128)
        if (x > 0) {
            encodedByte |= 0x80
        }
        bytes.push(encodedByte)
    } while (x > 0)
    return Buffer.from(bytes)
}

export function decodeRemainingLength(buffer, offset = 1) {
    let multiplier = 1
    let value = 0
    let pos = offset

    for (let count = 0; count < 4; count++) {
        if (pos >= buffer.length) {
            return null // Incomplete header; wait for more bytes
        }
        const encodedByte = buffer[pos++]
        value += (encodedByte & 0x7f) * multiplier
        if ((encodedByte & 0x80) === 0) {
            return { value, bytesRead: pos - offset }
        }
        multiplier *= 128
    }

    throw new Error('Malformed MQTT remaining length (exceeds 4 bytes)')
}

export function encodeString(str) {
    const bytes = Buffer.from(String(str), 'utf8')
    if (bytes.length > 65535) {
        throw new RangeError(`MQTT UTF-8 string exceeds 65535 bytes (${bytes.length})`)
    }
    const out = Buffer.allocUnsafe(2 + bytes.length)
    out.writeUInt16BE(bytes.length, 0)
    bytes.copy(out, 2)
    return out
}

function buildPacket(headerByte, bodyParts) {
    const body = bodyParts.length ? Buffer.concat(bodyParts) : Buffer.alloc(0)
    const remLen = encodeRemainingLength(body.length)
    return Buffer.concat([Buffer.from([headerByte]), remLen, body])
}

export function encodeConnect({ clientId, keepalive = 60, clean = true, username, password }) {
    if (!Number.isInteger(keepalive) || keepalive < 0 || keepalive > 65535) {
        throw new RangeError(`Invalid MQTT keepalive: ${keepalive} (expected integer 0..65535)`)
    }
    const hasUsername = typeof username === 'string' && username.length > 0
    const hasPassword = hasUsername && typeof password === 'string' && password.length > 0

    let connectFlags = clean ? 0x02 : 0x00
    if (hasUsername) {
        connectFlags |= 0x80
    }
    if (hasPassword) {
        connectFlags |= 0x40
    }

    const keepaliveBuf = Buffer.allocUnsafe(2)
    keepaliveBuf.writeUInt16BE(keepalive, 0)

    const variableHeader = Buffer.concat([
        Buffer.from([0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x04, connectFlags]),
        keepaliveBuf,
    ])

    const payload = [encodeString(clientId)]
    if (hasUsername) {
        payload.push(encodeString(username))
    }
    if (hasPassword) {
        payload.push(encodeString(password))
    }

    return buildPacket(PacketType.CONNECT << 4, [variableHeader, ...payload])
}

export function encodePublish({ topic, payload, qos = 0, retain = false, dup = false, packetId }) {
    if (qos !== 0 && qos !== 1) {
        throw new RangeError(`Unsupported MQTT QoS: ${qos}`)
    }
    const flags = ((dup ? 1 : 0) << 3) | (qos << 1) | (retain ? 1 : 0)
    const headerByte = (PacketType.PUBLISH << 4) | flags
    const parts = [encodeString(topic)]

    if (qos === 1) {
        if (!Number.isInteger(packetId) || packetId < 1 || packetId > 65535) {
            throw new RangeError(`Invalid MQTT packetId: ${packetId}`)
        }
        const idBuf = Buffer.allocUnsafe(2)
        idBuf.writeUInt16BE(packetId, 0)
        parts.push(idBuf)
    }

    const payloadBuf = Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload ?? ''), 'utf8')
    parts.push(payloadBuf)
    return buildPacket(headerByte, parts)
}

export function encodePuback(packetId) {
    const out = Buffer.allocUnsafe(4)
    out[0] = PacketType.PUBACK << 4
    out[1] = 0x02
    out.writeUInt16BE(packetId, 2)
    return out
}

export function encodeSubscribe({ packetId, subscriptions }) {
    if (!Array.isArray(subscriptions) || subscriptions.length === 0) {
        throw new Error('MQTT SUBSCRIBE requires at least one topic')
    }
    const idBuf = Buffer.allocUnsafe(2)
    idBuf.writeUInt16BE(packetId, 0)
    const parts = [idBuf]
    for (const sub of subscriptions) {
        const topic = typeof sub === 'string' ? sub : sub.topic
        const qos = typeof sub === 'string' ? 1 : (sub.qos ?? 1)
        parts.push(encodeString(topic), Buffer.from([qos & 0x03]))
    }
    // MQTT 3.1.1 §3.8.1: SUBSCRIBE fixed header flags MUST be 0010 (0x02)
    return buildPacket((PacketType.SUBSCRIBE << 4) | 0x02, parts)
}

export function encodePingreq() {
    return Buffer.from([PacketType.PINGREQ << 4, 0x00])
}

export function encodeDisconnect() {
    return Buffer.from([PacketType.DISCONNECT << 4, 0x00])
}

export function decodePacket(buffer, maxPacketSize = MAX_PACKET_SIZE) {
    if (buffer.length < 2) {
        return null
    }

    const firstByte = buffer[0]
    const type = firstByte >> 4
    const flags = firstByte & 0x0f

    const rem = decodeRemainingLength(buffer, 1)
    if (!rem) {
        return null
    }

    if (rem.value > maxPacketSize) {
        throw new Error(`MQTT packet length ${rem.value} exceeds limit ${maxPacketSize}`)
    }

    const headerLen = 1 + rem.bytesRead
    const totalLen = headerLen + rem.value
    if (buffer.length < totalLen) {
        return null
    }

    const body = buffer.subarray(headerLen, totalLen)
    let packet

    switch (type) {
        case PacketType.CONNACK:
            if (body.length !== 2) {
                throw new Error(`Malformed CONNACK length: ${body.length}`)
            }
            packet = {
                type,
                sessionPresent: (body[0] & 0x01) === 1,
                returnCode: body[1],
            }
            break
        case PacketType.PUBLISH: {
            const dup = (flags & 0x08) !== 0
            const qos = (flags >> 1) & 0x03
            const retain = (flags & 0x01) !== 0
            if (qos === 3) {
                throw new Error('Malformed PUBLISH: QoS 3 is reserved')
            }
            if (body.length < 2) {
                throw new Error('Malformed PUBLISH: missing topic length')
            }
            const topicLen = body.readUInt16BE(0)
            let offset = 2 + topicLen
            if (body.length < offset) {
                throw new Error('Malformed PUBLISH: truncated topic')
            }
            const topic = body.subarray(2, offset).toString('utf8')
            let packetId
            if (qos > 0) {
                if (body.length < offset + 2) {
                    throw new Error('Malformed PUBLISH: missing packetId')
                }
                packetId = body.readUInt16BE(offset)
                offset += 2
            }
            const payload = Buffer.from(body.subarray(offset))
            packet = { type, dup, qos, retain, topic, packetId, payload }
            break
        }
        case PacketType.PUBACK:
            if (body.length !== 2) {
                throw new Error(`Malformed PUBACK length: ${body.length}`)
            }
            packet = { type, packetId: body.readUInt16BE(0) }
            break
        case PacketType.SUBACK:
            if (body.length < 3) {
                throw new Error(`Malformed SUBACK length: ${body.length}`)
            }
            packet = {
                type,
                packetId: body.readUInt16BE(0),
                returnCodes: Array.from(body.subarray(2)),
            }
            break
        case PacketType.PINGRESP:
            if (body.length !== 0) {
                throw new Error(`Malformed PINGRESP length: ${body.length}`)
            }
            packet = { type }
            break
        default:
            packet = { type, flags, body: Buffer.from(body) }
            break
    }

    return { packet, bytesConsumed: totalLen }
}
