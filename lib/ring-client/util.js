// Derived from ring-client-api (MIT License, Copyright (c) 2022 Dusty Greif)
// Zero external deps beyond debug; uses native node:crypto and node:util.

import { createHash, randomUUID } from 'node:crypto'
import { createInterface } from 'node:readline'
import { Writable } from 'node:stream'
import { styleText } from 'node:util'
import debug from 'debug'

const debugLogger = debug('ring')
const uuidNamespace = 'e53ffdc0-e91d-4ce1-bec2-df939d94739d'

let logger = {
    logInfo(message) {
        debugLogger(message)
    },
    logError(message) {
        debugLogger(styleText('red', stringify(message)))
    },
}
let debugEnabled = false

const timeouts = new Set()

export function clearTimeouts() {
    timeouts.forEach((timeout) => {
        clearTimeout(timeout)
    })
    timeouts.clear()
}

export function delay(milliseconds) {
    return new Promise((resolve) => {
        const timeout = setTimeout(() => {
            timeouts.delete(timeout)
            resolve(undefined)
        }, milliseconds)
        timeouts.add(timeout)
    })
}

export function logDebug(message) {
    if (debugEnabled) {
        logger.logInfo(message)
    }
}

export function logInfo(...message) {
    logger.logInfo(...message)
}

export function logError(message) {
    logger.logError(message)
}

export function useLogger(newLogger) {
    logger = newLogger
}

export function enableDebug() {
    debugEnabled = true
}

export function uuidv5(name, namespace = uuidNamespace) {
    const nsBytes = Buffer.from(namespace.replace(/-/g, ''), 'hex')
    const nameBytes = Buffer.from(name, 'utf8')
    const hash = createHash('sha1').update(nsBytes).update(nameBytes).digest()
    const bytes = hash.subarray(0, 16)
    bytes[6] = (bytes[6] & 0x0f) | 0x50
    bytes[8] = (bytes[8] & 0x3f) | 0x80
    const hex = bytes.toString('hex')
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`
}

export function generateUuid(seed) {
    if (seed) {
        return uuidv5(seed, uuidNamespace)
    }
    return randomUUID()
}

export async function getHardwareId(systemId) {
    if (systemId) {
        return generateUuid(systemId)
    }
    return randomUUID()
}

export async function requestInput(question) {
    const lineReader = createInterface({
        input: process.stdin,
        output: process.stdout,
    })
    const answer = await new Promise((resolve) => {
        lineReader.question(question, resolve)
    })
    lineReader.close()
    return answer.trim()
}

export async function requestHiddenInput(question) {
    const lineReader = createInterface({
        input: process.stdin,
        output: new Writable({
            write(_chunk, _encoding, callback) {
                callback()
            },
        }),
        terminal: true,
    })
    process.stdout.write(question)
    const answer = await new Promise((resolve) => {
        lineReader.question('', resolve)
    })
    lineReader.close()
    process.stdout.write('\n')
    return answer.trim()
}

export function stringify(data) {
    if (typeof data === 'string') {
        return data
    }
    if (typeof data === 'object' && Buffer.isBuffer(data)) {
        return data.toString()
    }
    return JSON.stringify(data) + ''
}

export function fromBase64(encodedInput) {
    return Buffer.from(encodedInput, 'base64').toString('ascii')
}

export function toBase64(input) {
    return Buffer.from(input).toString('base64')
}

export function getSearchQueryString(options) {
    const queryString = Object.entries(options)
        .map(([key, value]) => {
            if (value === undefined) {
                return ''
            }
            if (key === 'olderThanId') {
                key = 'pagination_key'
            }
            return `${encodeURIComponent(key)}=${encodeURIComponent(String(value))}`
        })
        .filter(Boolean)
        .join('&')
    return queryString.length ? `?${queryString}` : ''
}
