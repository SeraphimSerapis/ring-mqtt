// Derived from ring-client-api@15.0.1 (MIT License, Copyright (c) 2022 Dusty Greif)
// HTTP URL helpers, retry/backoff utilities, and fetch wrapper using Node's native global fetch.

import { logDebug, logError } from './util.js'

export const clientApiBaseUrl = 'https://api.ring.com/clients_api/'
export const deviceApiBaseUrl = 'https://api.ring.com/devices/v1/'
export const appApiBaseUrl = 'https://prd-api-us.prd.rings.solutions/api/v1/'

const defaultRequestOptions = {
    responseType: 'json',
    method: 'GET',
    timeout: 20000,
}

const retryDelayStartMs = 5000
const retryDelayMaxMs = 60 * 1000

export function clientApi(path) {
    return clientApiBaseUrl + path
}

export function deviceApi(path) {
    return deviceApiBaseUrl + path
}

export function appApi(path) {
    return appApiBaseUrl + path
}

export async function responseToError(response) {
    const error = new Error(`HTTP ${response.status}`)
    error.response = {
        headers: response.headers,
        status: response.status,
        body: null,
    }
    try {
        const bodyText = await response.text()
        try {
            error.response.body = JSON.parse(bodyText)
        } catch {
            error.response.body = bodyText
        }
    } catch {
        // ignore body read failures
    }
    return error
}

export function getRetryDelay(retryCount, random = Math.random) {
    const wait = Math.min(retryDelayStartMs * 2 ** retryCount, retryDelayMaxMs)
    const minWait = wait * 0.8
    const maxWait = Math.min(wait * 1.2, retryDelayMaxMs)
    return Math.round(minWait + (maxWait - minWait) * random())
}

export function parseRetryAfterSeconds(headerValue, defaultSeconds = 200) {
    if (typeof headerValue !== 'string') {
        return defaultSeconds
    }
    const trimmed = headerValue.trim()
    if (!trimmed) {
        return defaultSeconds
    }
    const parsed = Number(trimmed)
    if (!Number.isFinite(parsed) || parsed <= 0) {
        return defaultSeconds
    }
    return Math.min(Math.max(Math.ceil(parsed), 1), 600)
}

export function abortableDelay(ms, signal) {
    if (signal?.aborted) {
        return Promise.reject(signal.reason || new Error('Ring client is disconnected'))
    }
    return new Promise((resolve, reject) => {
        const onAbort = () => {
            clearTimeout(timeout)
            signal.removeEventListener('abort', onAbort)
            reject(signal.reason || new Error('Ring client is disconnected'))
        }
        const timeout = setTimeout(() => {
            signal?.removeEventListener('abort', onAbort)
            resolve()
        }, ms)
        timeout.unref?.()
        signal?.addEventListener('abort', onAbort, { once: true })
    })
}

export async function requestWithRetry(requestOptions, retryCount = 0, retryOptions) {
    try {
        if (retryOptions?.signal?.aborted) {
            throw retryOptions.signal.reason || new Error('Ring client is disconnected')
        }
        const options = {
            ...defaultRequestOptions,
            ...requestOptions,
            headers: { ...requestOptions.headers },
        }

        if (options.json || options.responseType === 'json') {
            options.headers = {
                ...options.headers,
                'Content-Type': 'application/json',
                Accept: 'application/json',
            }
            if (options.json) {
                options.body = JSON.stringify(options.json)
            }
        }

        const signals = []
        if (options.signal) {
            signals.push(options.signal)
        } else if (options.timeout) {
            signals.push(AbortSignal.timeout(options.timeout))
        }
        if (retryOptions?.signal) {
            signals.push(retryOptions.signal)
        }
        const signal = signals.length > 1 ? AbortSignal.any(signals) : signals[0]
        const fetchInit = {
            method: options.method,
            headers: options.headers,
            ...(options.body !== undefined ? { body: options.body } : {}),
            ...(signal ? { signal } : {}),
        }

        const response = await fetch(options.url, fetchInit)
        const headers = response.headers

        if (!response.ok) {
            throw await responseToError(response)
        }

        let data
        if (options.responseType === 'buffer') {
            const arrayBuffer = await response.arrayBuffer()
            data = Buffer.from(arrayBuffer)
        } else {
            const text = await response.text()
            try {
                data = JSON.parse(text)
            } catch {
                data = text
            }
        }

        if (data !== null && typeof data === 'object') {
            const date = headers.get('date')
            if (date) {
                data.responseTimestamp = new Date(date).getTime()
            }
            const xTime = headers.get('x-time-millis')
            if (xTime) {
                data.timeMillis = Number(xTime)
            }
        }

        return data
    } catch (e) {
        if (!e.response && !requestOptions.allowNoResponse && !retryOptions?.signal?.aborted) {
            const retryDelay = getRetryDelay(retryCount)
            if (retryCount > 0) {
                let detailedError = `Error: ${e.message}`
                detailedError += e.cause?.message ? `, Cause: ${e.cause.message}` : ''
                detailedError += e.cause?.code ? `, Code: ${e.cause.code}` : ''
                logError(`Retry #${retryCount} failed to reach Ring server at ${requestOptions.url}. ${detailedError}. Trying again in ${Math.round(retryDelay / 1000)} seconds...`)
                logDebug(e)
            }

            await abortableDelay(retryDelay, retryOptions?.signal)
            return requestWithRetry(requestOptions, retryCount + 1, retryOptions)
        }
        throw e
    }
}
