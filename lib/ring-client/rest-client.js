// Derived from ring-client-api@15.0.1 (MIT License, Copyright (c) 2022 Dusty Greif)
// Uses Node's native global fetch (no external undici package).

import assert from 'node:assert'
import { ReplaySubject } from '../observable.js'
import {
    fromBase64,
    getHardwareId,
    logDebug,
    logError,
    logInfo,
    stringify,
    toBase64,
} from './util.js'

const defaultRequestOptions = {
    responseType: 'json',
    method: 'GET',
    timeout: 20000,
}

const ringErrorCodes = {
    7050: 'NO_ASSET',
    7019: 'ASSET_OFFLINE',
    7061: 'ASSET_CELL_BACKUP',
    7062: 'UPDATING',
    7063: 'MAINTENANCE',
}

const clientApiBaseUrl = 'https://api.ring.com/clients_api/'
const deviceApiBaseUrl = 'https://api.ring.com/devices/v1/'
const appApiBaseUrl = 'https://prd-api-us.prd.rings.solutions/api/v1/'
const apiVersion = 11

export function clientApi(path) {
    return clientApiBaseUrl + path
}

export function deviceApi(path) {
    return deviceApiBaseUrl + path
}

export function appApi(path) {
    return appApiBaseUrl + path
}

export class InvalidAuthResponseError extends Error {
    name = 'InvalidAuthResponseError'
}

async function responseToError(response) {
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

const retryDelayStartMs = 5000
const retryDelayMaxMs = 60 * 1000

const maxAuthRetries = 2
const maxSessionRetries = 2
const retryBackoffMs = 1000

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

function abortableDelay(ms, signal) {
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

async function requestWithRetry(requestOptions, retryCount = 0, retryOptions) {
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

function parseAuthConfig(rawRefreshToken) {
    if (!rawRefreshToken) {
        return
    }
    try {
        const config = JSON.parse(fromBase64(rawRefreshToken))
        assert(config)
        assert(config.rt)
        return config
    } catch {
        return {
            rt: rawRefreshToken,
        }
    }
}

export class RingRestClient {
    refreshToken
    authConfig
    hardwareIdPromise
    _authPromise
    authRetryController = new AbortController()
    closed = false
    timeouts = new Set()
    sessionPromise = undefined
    using2fa = false
    promptFor2fa
    onRefreshTokenUpdated = new ReplaySubject(1)
    onSession = new ReplaySubject(1)
    baseSessionMetadata
    authOptions

    constructor(authOptions) {
        this.authOptions = authOptions
        this.setRefreshToken('refreshToken' in authOptions ? authOptions.refreshToken : undefined)
        this.baseSessionMetadata = {
            api_version: apiVersion,
            device_model: authOptions.controlCenterDisplayName ?? 'ring-mqtt',
        }
    }

    setRefreshToken(token) {
        this.refreshToken = token
        this.authConfig = parseAuthConfig(token)
        this.hardwareIdPromise = this.authConfig?.hid || getHardwareId(this.authOptions.systemId)
        this.clearPreviousAuth()
    }

    abortableDelay(ms) {
        this.ensureOpen()
        return abortableDelay(ms, this.authRetryController.signal)
    }

    ensureOpen() {
        if (this.closed) {
            throw new Error('Ring client is disconnected')
        }
    }

    clearPreviousAuth() {
        this._authPromise = undefined
    }

    get authPromise() {
        if (!this._authPromise) {
            if (this.closed) {
                return Promise.reject(new Error('Ring client is disconnected'))
            }
            const authPromise = this.getAuth().catch((error) => {
                if (this._authPromise === authPromise) {
                    this.clearPreviousAuth()
                }
                throw error
            })
            this._authPromise = authPromise
            authPromise
                .then(({ expires_in }) => {
                    if (this.closed) {
                        return
                    }
                    const timeout = setTimeout(() => {
                        this.timeouts.delete(timeout)
                        if (this._authPromise === authPromise) {
                            this.clearPreviousAuth()
                        }
                    }, ((expires_in || 3600) - 60) * 1000)
                    timeout.unref?.()
                    this.timeouts.add(timeout)
                })
                .catch(() => {
                    // Handled by caller awaiting authPromise
                })
        }
        return this._authPromise
    }

    getGrantData(twoFactorAuthCode) {
        if (this.authConfig?.rt && !twoFactorAuthCode) {
            return {
                grant_type: 'refresh_token',
                refresh_token: this.authConfig.rt,
            }
        }
        const { authOptions } = this
        if ('email' in authOptions) {
            return {
                grant_type: 'password',
                password: authOptions.password,
                username: authOptions.email,
            }
        }
        throw new Error('Refresh token is not valid. Unable to authenticate with Ring servers.')
    }

    async getAuth(twoFactorAuthCode) {
        const grantData = this.getGrantData(twoFactorAuthCode)
        try {
            const hardwareId = await this.hardwareIdPromise
            this.ensureOpen()
            const response = await requestWithRetry({
                url: 'https://oauth.ring.com/oauth/token',
                json: {
                    client_id: 'ring_official_android',
                    scope: 'client',
                    ...grantData,
                },
                method: 'POST',
                headers: {
                    '2fa-support': 'true',
                    '2fa-code': twoFactorAuthCode || '',
                    hardware_id: hardwareId,
                    'User-Agent': 'android:com.ringapp',
                },
            }, 0, { signal: this.authRetryController.signal })

            const oldRefreshToken = this.refreshToken
            const newRefreshToken = response?.refresh_token

            if (typeof newRefreshToken !== 'string' || !newRefreshToken) {
                throw new InvalidAuthResponseError('Received an oauth response from Ring without a refresh token. Keeping existing refresh token.')
            }

            this.authConfig = {
                ...this.authConfig,
                rt: response.refresh_token,
                hid: hardwareId,
            }
            this.refreshToken = toBase64(JSON.stringify(this.authConfig))

            this.onRefreshTokenUpdated.next({
                oldRefreshToken,
                newRefreshToken: this.refreshToken,
            })

            return {
                ...response,
                refresh_token: this.refreshToken,
            }
        } catch (requestError) {
            if (requestError instanceof InvalidAuthResponseError) {
                throw requestError
            }
            if (grantData.refresh_token) {
                const response = requestError.response
                const invalidGrant = (response?.status === 400 || response?.status === 401) &&
                    response.body?.error === 'invalid_grant'
                logError(response || requestError)
                if (invalidGrant) {
                    this.refreshToken = undefined
                    this.authConfig = undefined
                    return this.getAuth()
                }
                const status = response?.status ? ` (HTTP ${response.status})` : ''
                throw new Error(`Failed to refresh Ring access token${status}. Keeping existing refresh token.`, { cause: requestError })
            }

            const response = requestError.response || {}
            const responseData = typeof response.body === 'object' && response.body !== null ? response.body : {}
            const responseError = 'error' in responseData && typeof responseData.error === 'string'
                ? responseData.error
                : response.status
                    ? `HTTP ${response.status}`
                    : ''

            if (response.status === 412 || (response.status === 400 && responseError.startsWith('Verification Code'))) {
                this.using2fa = true
                if (response.status === 400) {
                    this.promptFor2fa = 'Invalid 2FA code entered. Please try again.'
                    throw new Error(responseError, { cause: requestError })
                }
                if ('tsv_state' in responseData) {
                    const { tsv_state, phone } = responseData
                    const prompt = tsv_state === 'totp'
                        ? 'from your authenticator app'
                        : `sent to ${phone} via ${tsv_state}`
                    this.promptFor2fa = `Please enter the code ${prompt}`
                } else {
                    this.promptFor2fa = 'Please enter the code sent to your text/email'
                }
                throw new Error('Ring account requires 2-factor authentication (2FA).', { cause: requestError })
            }

            const authTypeMessage = 'refreshToken' in this.authOptions
                ? 'refresh token is'
                : 'email and password are'
            const errorMessage = 'Failed to fetch oauth token from Ring. ' +
                ('error_description' in responseData &&
                    responseData.error_description === 'too many requests from dependency service'
                    ? 'Too many 2FA codes requested (Ring limits 2FA to 10 codes per 10 minutes). Try again in 10 minutes.'
                    : `Verify that your ${authTypeMessage} correct.`) +
                ` (error: ${responseError})`
            logError(requestError.response || requestError)
            logError(errorMessage)
            throw new Error(errorMessage, { cause: requestError })
        }
    }

    async fetchNewSession(authToken) {
        return requestWithRetry({
            url: clientApi('session'),
            json: {
                device: {
                    hardware_id: await this.hardwareIdPromise,
                    metadata: this.baseSessionMetadata,
                    os: 'android',
                },
            },
            method: 'POST',
            headers: {
                authorization: `Bearer ${authToken.access_token}`,
            },
        }, 0, { signal: this.authRetryController.signal })
    }

    getSession(retryState = { authRetries: 0 }) {
        const authPromise = this.authPromise
        return authPromise.then(async (authToken) => {
            try {
                this.ensureOpen()
                const session = await this.fetchNewSession(authToken)
                this.ensureOpen()
                this.onSession.next(session)
                return session
            } catch (e) {
                const response = e.response || {}
                if (response.status === 401) {
                    if (retryState.authRetries >= maxAuthRetries) {
                        throw e
                    }
                    await this.refreshAuth(authPromise)
                    await this.abortableDelay(retryBackoffMs)
                    return this.getSession({ authRetries: retryState.authRetries + 1 })
                }
                if (response.status === 429) {
                    const retryAfter = e.response.headers.get('retry-after')
                    const waitSeconds = parseRetryAfterSeconds(retryAfter, 200)
                    logError(`Session response rate limited. Waiting ${waitSeconds} seconds`)
                    await this.abortableDelay((waitSeconds + 1) * 1000)
                    logInfo('Retrying session request')
                    return this.getSession(retryState)
                }
                throw e
            }
        })
    }

    async refreshAuth(rejectedAuth) {
        if (!rejectedAuth || this._authPromise === rejectedAuth) {
            this.clearPreviousAuth()
        }
        await this.authPromise
    }

    refreshSession() {
        const sessionPromise = this.getSession()
        this.sessionPromise = sessionPromise
        sessionPromise
            .finally(() => {
                if (this.closed) {
                    return
                }
                const timeout = setTimeout(() => {
                    this.timeouts.delete(timeout)
                    this.refreshSession()
                }, 12 * 60 * 60 * 1000)
                timeout.unref?.()
                this.timeouts.add(timeout)
            })
            .catch((e) => {
                if (this.sessionPromise === sessionPromise) {
                    this.sessionPromise = undefined
                }
                logError(e)
            })
    }

    async request(options, retryState = { authRetries: 0, sessionRetries: 0 }) {
        const hardwareId = await this.hardwareIdPromise
        const url = options.url
        const initialSessionPromise = this.sessionPromise
        let requestAuth
        try {
            this.ensureOpen()
            await initialSessionPromise
            requestAuth = this.authPromise
            const authTokenResponse = await requestAuth
            this.ensureOpen()
            return await requestWithRetry({
                ...options,
                headers: {
                    ...options.headers,
                    authorization: `Bearer ${authTokenResponse.access_token}`,
                    hardware_id: hardwareId,
                    'User-Agent': 'android:com.ringapp',
                },
            }, 0, { signal: this.authRetryController.signal })
        } catch (e) {
            const response = e.response || {}
            if (response.status === 401) {
                if (retryState.authRetries >= maxAuthRetries) {
                    throw e
                }
                await this.refreshAuth(requestAuth)
                await this.abortableDelay(retryBackoffMs)
                return this.request(options, { ...retryState, authRetries: retryState.authRetries + 1 })
            }
            if (response.status === 504) {
                await this.abortableDelay(5000)
                return this.request(options, retryState)
            }
            if (response.status === 404 && response.body && Array.isArray(response.body.errors)) {
                const errors = response.body.errors
                const errorText = errors.map((code) => ringErrorCodes[code]).filter(Boolean).join(', ')
                if (errorText) {
                    logError(`HTTP request failed. ${url} returned errors: (${errorText}). Trying again in 20 seconds`)
                    await this.abortableDelay(20000)
                    return this.request(options, retryState)
                }
                logError(`HTTP request failed. ${url} returned unknown errors: (${stringify(errors)}).`)
            }
            if (response.status === 404 && url.startsWith(clientApiBaseUrl)) {
                logError('404 from endpoint ' + url)
                if (response.body?.error?.includes(hardwareId)) {
                    if (retryState.sessionRetries >= maxSessionRetries) {
                        throw e
                    }
                    logError('Session hardware_id not found. Creating a new session and trying again.')
                    if (this.sessionPromise === initialSessionPromise) {
                        this.refreshSession()
                    }
                    await this.abortableDelay(retryBackoffMs)
                    return this.request(options, { ...retryState, sessionRetries: retryState.sessionRetries + 1 })
                }
                throw new Error('Not found with response: ' + stringify(response.body), { cause: e })
            }
            if (response.status) {
                logError(`Request to ${url} failed with status ${response.status}. Response body: ${stringify(response.body)}`)
            } else if (!options.allowNoResponse) {
                logError(`Request to ${url} failed:`)
                logError(e)
            }
            throw e
        }
    }

    getCurrentAuth() {
        return this.authPromise
    }

    clearTimeouts() {
        this.timeouts.forEach(clearTimeout)
        this.timeouts.clear()
    }

    close() {
        this.closed = true
        this.authRetryController.abort(new Error('Ring client is disconnected'))
        this.clearTimeouts()
    }
}
