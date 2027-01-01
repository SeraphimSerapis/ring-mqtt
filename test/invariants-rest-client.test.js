import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import ring from '../lib/ring.js'
import { clientApi, RingRestClient } from '../lib/ring-client/rest-client.js'
import * as restClientModule from '../lib/ring-client/rest-client.js'
import { toBase64 } from '../lib/ring-client/util.js'
import utils from '../lib/utils.js'

describe('G3 invariants: RingRestClient authConfig sync & bounded abortable retries', () => {
    it('F11: setRefreshToken atomically syncs refreshToken, authConfig, hardwareIdPromise, and clears _authPromise', async () => {
        const origFetch = globalThis.fetch
        const wrapped1 = toBase64(JSON.stringify({ rt: 'rt-1', hid: 'hid-1' }))
        const wrapped2 = toBase64(JSON.stringify({ rt: 'rt-2', hid: 'hid-2' }))

        globalThis.fetch = async () => new Response(JSON.stringify({ error: 'invalid_grant' }), {
            status: 400,
            headers: { 'content-type': 'application/json' },
        })

        const client = new RingRestClient({ refreshToken: wrapped1, systemId: 'sys-1' })
        try {
            // Simulate invalid_grant clearing refreshToken & authConfig
            await assert.rejects(() => client.getAuth(), /Refresh token is not valid/)
            assert.equal(client.refreshToken, undefined)
            assert.equal(client.authConfig, undefined)

            // Restore via setRefreshToken
            assert.equal(typeof client.setRefreshToken, 'function')
            client.setRefreshToken(wrapped2)
            assert.equal(client.refreshToken, wrapped2)
            assert.deepEqual(client.authConfig, { rt: 'rt-2', hid: 'hid-2' })
            assert.equal(await client.hardwareIdPromise, 'hid-2')
            assert.deepEqual(client.getGrantData(), {
                grant_type: 'refresh_token',
                refresh_token: 'rt-2',
            })
        } finally {
            client.close()
            globalThis.fetch = origFetch
        }

        // Verify RingMqtt.init() uses setRefreshToken when re-authenticating an existing client
        const prevRingClient = ring.client
        const prevToken = ring.refreshToken
        const prevRingConnected = ring.ringApiConnected
        const prevSleep = utils.sleep
        let restoredViaMethod = null
        utils.sleep = async () => {}
        ring.client = {
            restClient: {
                setRefreshToken(tok) { restoredViaMethod = tok },
            },
            getProfile: async () => { throw new Error('stop after token sync') },
        }
        try {
            await ring.init({ data: { ring_token: '', systemId: 'sys-1' }, updateToken: () => {} }, wrapped2)
            assert.equal(restoredViaMethod, wrapped2)
        } finally {
            utils.sleep = prevSleep
            ring.client = prevRingClient
            ring.refreshToken = prevToken
            ring.ringApiConnected = prevRingConnected
            if (ring.tokenWatchInterval) {
                clearInterval(ring.tokenWatchInterval)
                ring.tokenWatchInterval = null
            }
        }
    })

    it('F12: getSession parses missing/invalid/extreme Retry-After safely and aborts 429 wait on close()', async () => {
        assert.equal(typeof restClientModule.parseRetryAfterSeconds, 'function')
        const { parseRetryAfterSeconds } = restClientModule
        for (const bad of [null, undefined, '', '   ', '0', '-10', 'abc', 'NaN', 'Infinity']) {
            assert.equal(parseRetryAfterSeconds(bad), 200, `Expected default 200 for Retry-After=${String(bad)}`)
        }
        assert.equal(parseRetryAfterSeconds('15'), 15)
        assert.equal(parseRetryAfterSeconds('99999'), 600)

        const origFetch = globalThis.fetch
        let sessionCalls = 0
        globalThis.fetch = async (url) => {
            if (String(url).includes('oauth.ring.com')) {
                return new Response(JSON.stringify({
                    access_token: 'acc-1',
                    refresh_token: 'rt-1',
                    expires_in: 3600,
                }), { status: 200, headers: { 'content-type': 'application/json' } })
            }
            sessionCalls++
            // 429 WITHOUT Retry-After header (null)
            return new Response(JSON.stringify({ error: 'rate_limited' }), {
                status: 429,
                headers: { 'content-type': 'application/json' },
            })
        }

        const client = new RingRestClient({ refreshToken: 'raw-tok', systemId: 'sys-429' })
        try {
            const p = client.getSession()
            // Wait a microtask tick for fetch to return 429 and enter abortableDelay
            await new Promise((r) => setTimeout(r, 20))
            assert.equal(sessionCalls, 1, 'missing Retry-After must NOT spin in a 0ms retry loop')
            client.close()
            await assert.rejects(
                () => Promise.race([
                    p,
                    new Promise((_, reject) => setTimeout(() => reject(new Error('429 wait was not aborted by close()')), 80)),
                ]),
                /abort|disconnect/i
            )
        } finally {
            client.close()
            globalThis.fetch = origFetch
        }
    })

    it('F13: bounds HTTP 401 and 404-hardwareId retries and cancels network/504/404-code retries on close()', async () => {
        const origFetch = globalThis.fetch

        // 13a: Persistent HTTP 401 is bounded (does not recurse infinitely)
        let apiCalls401 = 0
        let oauthCalls401 = 0
        globalThis.fetch = async (url) => {
            if (String(url).includes('oauth.ring.com')) {
                oauthCalls401++
                return new Response(JSON.stringify({
                    access_token: `acc-${oauthCalls401}`,
                    refresh_token: `rt-${oauthCalls401}`,
                    expires_in: 3600,
                }), { status: 200, headers: { 'content-type': 'application/json' } })
            }
            apiCalls401++
            if (apiCalls401 > 10) {
                return new Response(JSON.stringify({ error: 'Unbounded 401 recursion detected' }), {
                    status: 500,
                    headers: { 'content-type': 'application/json' },
                })
            }
            return new Response(JSON.stringify({ error: 'unauthorized' }), {
                status: 401,
                headers: { 'content-type': 'application/json' },
            })
        }

        const client401 = new RingRestClient({ refreshToken: 'raw-401', systemId: 'sys-401' })
        const recordedDelays = []
        if (typeof client401.abortableDelay === 'function') {
            client401.abortableDelay = async (ms) => { recordedDelays.push(ms) }
        }
        try {
            await assert.rejects(() => client401.request({ url: clientApi('ring_devices') }), /HTTP 401/)
            assert.equal(apiCalls401, 3, 'initial attempt + 2 bounded auth retries = 3 calls')
            assert.equal(recordedDelays.length, 2)
        } finally {
            client401.close()
        }

        // 13b: Persistent HTTP 404 hardwareId is bounded
        let apiCalls404 = 0
        globalThis.fetch = async (url) => {
            if (String(url).includes('oauth.ring.com')) {
                return new Response(JSON.stringify({
                    access_token: 'acc-404',
                    refresh_token: 'rt-404',
                    expires_in: 3600,
                }), { status: 200, headers: { 'content-type': 'application/json' } })
            }
            if (String(url).includes('clients_api/session')) {
                return new Response(JSON.stringify({ profile: {} }), {
                    status: 200,
                    headers: { 'content-type': 'application/json' },
                })
            }
            apiCalls404++
            if (apiCalls404 > 10) {
                return new Response(JSON.stringify({ error: 'Unbounded 404 hardwareId recursion detected' }), {
                    status: 500,
                    headers: { 'content-type': 'application/json' },
                })
            }
            const hid = await client404.hardwareIdPromise
            return new Response(JSON.stringify({ error: `Session for ${hid} not found` }), {
                status: 404,
                headers: { 'content-type': 'application/json' },
            })
        }

        const client404 = new RingRestClient({ refreshToken: 'raw-404', systemId: 'sys-404' })
        if (typeof client404.abortableDelay === 'function') {
            client404.abortableDelay = async () => {}
        }
        try {
            await assert.rejects(() => client404.request({ url: clientApi('ring_devices') }), /HTTP 404/)
            assert.equal(apiCalls404, 3, 'initial attempt + 2 bounded session retries = 3 calls')
        } finally {
            client404.close()
        }

        // 13c: Network failure in request() and HTTP 504 abort immediately on close()
        globalThis.fetch = async (url) => {
            if (String(url).includes('oauth.ring.com')) {
                return new Response(JSON.stringify({
                    access_token: 'acc-net',
                    refresh_token: 'rt-net',
                    expires_in: 3600,
                }), { status: 200, headers: { 'content-type': 'application/json' } })
            }
            throw new TypeError('fetch failed')
        }

        const clientNet = new RingRestClient({ refreshToken: 'raw-net', systemId: 'sys-net' })
        try {
            const pNet = clientNet.request({ url: clientApi('ring_devices') })
            await new Promise((r) => setTimeout(r, 20))
            clientNet.close()
            await assert.rejects(
                () => Promise.race([
                    pNet,
                    new Promise((_, reject) => setTimeout(() => reject(new Error('network retry was not aborted by close()')), 80)),
                ]),
                /abort|disconnect/i
            )
        } finally {
            clientNet.close()
        }

        // 13d: HTTP 504 sleep aborts immediately on close()
        globalThis.fetch = async (url) => {
            if (String(url).includes('oauth.ring.com')) {
                return new Response(JSON.stringify({
                    access_token: 'acc-504',
                    refresh_token: 'rt-504',
                    expires_in: 3600,
                }), { status: 200, headers: { 'content-type': 'application/json' } })
            }
            return new Response('Gateway Timeout', { status: 504 })
        }

        const client504 = new RingRestClient({ refreshToken: 'raw-504', systemId: 'sys-504' })
        try {
            const p504 = client504.request({ url: clientApi('ring_devices') })
            await new Promise((r) => setTimeout(r, 20))
            client504.close()
            await assert.rejects(
                () => Promise.race([
                    p504,
                    new Promise((_, reject) => setTimeout(() => reject(new Error('504 retry was not aborted by close()')), 80)),
                ]),
                /abort|disconnect/i
            )
        } finally {
            client504.close()
            globalThis.fetch = origFetch
        }
    })

    it('N6: refreshSession maintains at most one active 12h refresh timer across retries and failures', async () => {
        const origFetch = globalThis.fetch

        // 6a: Repeated refreshSession() calls (failed then succeeded, plus overlapping calls) never multiply timers
        const client = new RingRestClient({ refreshToken: 'raw-n6', systemId: 'sys-n6' })
        let nextGetSession = () => Promise.reject(new Error('transient session failure'))
        client.getSession = () => nextGetSession()

        try {
            // Failed refreshSession must not leave a dangling 12h timer
            client.refreshSession()
            await new Promise((r) => setImmediate(r))
            assert.equal(client.timeouts.size, 0, 'failed refreshSession must not schedule a 12h timer')

            // Overlapping refreshSession where an older promise resolves AFTER a newer one
            let resolveSlow
            nextGetSession = () => new Promise((resolve) => { resolveSlow = resolve })
            client.refreshSession()

            nextGetSession = () => Promise.resolve({ profile: { id: 2 } })
            client.refreshSession()
            await new Promise((r) => setImmediate(r))
            assert.equal(client.timeouts.size, 1)

            // Resolving superseded promise must not add a second timer
            resolveSlow({ profile: { id: 1 } })
            await new Promise((r) => setImmediate(r))
            assert.equal(client.timeouts.size, 1)

            // Calling refreshSession repeatedly replaces the single timer instead of accumulating
            for (let i = 0; i < 4; i++) {
                client.refreshSession()
                await new Promise((r) => setImmediate(r))
            }
            assert.equal(client.timeouts.size, 1, 'repeated refreshSession calls must keep at most 1 active timer')

            client.close()
            assert.equal(client.timeouts.size, 0, 'close() must clear all timers')
        } finally {
            client.close()
        }

        // 6b: Full 404-hardwareId retry flow keeps at most 1 session refresh timer (plus 1 auth expiry timer)
        let ringDeviceCalls = 0
        globalThis.fetch = async (url) => {
            if (String(url).includes('oauth.ring.com')) {
                return new Response(JSON.stringify({
                    access_token: 'acc-n6',
                    refresh_token: 'rt-n6',
                    expires_in: 3600,
                }), { status: 200, headers: { 'content-type': 'application/json' } })
            }
            if (String(url).includes('clients_api/session')) {
                return new Response(JSON.stringify({ profile: {} }), {
                    status: 200,
                    headers: { 'content-type': 'application/json' },
                })
            }
            ringDeviceCalls++
            if (ringDeviceCalls <= 2) {
                const hid = await client404.hardwareIdPromise
                return new Response(JSON.stringify({ error: `Session for ${hid} not found` }), {
                    status: 404,
                    headers: { 'content-type': 'application/json' },
                })
            }
            return new Response(JSON.stringify({ stickup_cams: [] }), {
                status: 200,
                headers: { 'content-type': 'application/json' },
            })
        }

        const client404 = new RingRestClient({ refreshToken: 'raw-n6-404', systemId: 'sys-n6-404' })
        client404.abortableDelay = async () => {}
        try {
            client404.refreshSession()
            await client404.sessionPromise
            const res = await client404.request({ url: clientApi('ring_devices') })
            assert.deepEqual(res, { stickup_cams: [] })
            await new Promise((r) => setImmediate(r))
            // 1 auth expiry timer + 1 single 12h session refresh timer = 2 (NOT 4)
            assert.equal(client404.timeouts.size, 2, '404-hardwareId retries must not multiply session refresh timers')
            client404.close()
            assert.equal(client404.timeouts.size, 0)
        } finally {
            client404.close()
            globalThis.fetch = origFetch
        }
    })
})
