import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import {
    generateUuid,
    getHardwareId,
    InvalidAuthResponseError,
    RingRestClient,
    uuidv5,
} from '../lib/ring-client/index.js'
import { getRetryDelay } from '../lib/ring-client/rest-client.js'

describe('ring-client util', () => {
    it('computes RFC 4122 UUIDv5 deterministically', async () => {
        // RFC 4122 Appendix B / standard DNS namespace vector for "www.widgets.com"
        const dnsNamespace = '6ba7b810-9dad-11d1-80b4-00c04fd430c8'
        assert.equal(uuidv5('www.widgets.com', dnsNamespace), '21f7f8de-8051-5b89-8680-0195ef798b6a')

        // Ring namespace determinism check (verified byte-for-byte against upstream uuid.v5)
        const hid1 = await getHardwareId('test-system-id-12345')
        const hid2 = generateUuid('test-system-id-12345')
        assert.equal(hid1, '51d5bf7c-cba5-5250-9277-a84655f148df')
        assert.equal(hid1, hid2)
    })

    it('bounds exponential retry backoff with jitter between 4s and 60s', () => {
        assert.equal(getRetryDelay(0, () => 0), 4000)
        assert.equal(getRetryDelay(0, () => 1), 6000)
        assert.equal(getRetryDelay(10, () => 0), 48000)
        assert.equal(getRetryDelay(10, () => 1), 60000)
    })
})

describe('RingRestClient', () => {
    it('keeps existing refresh token if Ring returns malformed OAuth payload', async () => {
        const origFetch = globalThis.fetch
        globalThis.fetch = async () => new Response(JSON.stringify({ access_token: 'abc' }), {
            status: 200,
            headers: { 'content-type': 'application/json' },
        })

        const client = new RingRestClient({
            refreshToken: 'initial-raw-token',
            systemId: 'sys-12345',
        })

        try {
            await assert.rejects(() => client.getAuth(), InvalidAuthResponseError)
            assert.equal(client.refreshToken, 'initial-raw-token')
        } finally {
            client.close()
            globalThis.fetch = origFetch
        }
    })

    it('rotates refresh token with wrapped base64 rt+hid and emits update', async () => {
        const origFetch = globalThis.fetch
        globalThis.fetch = async () => new Response(JSON.stringify({
            access_token: 'access-1',
            refresh_token: 'rotated-rt-2',
            expires_in: 3600,
        }), {
            status: 200,
            headers: { 'content-type': 'application/json' },
        })

        const client = new RingRestClient({
            refreshToken: 'initial-raw-token',
            systemId: 'sys-12345',
        })
        const updates = []
        const sub = client.onRefreshTokenUpdated.subscribe((u) => updates.push(u))

        try {
            const auth = await client.getAuth()
            assert.equal(auth.access_token, 'access-1')
            assert.equal(updates.length, 1)
            assert.equal(updates[0].oldRefreshToken, 'initial-raw-token')
            const decoded = JSON.parse(Buffer.from(updates[0].newRefreshToken, 'base64').toString('ascii'))
            assert.equal(decoded.rt, 'rotated-rt-2')
            assert.equal(decoded.hid, generateUuid('sys-12345'))
        } finally {
            sub.unsubscribe()
            client.close()
            globalThis.fetch = origFetch
        }
    })

    it('detects 2FA challenge on HTTP 412', async () => {
        const origFetch = globalThis.fetch
        globalThis.fetch = async () => new Response(JSON.stringify({
            tsv_state: 'totp',
        }), {
            status: 412,
            headers: { 'content-type': 'application/json' },
        })

        const client = new RingRestClient({
            email: 'user@example.com',
            password: 'secret',
            systemId: 'sys-12345',
        })

        try {
            await assert.rejects(() => client.getAuth(), /2-factor authentication/)
            assert.equal(client.using2fa, true)
            assert.match(client.promptFor2fa, /authenticator app/)
        } finally {
            client.close()
            globalThis.fetch = origFetch
        }
    })
})
