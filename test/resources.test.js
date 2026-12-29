import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import { BehaviorSubject } from '../lib/observable.js'
import ring from '../lib/ring.js'
import { getReconnectDelay, Location } from '../lib/ring-client/location.js'
import { RingRestClient } from '../lib/ring-client/rest-client.js'
import state from '../lib/state.js'
import utils from '../lib/utils.js'

describe('resource hardening invariants', () => {
    it('bounds WebSocket reconnect backoff between 800ms and 60s', () => {
        assert.equal(getReconnectDelay(0, () => 0), 800)
        assert.equal(getReconnectDelay(0, () => 1), 1200)
        assert.equal(getReconnectDelay(1, () => 0.5), 2000)
        assert.equal(getReconnectDelay(10, () => 0), 48000)
        assert.equal(getReconnectDelay(10, () => 1), 60000)
    })

    it('schedules backed-off reconnect on pre-WebSocket ticket failure and cleans up on disconnect', async () => {
        let attempts = 0
        const location = new Location(
            { location_id: 'loc-1', name: 'Test' },
            { hasHubs: true, hasAlarmBaseStation: true },
            {
                request: async () => {
                    attempts++
                    throw new Error('503 Service Unavailable')
                },
            }
        )

        try {
            const p = location.getConnection()
            // Allow initial ticket request rejection to hit scheduleReconnect
            await new Promise((r) => setTimeout(r, 20))
            assert.equal(attempts, 1)
            assert.equal(location.reconnecting, true)
            assert.equal(location.reconnectAttempt, 1)
            assert.ok(location.reconnectTimer !== null)

            location.disconnect()
            assert.equal(location.reconnectTimer, null)
            assert.equal(location.reconnecting, false)
            // Never leaves an unhandled rejection
            p.catch(() => {})
        } finally {
            location.disconnect()
        }
    })

    it('removes fired auth refresh timers from RingRestClient timeouts Set', async () => {
        const origFetch = globalThis.fetch
        globalThis.fetch = async () => new Response(JSON.stringify({
            access_token: 'tok',
            refresh_token: 'rt-new',
            expires_in: 60.02, // fires auth clear timer in ~20ms
        }), { status: 200, headers: { 'content-type': 'application/json' } })

        const client = new RingRestClient({ refreshToken: 'rt-old', systemId: 'sys' })
        try {
            await client.getCurrentAuth()
            assert.equal(client.timeouts.size, 1)
            await new Promise((r) => setTimeout(r, 60))
            assert.equal(client.timeouts.size, 0)
        } finally {
            client.close()
            globalThis.fetch = origFetch
        }
    })

    it('skips disk writes in state when token or device state is unchanged', () => {
        const prevData = state.data
        const prevSave = state.saveStateFile
        let saveCalls = 0
        state.data = {
            ring_token: 'same-token',
            systemId: 'sys',
            devices: { d1: { bypass_mode: 'Never' } },
        }
        state.saveStateFile = () => { saveCalls++ }

        try {
            state.updateToken('same-token')
            state.setDeviceSavedState('d1', { bypass_mode: 'Never' })
            assert.equal(saveCalls, 0)

            state.updateToken('rotated-token')
            state.setDeviceSavedState('d1', { bypass_mode: 'Always' })
            assert.equal(saveCalls, 2)
        } finally {
            state.data = prevData
            state.saveStateFile = prevSave
        }
    })

    it('deduplicates concurrent publishDevices loops without dropping mid-sleep triggers', async () => {
        const prevDevices = ring.devices
        const prevMqtt = ring.mqttConnected
        const prevCount = ring.republishCount
        const prevShuttingDown = ring.shuttingDown

        let publishCalls = 0
        const fakeLocation = {
            locationId: 'loc-dedup',
            onConnected: new BehaviorSubject(true),
        }
        ring.devices = [{ locationId: 'loc-dedup', publish: () => { publishCalls++ } }]
        ring.mqttConnected = true
        ring.shuttingDown = false
        ring.republishCount = 2

        try {
            const p1 = ring.publishDevices(fakeLocation, 0.03)
            // Trigger concurrent call during sleep
            await new Promise((r) => setTimeout(r, 10))
            ring.republishCount = 1
            const p2 = ring.publishDevices(fakeLocation, 0.03)
            assert.equal(p1, p2)
            await p1
            // Should publish 2 times cleanly (not 3-4 stacked concurrent publishes) and honor pending trigger
            assert.equal(publishCalls, 2)
            assert.equal(ring.republishLoops.size, 0)
        } finally {
            ring.devices = prevDevices
            ring.mqttConnected = prevMqtt
            ring.republishCount = prevCount
            ring.shuttingDown = prevShuttingDown
        }
    })

    it('honors mid-cycle ha_status online reset during active publishDevices loop', async () => {
        const prevDevices = ring.devices
        const prevMqtt = ring.mqttConnected
        const prevCount = ring.republishCount
        const prevShuttingDown = ring.shuttingDown

        let publishCalls = 0
        const fakeLocation = {
            locationId: 'loc-ha-reset',
            onConnected: new BehaviorSubject(true),
        }
        ring.registerListeners()
        ring.devices = [{ locationId: 'loc-ha-reset', publish: () => { publishCalls++ } }]
        ring.mqttConnected = true
        ring.shuttingDown = false
        ring.republishCount = 2

        try {
            const p = ring.publishDevices(fakeLocation, 0.01)
            await new Promise((r) => setTimeout(r, 5))
            utils.event.emit('ha_status', 'homeassistant/status', 'online')
            await p
            // Initial publish (1) + full 6-cycle HA birth reset = 7 total
            assert.equal(publishCalls, 7)
            assert.equal(ring.republishCount, 0)
            assert.equal(ring.republishLoops.size, 0)
        } finally {
            ring.devices = prevDevices
            ring.mqttConnected = prevMqtt
            ring.republishCount = prevCount
            ring.shuttingDown = prevShuttingDown
            if (ring.tokenWatchInterval) {
                clearInterval(ring.tokenWatchInterval)
                ring.tokenWatchInterval = null
            }
        }
    })
})
