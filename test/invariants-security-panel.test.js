import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import SecurityPanel from '../devices/security-panel.js'
import config from '../lib/config.js'
import { BehaviorSubject, Subject } from '../lib/observable.js'
import { RingDeviceType } from '../lib/ring-client/ring-types.js'
import state from '../lib/state.js'
import utils from '../lib/utils.js'

function makePanelFixture(overrides = {}) {
    let armAwayCalls = 0
    let disarmCalls = 0
    const onData = new BehaviorSubject({
        zid: 'panel-1',
        name: 'Security Panel',
        deviceType: RingDeviceType.SecurityPanel,
        commStatus: 'ok',
        mode: 'none',
        supportedAlarmTypes: ['burglar-alarm'],
        siren: { state: 'off' },
        ...overrides.data,
    })

    const location = {
        locationId: 'loc-sp',
        id: 'loc-sp',
        name: 'Home',
        onConnected: new BehaviorSubject(true),
        onDataUpdate: new Subject(),
        getHistory: overrides.getHistory || (async () => []),
        armHome: async () => {},
        armAway: async () => { armAwayCalls++ },
        disarm: async () => {
            disarmCalls++
            onData.next({ ...onData.getValue(), mode: 'none' })
        },
        restClient: { request: overrides.restRequest || (async () => []) },
    }

    const rawDevice = {
        id: 'panel-1',
        zid: 'panel-1',
        name: 'Security Panel',
        deviceType: RingDeviceType.SecurityPanel,
        location,
        onData,
        get data() { return onData.getValue() },
    }

    return {
        location,
        rawDevice,
        onData,
        get armAwayCalls() { return armAwayCalls },
        get disarmCalls() { return disarmCalls },
    }
}

describe('G6 invariants: SecurityPanel command cancellation & monotonic attribution', () => {
    it('F27: newer DISARM command and stop() immediately cancel stale ARM_AWAY retries', async (t) => {
        const prevConfig = config.data
        const prevStateData = state.data
        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }
        state.data = { ring_token: '', systemId: 'sys-f27', devices: {} }

        t.mock.timers.enable({ apis: ['setTimeout'] })
        const fixture = makePanelFixture()
        const panel = new SecurityPanel({ device: fixture.rawDevice })

        try {
            // 1. User requests ARM_AWAY, which fails (panel stays mode='none') and enters 10s retry backoff
            const armPromise = panel.setAlarmMode('ARM_AWAY')
            assert.equal(fixture.armAwayCalls, 1)

            // Finish initial 1s verification sleep -> enters 10s retry sleep
            t.mock.timers.tick(1000)
            await Promise.resolve()
            await Promise.resolve()

            // 2. User changes mind and sends DISARM while ARM_AWAY is sleeping in retry backoff
            let armSettled = false
            armPromise.then(() => { armSettled = true })
            const disarmPromise = panel.setAlarmMode('DISARM')
            assert.equal(fixture.disarmCalls, 1)

            // Allow microtasks to drain -> stale ARM_AWAY loop must settle immediately on supersede
            await Promise.resolve()
            await Promise.resolve()
            await Promise.resolve()
            assert.equal(armSettled, true, 'stale ARM_AWAY retry loop must be cancelled immediately when DISARM arrives')

            // Complete DISARM's 1s verification and advance past several 10s retry intervals
            t.mock.timers.tick(1000)
            await disarmPromise
            t.mock.timers.tick(30000)
            await Promise.resolve()
            await Promise.resolve()

            assert.equal(fixture.armAwayCalls, 1, 'stale ARM_AWAY retry must NEVER re-arm panel after DISARM')

            // 3. Also verify stop() cancels an in-flight retry backoff immediately
            const arm2 = panel.setAlarmMode('ARM_AWAY')
            assert.equal(fixture.armAwayCalls, 2)
            t.mock.timers.tick(1000)
            await Promise.resolve()
            await Promise.resolve()

            let arm2Settled = false
            arm2.then(() => { arm2Settled = true })
            panel.stop()
            await Promise.resolve()
            await Promise.resolve()
            await Promise.resolve()
            assert.equal(arm2Settled, true, 'stop() must cancel pending retry backoff immediately')

            t.mock.timers.tick(30000)
            await Promise.resolve()
            assert.equal(fixture.armAwayCalls, 2)
        } finally {
            panel.stop()
            config.data = prevConfig
            state.data = prevStateData
        }
    })

    it('F28: enforces monotonic attribution timestamps and skips publishAlarmState when offline or stopped', async () => {
        const prevConfig = config.data
        const prevStateData = state.data
        config.data = { ring_topic: 'ring', hass_topic: 'homeassistant/status', disarm_code: '', enable_panic: false }
        state.data = { ring_token: '', systemId: 'sys-f28', devices: {} }

        let resolveHistory
        const historyPromise = new Promise((r) => { resolveHistory = r })

        const userResolvers = new Map()
        const fixture = makePanelFixture({
            getHistory: () => historyPromise,
            restRequest: async () => {
                // Controlled per-test user lookup via getUserInfo override below
                return []
            },
        })

        const panel = new SecurityPanel({ device: fixture.rawDevice })
        panel.getUserInfo = (userId) => new Promise((resolve) => {
            userResolvers.set(userId, resolve)
        })

        const published = []
        const onPublish = (topic, msg) => published.push({ topic, msg })
        utils.event.on('mqtt_publish', onPublish)

        try {
            await panel.publishDiscovery()
            panel.availabilityState = 'online'
            published.length = 0

            // 28a: Newer live arm event (ts=2000) arrives before slow historical initAlarmAttributes (ts=1000)
            await panel.updateAlarmAttributes({
                context: {
                    initiatingEntityType: 'keypad',
                    initiatingEntityName: 'New Live Arm',
                    eventOccurredTsMs: 2000,
                },
            }, 'lastArmed')
            assert.equal(panel.data.attributes.lastArmedBy, 'New Live Arm')
            assert.equal(panel.data.attributes.lastArmedTime, new Date(2000).toISOString())

            // Now slow history resolves with older ts=1000 event
            resolveHistory([{
                body: [{ impulse: { v1: [{ impulseType: 'security-panel.mode-switched.all' }] } }],
                context: {
                    initiatingEntityType: 'keypad',
                    initiatingEntityName: 'Stale Historical Arm',
                    eventOccurredTsMs: 1000,
                },
            }])
            await new Promise((r) => setImmediate(r))
            assert.equal(panel.data.attributes.lastArmedBy, 'New Live Arm', 'older history must not overwrite newer attribution')
            assert.equal(panel.data.attributes.lastArmedTime, new Date(2000).toISOString())

            // 28b: Out-of-order async getUserInfo responses for lastDisarmed (ts=3000 resolves AFTER ts=4000)
            const pOlder = panel.updateAlarmAttributes({
                context: { initiatingEntityType: 'user', initiatingEntityId: 'u-old', eventOccurredTsMs: 3000 },
            }, 'lastDisarmed')
            const pNewer = panel.updateAlarmAttributes({
                context: { initiatingEntityType: 'user', initiatingEntityId: 'u-new', eventOccurredTsMs: 4000 },
            }, 'lastDisarmed')

            userResolvers.get('u-new')({ firstName: 'Newer', lastName: 'User' })
            await pNewer
            assert.equal(panel.data.attributes.lastDisarmedBy, 'Newer User')

            userResolvers.get('u-old')({ firstName: 'Older', lastName: 'User' })
            await pOlder
            assert.equal(panel.data.attributes.lastDisarmedBy, 'Newer User', 'slower earlier getUserInfo must not overwrite newer attribution')
            assert.equal(panel.data.attributes.lastDisarmedTime, new Date(4000).toISOString())

            // 28c: processAlarmMode must not publishAlarmState if device went offline while awaiting getUserInfo
            published.length = 0
            const modeMsg = {
                body: [{ impulse: { v1: [{ impulseType: 'security-panel.mode-switched.none' }] } }],
                context: { initiatingEntityType: 'user', initiatingEntityId: 'u-offline', eventOccurredTsMs: 5000 },
            }
            const pMode = panel.processAlarmMode(modeMsg)
            panel.availabilityState = 'offline'
            userResolvers.get('u-offline')({ firstName: 'Late', lastName: 'User' })
            await pMode
            assert.equal(published.length, 0, 'processAlarmMode must not publish after device went offline')
        } finally {
            utils.event.off('mqtt_publish', onPublish)
            resolveHistory([])
            panel.stop()
            config.data = prevConfig
            state.data = prevStateData
        }
    })
})
