import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import { BehaviorSubject, firstValueFrom, Subject } from '../lib/observable.js'
import { Location } from '../lib/ring-client/location.js'
import { isWebSocketSupportedAsset, RingDeviceType } from '../lib/ring-client/ring-types.js'

class FakeWebSocket extends EventTarget {
    static CONNECTING = 0
    static OPEN = 1
    static CLOSING = 2
    static CLOSED = 3

    constructor(url) {
        super()
        this.url = url
        this.readyState = FakeWebSocket.CONNECTING
        this.closed = false
        this.sent = []
        FakeWebSocket.instances.push(this)
    }

    send(data) {
        this.sent.push(data)
    }

    close() {
        this.closed = true
        this.readyState = FakeWebSocket.CLOSED
    }

    emitOpen() {
        this.readyState = FakeWebSocket.OPEN
        this.dispatchEvent(new Event('open'))
    }

    emitMessage(payload) {
        const evt = new Event('message')
        evt.data = typeof payload === 'string' ? payload : JSON.stringify(payload)
        this.dispatchEvent(evt)
    }

    emitError(msg = 'ws err') {
        const evt = new Event('error')
        evt.message = msg
        this.dispatchEvent(evt)
    }

    emitClose(code = 1006, reason = '') {
        this.readyState = FakeWebSocket.CLOSED
        const evt = new Event('close')
        evt.code = code
        evt.reason = reason
        this.dispatchEvent(evt)
    }
}
FakeWebSocket.instances = []

function withFakeWebSocket(fn) {
    const OrigWS = globalThis.WebSocket
    FakeWebSocket.instances = []
    globalThis.WebSocket = FakeWebSocket
    return Promise.resolve()
        .then(fn)
        .finally(() => {
            globalThis.WebSocket = OrigWS
            FakeWebSocket.instances = []
        })
}

describe('G2 invariants: Location WebSocket ownership, disconnect & command safety', () => {
    it('F6: ignores events and reconnects from stale superseded WebSockets', async () => {
        await withFakeWebSocket(async () => {
            const location = new Location(
                { location_id: 'loc-f6', name: 'Home' },
                { hasHubs: true, hasAlarmBaseStation: true },
                {
                    request: async () => ({
                        assets: [{ uuid: 'hub-1', kind: 'base_station_v1' }],
                        ticket: 'tok',
                        host: 'ws.ring.test',
                    }),
                }
            )
            const messages = []
            const sub = location.onMessage.subscribe((m) => messages.push(m))

            try {
                const p1 = location.getConnection()
                await new Promise((r) => setImmediate(r))
                const sock1 = FakeWebSocket.instances[0]
                assert.ok(sock1)
                sock1.emitOpen()
                await p1
                assert.equal(location.onConnected.getValue(), true)

                // Supersede with socket 2 (e.g. a reconnect opened socket 2 while socket 1 events still drain)
                location.connectionPromise = location.createConnection()
                const p2 = location.connectionPromise
                await new Promise((r) => setImmediate(r))
                const sock2 = FakeWebSocket.instances[1]
                assert.ok(sock2)
                sock2.emitOpen()
                await p2
                assert.equal(location.activeSocket, sock2)
                assert.equal(location.onConnected.getValue(), true)

                // Stale socket 1 emits message, error, close, and attempts scheduleReconnect
                sock1.emitMessage({ channel: 'DataUpdate', msg: { msg: 'StaleMsg' } })
                sock1.emitError('stale socket boom')
                sock1.emitClose(1006, 'stale close')
                location.scheduleReconnect(sock1)

                assert.equal(messages.length, 0, 'stale socket message must be ignored')
                assert.equal(location.activeSocket, sock2)
                assert.equal(location.onConnected.getValue(), true)
                assert.equal(location.reconnecting, false)
                assert.equal(sock2.closed, false)
            } finally {
                sub.unsubscribe()
                location.disconnect()
            }
        })
    })

    it('F7: disconnect() is terminal during ticket fetch, CONNECTING, and RECONNECT_WAIT', async () => {
        await withFakeWebSocket(async () => {
            // 7a: disconnect while ticket request is in flight
            let resolveTicket
            const ticketPromise = new Promise((r) => { resolveTicket = r })
            const locA = new Location(
                { location_id: 'loc-7a', name: 'A' },
                { hasHubs: true, hasAlarmBaseStation: true },
                { request: () => ticketPromise }
            )
            const connA = locA.getConnection()
            locA.disconnect()
            resolveTicket({
                assets: [{ uuid: 'hub-1', kind: 'base_station_v1' }],
                ticket: 'tok',
                host: 'ws.ring.test',
            })
            const resA = await Promise.race([
                connA,
                new Promise((_, reject) => setTimeout(() => reject(new Error('connA hung after disconnect during ticket fetch')), 50)),
            ])
            assert.deepEqual(resA, { disconnected: true })
            assert.equal(FakeWebSocket.instances.length, 0, 'must not open WebSocket after disconnect')
            assert.equal(locA.onConnected.getValue(), false)

            // 7b: disconnect while socket is still CONNECTING
            const locB = new Location(
                { location_id: 'loc-7b', name: 'B' },
                { hasHubs: true, hasAlarmBaseStation: true },
                {
                    request: async () => ({
                        assets: [{ uuid: 'hub-1', kind: 'base_station_v1' }],
                        ticket: 'tok',
                        host: 'ws.ring.test',
                    }),
                }
            )
            const connB = locB.getConnection()
            await new Promise((r) => setImmediate(r))
            const sockB = FakeWebSocket.instances[0]
            assert.ok(sockB)
            locB.disconnect()
            assert.equal(sockB.closed, true, 'CONNECTING socket must be closed immediately on disconnect')
            // Late open event on already-disconnected socket must not flip onConnected to true
            sockB.emitOpen()
            assert.equal(locB.onConnected.getValue(), false)
            const resB = await Promise.race([
                connB,
                new Promise((_, reject) => setTimeout(() => reject(new Error('connB hung after disconnect')), 100)),
            ])
            assert.deepEqual(resB, { disconnected: true })

            // 7c: disconnect during RECONNECT_WAIT resolves pending connectionPromise immediately
            const locC = new Location(
                { location_id: 'loc-7c', name: 'C' },
                { hasHubs: true, hasAlarmBaseStation: true },
                { request: async () => { throw new Error('503') } }
            )
            const connC = locC.getConnection()
            await new Promise((r) => setImmediate(r))
            assert.equal(locC.reconnecting, true)
            assert.ok(locC.reconnectTimer !== null)
            locC.disconnect()
            const resC = await Promise.race([
                connC,
                new Promise((_, reject) => setTimeout(() => reject(new Error('RECONNECT_WAIT promise hung after disconnect')), 100)),
            ])
            assert.deepEqual(resC, { disconnected: true })
        })
    })

    it('F8: schedules reconnect instead of crashing when assets lack kind or supportedAssets is empty', async () => {
        await withFakeWebSocket(async () => {
            assert.equal(isWebSocketSupportedAsset({}), false)
            assert.equal(isWebSocketSupportedAsset(null), false)
            assert.equal(isWebSocketSupportedAsset({ kind: 'base_station_v1' }), true)

            const location = new Location(
                { location_id: 'loc-f8', name: 'EmptyAssets' },
                { hasHubs: true, hasAlarmBaseStation: true },
                {
                    request: async () => ({
                        assets: [{ uuid: 'x' }, { uuid: 'y', kind: 'unknown_kind' }],
                        ticket: 'tok',
                        host: 'ws.ring.test',
                    }),
                }
            )
            try {
                const connPromise = location.getConnection()
                await new Promise((r) => setImmediate(r))
                assert.equal(location.reconnecting, true, 'must enter reconnect loop when supportedAssets is empty')
                assert.equal(location.reconnectAttempt, 1)
                assert.ok(location.reconnectTimer !== null)
                location.disconnect()
                const res = await connPromise
                assert.deepEqual(res, { disconnected: true })
            } finally {
                location.disconnect()
            }
        })
    })

    it('F9: rejects sendMessage on non-OPEN socket, rejects firstValueFrom on complete/timeout, and cleans up setAlarmMode', async () => {
        // 9a: firstValueFrom rejects on complete() and timeoutMs
        const subj = new Subject()
        const pComplete = firstValueFrom(subj)
        subj.complete()
        await assert.rejects(
            () => Promise.race([
                pComplete,
                new Promise((_, reject) => setTimeout(() => reject(new Error('firstValueFrom hung after complete')), 50)),
            ]),
            /completed/i
        )

        const subj2 = new Subject()
        await assert.rejects(
            () => Promise.race([
                firstValueFrom(subj2, { timeoutMs: 20 }),
                new Promise((_, reject) => setTimeout(() => reject(new Error('firstValueFrom ignored timeoutMs')), 80)),
            ]),
            /timed out/i
        )
        assert.equal(subj2.listeners.size, 0)

        // 9b & 9c: sendMessage non-OPEN check + setAlarmMode cleanup and timeout
        await withFakeWebSocket(async () => {
            const location = new Location(
                { location_id: 'loc-f9', name: 'Cmd' },
                { hasHubs: true, hasAlarmBaseStation: true },
                {
                    request: async () => ({
                        assets: [{ uuid: 'hub-1', kind: 'base_station_v1' }],
                        ticket: 'tok',
                        host: 'ws.ring.test',
                    }),
                }
            )
            try {
                const connP = location.getConnection()
                await new Promise((r) => setImmediate(r))
                const sock = FakeWebSocket.instances[0]
                sock.emitOpen()
                await connP

                // Transition socket to CLOSING without firing close yet
                sock.readyState = FakeWebSocket.CLOSING
                await assert.rejects(() => location.sendMessage({ msg: 'Ping' }), /not open/i)

                // Inject fake security panel
                const panelOnData = new BehaviorSubject({ deviceType: RingDeviceType.SecurityPanel, mode: 'none' })
                location.securityPanel = {
                    onData: panelOnData,
                    sendCommand: async () => location.sendMessage({ msg: 'DeviceInfoSet' }),
                }

                // setAlarmMode rejects when sendCommand rejects AND does NOT leak onData listener
                await assert.rejects(() => location.setAlarmMode('all', undefined, 50), /not open/i)
                assert.equal(panelOnData.listeners.size, 0, 'must clean up onData listener when sendCommand fails')

                // Re-open socket; setAlarmMode times out cleanly when no onData update arrives
                sock.readyState = FakeWebSocket.OPEN
                await assert.rejects(() => location.setAlarmMode('all', undefined, 25), /timed out/i)
                assert.equal(panelOnData.listeners.size, 0, 'must clean up onData listener after timeout')
            } finally {
                location.disconnect()
            }
        })
    })

    it('N4: validates ticket/host and guards new WebSocket(), preserving assets and recovering on next valid ticket', async () => {
        class ValidatingFakeWebSocket extends FakeWebSocket {
            constructor(url) {
                try {
                    new URL(url)
                } catch {
                    throw new SyntaxError(`Invalid WebSocket URL: ${url}`)
                }
                super(url)
            }
        }

        const OrigWS = globalThis.WebSocket
        FakeWebSocket.instances = []
        globalThis.WebSocket = ValidatingFakeWebSocket

        const responses = [
            // 1: missing/whitespace host
            { assets: [{ uuid: 'new-hub', kind: 'base_station_v1' }], ticket: 'tok-1', host: '   ' },
            // 2: missing ticket
            { assets: [{ uuid: 'new-hub', kind: 'base_station_v1' }], ticket: '', host: 'ws.ring.test' },
            // 3: malformed host causing SyntaxError in new WebSocket(url)
            { assets: [{ uuid: 'new-hub', kind: 'base_station_v1' }], ticket: 'tok-3', host: 'bad host' },
            // 4: valid ticket response
            { assets: [{ uuid: 'hub-ok', kind: 'base_station_v1' }], ticket: 'tok-ok', host: 'ws.ring.test' },
        ]
        let callIndex = 0
        const location = new Location(
            { location_id: 'loc-n4', name: 'MalformedTicket' },
            { hasHubs: true, hasAlarmBaseStation: true },
            { request: async () => responses[callIndex++] }
        )
        const existingAssets = [{ uuid: 'existing-hub', kind: 'base_station_v1' }]
        location.assets = existingAssets

        const flushReconnectTimer = () => {
            assert.equal(location.reconnecting, true, 'expected location to be in RECONNECT_WAIT')
            assert.ok(location.reconnectTimer !== null, 'expected reconnectTimer to be armed')
            clearTimeout(location.reconnectTimer)
            location.socketManager.reconnectTimer = null
            const resolveWait = location.socketManager.resolveReconnectWait
            location.socketManager.resolveReconnectWait = null
            resolveWait()
        }

        try {
            const connPromise = location.getConnection()

            // Wait for attempt 1 (whitespace host)
            await new Promise((r) => setImmediate(r))
            assert.equal(callIndex, 1)
            assert.equal(FakeWebSocket.instances.length, 0, 'must not construct WebSocket for blank host')
            assert.deepEqual(location.assets, existingAssets, 'malformed host must not overwrite existing assets')
            flushReconnectTimer()

            // Wait for attempt 2 (empty ticket)
            await new Promise((r) => setImmediate(r))
            await new Promise((r) => setImmediate(r))
            assert.equal(callIndex, 2)
            assert.equal(FakeWebSocket.instances.length, 0, 'must not construct WebSocket for empty ticket')
            assert.deepEqual(location.assets, existingAssets, 'missing ticket must not overwrite existing assets')
            flushReconnectTimer()

            // Wait for attempt 3 ('bad host' -> SyntaxError inside new WebSocket)
            await new Promise((r) => setImmediate(r))
            await new Promise((r) => setImmediate(r))
            assert.equal(callIndex, 3)
            assert.equal(FakeWebSocket.instances.length, 0)
            assert.deepEqual(location.assets, existingAssets, 'WebSocket SyntaxError must not overwrite existing assets')
            flushReconnectTimer()

            // Wait for attempt 4 (valid ticket -> connects and resolves connectionPromise)
            await new Promise((r) => setImmediate(r))
            await new Promise((r) => setImmediate(r))
            assert.equal(callIndex, 4)
            assert.equal(FakeWebSocket.instances.length, 1)
            const liveSock = FakeWebSocket.instances[0]
            assert.equal(liveSock.url, 'wss://ws.ring.test/ws?authcode=tok-ok&ack=false')
            liveSock.emitOpen()

            const resolved = await connPromise
            assert.equal(resolved, liveSock)
            assert.equal(location.onConnected.getValue(), true)
            assert.deepEqual(location.assets, [{ uuid: 'hub-ok', kind: 'base_station_v1' }])
        } finally {
            location.disconnect()
            globalThis.WebSocket = OrigWS
            FakeWebSocket.instances = []
        }
    })

    it('F10: times out stalled WebSocket handshakes and reconnects blackholed sockets on liveness probe timeout', async () => {
        await withFakeWebSocket(async () => {
            // 10a: stalled handshake triggers connectTimeoutMs -> closes hung socket and schedules reconnect
            const locTimeout = new Location(
                { location_id: 'loc-f10a', name: 'HungHandshake' },
                { hasHubs: true, hasAlarmBaseStation: true, connectTimeoutMs: 25, livenessIntervalMs: 0 },
                {
                    request: async () => ({
                        assets: [{ uuid: 'hub-1', kind: 'base_station_v1' }],
                        ticket: 'tok',
                        host: 'ws.ring.test',
                    }),
                }
            )
            try {
                const connP = locTimeout.getConnection()
                await new Promise((r) => setImmediate(r))
                const hungSock = FakeWebSocket.instances[0]
                assert.ok(hungSock)
                assert.equal(hungSock.closed, false)

                // Wait past connectTimeoutMs without emitting open
                await new Promise((r) => setTimeout(r, 45))
                assert.equal(hungSock.closed, true, 'stalled CONNECTING socket must be closed on connectTimeoutMs')
                assert.equal(locTimeout.reconnecting, true, 'must enter RECONNECT_WAIT after connect timeout')
                assert.equal(locTimeout.reconnectAttempt, 1)

                // Advance reconnect wait immediately and verify socket #2 connects cleanly
                clearTimeout(locTimeout.reconnectTimer)
                locTimeout.socketManager.reconnectTimer = null
                const resolveWait = locTimeout.socketManager.resolveReconnectWait
                locTimeout.socketManager.resolveReconnectWait = null
                resolveWait()
                await new Promise((r) => setImmediate(r))
                await new Promise((r) => setImmediate(r))

                const goodSock = FakeWebSocket.instances[1]
                assert.ok(goodSock)
                goodSock.emitOpen()
                const resolved = await connP
                assert.equal(resolved, goodSock)
                assert.equal(locTimeout.onConnected.getValue(), true)
            } finally {
                locTimeout.disconnect()
            }

            // 10b: open socket probes after idle window; reply keeps socket alive, silence triggers reconnect
            FakeWebSocket.instances = []
            const locBlackhole = new Location(
                { location_id: 'loc-f10b', name: 'Blackhole' },
                {
                    hasHubs: true,
                    hasAlarmBaseStation: true,
                    connectTimeoutMs: 500,
                    livenessIntervalMs: 30,
                    livenessTimeoutMs: 30,
                },
                {
                    request: async () => ({
                        assets: [{ uuid: 'hub-1', kind: 'base_station_v1' }],
                        ticket: 'tok',
                        host: 'ws.ring.test',
                    }),
                }
            )
            try {
                const connP = locBlackhole.getConnection()
                await new Promise((r) => setImmediate(r))
                const sock = FakeWebSocket.instances[0]
                sock.emitOpen()
                await connP
                const initialSent = sock.sent.length
                assert.equal(locBlackhole.onConnected.getValue(), true)

                // Wait for first liveness probe and reply with a valid server message -> stays connected
                await new Promise((r) => setTimeout(r, 40))
                assert.ok(sock.sent.length > initialSent, 'liveness monitor must send DeviceInfoDocGetList probe after idle window')
                sock.emitMessage({ channel: 'DataUpdate', msg: { msg: 'SessionInfo', body: [] } })
                await new Promise((r) => setTimeout(r, 20))
                assert.equal(locBlackhole.onConnected.getValue(), true, 'server reply must cancel liveness timeout')
                assert.equal(locBlackhole.reconnecting, false)

                // Now blackhole the socket (no server reply) -> must detect timeout and reconnect
                await new Promise((r) => setTimeout(r, 85))
                assert.equal(sock.closed, true, 'blackholed socket must be closed after liveness probe timeout')
                assert.equal(locBlackhole.onConnected.getValue(), false)
                assert.equal(locBlackhole.reconnecting, true)
            } finally {
                locBlackhole.disconnect()
                assert.equal(locBlackhole.socketManager.livenessTimer, null)
                assert.equal(locBlackhole.socketManager.livenessProbeTimer, null)
            }
        })
    })
})
