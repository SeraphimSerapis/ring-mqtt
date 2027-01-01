# State Machines: `ring-mqtt`

Durable state-machine reference for `ring-mqtt`. All references use symbol names rather than line numbers so subsequent edits do not invalidate references.

## 1. Inventory of Explicit and Implicit State Machines

1. **M1: `MqttClient` and wire codec (`lib/mqtt-client/client.js`, `lib/mqtt-client/packet.js`, `lib/mqtt.js`)** [Modeled]: TCP/TLS connection lifecycle, MQTT 3.1.1 `CONNECT`/`CONNACK` handshake, keepalive ping/pong timers, QoS 1 `inFlight` and `pendingQueue` backpressure queues, `pendingSubscribes` packet ID tracking, reconnect backoff, `endAsync` shutdown, and `Mqtt.connected` status sync.
2. **M2: `Location` WebSocket and device-discovery lifecycle (`lib/ring-client/location.js`, `lib/ring-client/location-socket.js`, `lib/ring-client/ring-types.js`, `lib/observable.js`)** [Modeled]: Connection/reconnect state managed by `LocationSocket` (`activeSocket`, `connectionPromise`, `reconnecting`, `reconnectAttempt`, `reconnectTimer`, `resolveReconnectWait`, `abortConnect`, `connectTimer`, `livenessTimer`, `livenessProbeTimer`, `lastMessageAt`, `disconnected`, `onConnected`), hub asset tracking (`assets`, `receivedAssetDeviceLists`, `offlineAssets`, `trackedDevices`, `lastPublishedDeviceCount`, `onDevices`), and `sendMessage`/`setAlarmMode` command-ack flow.
3. **M3: `RingRestClient` OAuth2, session, and HTTP retry lifecycle (`lib/ring-client/rest-client.js`, `lib/ring-client/http.js`)** [Modeled]: Rotating OAuth2 refresh token (`refreshToken`, `authConfig`, `hardwareIdPromise`, `_authPromise`, `onRefreshTokenUpdated`), session cache (`sessionPromise`, `sessionRefreshTimeout`, `onSession`), 2FA challenge flags (`using2fa`, `promptFor2fa`), bounded abortable retry/timeout registries (`timeouts`, `authRetryController`, `abortableDelay`, `requestWithRetry`, `parseRetryAfterSeconds`), and `closed` terminal state.
4. **M4: `RingMqtt`, `Mqtt`, and `HealthService` bridge orchestration (`lib/ring.js`, `lib/device-factory.js`, `lib/mqtt.js`, `lib/health.js`)** [Modeled]: Coupled bridge connectivity (`RingMqtt.ringApiConnected`, `RingMqtt.mqttConnected`, `Mqtt.connected`, `Location.isSubscribed`, `Location.isConnected`), serialized discovery (`discoveryPromise`, `discoveryComplete`, `locations`, `devices`, `createRingDevice`), per-location `republishLoops` and `disconnectTimers`, Home Assistant birth handler, `tokenWatchInterval`, and `/healthz` health verdict.
5. **M5: `State`, `writeFileAtomic`, and `init-ring-mqtt.js` persistence (`lib/state.js`, `lib/atomic-write.js`, `lib/main.js`, `init-ring-mqtt.js`)** [Modeled]: In-memory vs. disk state (`State.valid`, `State.dirty`, `State.tokenDirty`, `State.writeTimer`, `State.flushPromise`, `State.lastFileIdentity`, `State.data`), serialized fsynced atomic temp-file writes, and external CLI 2FA token coordination.
6. **M6: Alarm device discovery, availability, and peripheral lifecycles (`devices/base-ring-device.js`, `devices/ha-discovery.js`, `devices/base-socket-device.js`, `devices/base-station.js`, `devices/binary-sensor.js`, `devices/keypad.js`)** [Modeled]: Explicit `availabilityState` (`unpublished`, `online`, `offline`), per-entity `published` and topic attachment (`buildDiscoveryPayload`), `shutdown`, `attributeTimer`, `eventListeners`, `lastPublishedPayloads` idle deduplication, bounded `userInfoCache` (`32` entries / `1h` TTL), `BaseStation.detectVolumeAccess` probe, `Keypad` 20s motion latch, and `BinarySensor` bypass/chirp deduplication.
7. **M7: `SecurityPanel` alarm mode, countdown, and arm/disarm retry machine (`devices/security-panel.js`, `devices/alarm-helpers.js`)** [Modeled]: `data.publishedState`, `data.attributes` (`targetState`, countdown timers, `lastArmed*`, `lastDisarmed*`, `alarmCleared*`), pure mode/timestamp/bypass helpers, monotonic `lastEventTs`, async history and cached user-summary lookups, and the cancellable 5-attempt `setAlarmMode` retry loop (`commandSeq`, `cancelRetrySleep`).
8. **M8: `Main` and `ProcessHandlers` startup and shutdown lifecycle (`lib/main.js`, `lib/process-handlers.js`, `lib/health.js`)** [Modeled]: `Main.shuttingDown`, `ProcessHandlers.initialized`, `ProcessHandlers.shuttingDown`, startup DNS/Ring retry loops (`waitForNetwork`, `attemptRingConnection`), signal/exception hooks, bounded `HealthService.stop`, and ordered teardown.
9. **G1: Reactive `Subject`, `BehaviorSubject`, `ReplaySubject`, `firstValueFrom` (`lib/observable.js`)** [Coverage gap]: In-memory `closed`, `listeners`, `value`/`buffer`, and `settled` state (completion, timeout, and abort-signal handling in `firstValueFrom` is exercised via M2).
10. **G2: `RingApi` location cache and disconnect (`lib/ring-client/api.js`)** [Coverage gap]: `disconnected` and memoized `locationsPromise` (hub-location classification feeds M4).
11. **G3: Client-layer `RingDevice` and `Subscribed` (`lib/ring-client/ring-device.js`, `lib/ring-client/subscribed.js`)** [Coverage gap]: Per-device `onData` `BehaviorSubject` (completed on `disconnect()`) and subscription list cleanup.
12. **G4: Global delay timer registry (`lib/ring-client/util.js`)** [Coverage gap]: Module-level `timeouts` `Set` shared across `delay` and `clearTimeouts` (M3 now uses per-client `abortableDelay` bound to `authRetryController.signal`).
13. **G5: `Config` loader (`lib/config.js`)** [Coverage gap]: One-shot startup `loaded` flag and resolved `data` snapshot.
14. **G6: `debug` namespace rule cache (`lib/debug.js`)** [Coverage gap]: Lazy `cachedSpec`, `includes`, and `excludes` regex cache refreshed from `process.env.DEBUG`.
15. **G7: `RangeExtender` device wrapper (`devices/range-extender.js`)** [Coverage gap]: Thin `RingSocketDevice` subclass adding no extra state fields beyond M6.

---

## 2. Modeled State Machines (Top 8 by Impact)

### M1: `MqttClient` and Wire Codec (`lib/mqtt-client/client.js`, `lib/mqtt-client/packet.js`, `lib/mqtt.js`)

**State space**
Effective tuple: `(closing, socket, connected, clean, hasConnectedOnce, reconnectAttempt, connectTimer, pingTimer, pongTimer, reconnectTimer, rxBuffer, nextPacketId, subscriptions, pendingSubscribes, inFlight, pendingQueue)`.
- Enforced locally: `PacketType` and `ConnackReason` frozen enums; `MAX_PACKET_SIZE` cap in `decodePacket`; `encodeRemainingLength` range check (`0..268435455`); `parseKeepalive` integer `1..65535` check in `MqttClient` constructor and `0..65535` check in `encodeConnect`; `encodePublish` QoS (`0|1`), `dup`, and `packetId` (`1..65535`) checks; `pendingSubscribes` packet ID reservation alongside `inFlight`; QoS 1 backpressure into `pendingQueue` when `inFlight.size >= MAX_IN_FLIGHT`; close-time queue merge ordering (`requeueInFlight`) for `clean: true` sessions and OASIS MQTT 3.1.1 §4.4 persistent-session `DUP=1` redelivery (using original `packetId`) when `clean: false` and `CONNACK.sessionPresent === true`; protocol-ordering guards in `handleData`/`handlePacket`; `try/catch` isolation in `Mqtt.start` `'message'` dispatch; `Mqtt.init()` synchronous errors routed via `'fatal_error'` to `ProcessHandlers.shutdown(1)`; `Mqtt.connected` sync guard in `lib/mqtt.js`.

**Invariants**
- **M1-I1 (`documented`, OASIS MQTT 3.1.1 §3.2)**: A client must not process incoming `PUBLISH`/`PUBACK`/`SUBACK`/`PINGRESP` before `CONNACK(0)`, and must reject a duplicate `CONNACK` while already connected. **Enforced (G1/F2).**
- **M1-I2 (`documented`, OASIS MQTT 3.1.1 §3.9.3 & `README.md`)**: A `SUBACK` containing `0x80` does not close the MQTT connection; `MqttClient` emits non-fatal `'subscribeError'`, and `Mqtt` only marks `connected = false` on `'error'` when `!client?.connected` so `/healthz` reflects actual connectivity. **Enforced (G1/F1).**
- **M1-I3 (`documented`, OASIS MQTT 3.1.1 §4.3.2 & §2.3.1)**: Every QoS 1 `PUBLISH` stays tracked in `inFlight` until `PUBACK` arrives (overflow queues into `pendingQueue` and flushes as `PUBACK` frees slots), and active `PUBLISH`/`SUBSCRIBE` packet identifiers remain unique in flight (`pendingSubscribes` + `inFlight`). **Enforced (G1/F3).**
- **M1-I4 (`inferred`, `MqttClient.endAsync`)**: Once `closing === true`, `endAsync()` detaches `socket`, clears timers and `pendingSubscribes`, and `handleData`/`handlePacket` ignore late packets so no timer restarts and `connected` cannot return to `true`. **Enforced (G1/F2).**
- **M1-I5 (`enforced`, `parseKeepalive` & `encodeConnect`)**: `keepalive` is validated synchronously as an integer in `1..65535` in `MqttClient` (`0..65535` in `encodeConnect`) before opening any socket. **Enforced (G1/F4).**
- **M1-I6 (`documented`, OASIS MQTT 3.1.1 §3.3.1.1 & §4.4)**: On `clean: true` sessions (default), socket close re-queues `inFlight` QoS 1 publishes ahead of existing `pendingQueue` entries (`requeueInFlight`) so newer payloads win topic collisions and newer distinct topics survive `MAX_PENDING_QUEUE` eviction; on `clean: false` persistent sessions, `inFlight` is retained across disconnect and re-sent with original `packetId` and `DUP=1` when `CONNACK.sessionPresent === true` (falling back to `requeueInFlight()` with `DUP=0` if `sessionPresent === false`). **Enforced (N1, F5).**
- **M1-I7 (`inferred`, `Mqtt.start` & `Mqtt.init`)**: Application command-dispatch throws inside `utils.event.emit` are caught in `lib/mqtt.js` so listener failures never unwind into `MqttClient.handleData`, and synchronous `Mqtt.init()` failures emit `'fatal_error'` so `ProcessHandlers.shutdown(1)` flushes dirty state and stops `/healthz` before exiting `1`. **Enforced (N2, F5).**

**Transition table**
| From state | Trigger | To state | Guard | Side effects |
| :--- | :--- | :--- | :--- | :--- |
| `INIT` | `constructor` -> `parseKeepalive` -> `openConnection` | `CONNECTING` | valid `keepalive` (`1..65535`), `!closing` | `clearTimers()`, resets `rxBuffer` to `EMPTY_BUFFER`, opens TCP/TLS `socket`, arms `connectTimer` (`connectTimeoutMs`). |
| `CONNECTING` | `socket` `connect`/`secureConnect` | `WAIT_CONNACK` | `this.socket === socket && !closing` | Writes `encodeConnect(...)` (`clean: this.clean`). |
| `CONNECTING`/`WAIT_CONNACK` | `connectTimer` expires | `DISCONNECTED` | `this.socket === socket && !connected` | Emits `'error'`, calls `socket.destroy()`. |
| `WAIT_CONNACK` | `handlePacket(CONNACK, rc=0)` | `CONNECTED` | `!closing && !connected` | Clears `connectTimer`, sets `connected=true`, `hasConnectedOnce=true`, `reconnectAttempt=0`, calls `startKeepalive()`; if `!clean && sessionPresent`, resends `inFlight` with original `packetId` and `dup: true`, else calls `requeueInFlight()` if `inFlight` non-empty; calls `resubscribeAll()`, `flushPending()`, emits `'connect'`. |
| `WAIT_CONNACK` | `handlePacket(CONNACK, rc!=0)` or non-`CONNACK` packet | `CLOSING_SOCKET` | `!closing && !connected` | Clears `connectTimer` (if `CONNACK`), emits `'error'`, calls `socket.destroy()`, `handleData` breaks loop. |
| `CONNECTED` | `handlePacket(CONNACK)` | `CLOSING_SOCKET` | `!closing && connected` | Emits duplicate-`CONNACK` `'error'`, calls `socket.destroy()`, `handleData` breaks loop. |
| `CONNECTED` | `handlePacket(PUBLISH)` | `CONNECTED` | `!closing && connected` | If `qos === 1`, writes `encodePuback(packetId)`; emits `'message'` (`Mqtt.start` wraps `utils.event.emit` in `try/catch` to isolate transport from listener throws). |
| `CONNECTED` | `handlePacket(PUBACK)` | `CONNECTED` | `!closing && connected` | Deletes `packetId` from `inFlight`, calls `flushPending()` to drain queued QoS 1 publishes. |
| `CONNECTED` | `handlePacket(SUBACK)` | `CONNECTED` | `!closing && connected` | Deletes `packetId` from `pendingSubscribes`; if `returnCodes.includes(0x80)`, emits non-fatal `'subscribeError'` (connection stays live). |
| `CONNECTED` | `pingTimer` tick | `CONNECTED (AWAIT_PONG)` | `connected && socket && !closing && !pongTimer` | Writes `encodePingreq()`, arms `pongTimer` (`min(keepalive*1000, 15000)`). |
| `CONNECTED (AWAIT_PONG)` | `handlePacket(PINGRESP)` | `CONNECTED` | `pongTimer !== null` | Clears `pongTimer`. |
| `CONNECTED (AWAIT_PONG)` | `pongTimer` expires | `DISCONNECTED` | `connected && socket` | Clears `pongTimer`, emits `'error'`, calls `socket.destroy()`. |
| `CONNECTED` | `publish` (QoS 1) | `CONNECTED` | `inFlight.size < MAX_IN_FLIGHT` vs. full | If slots free: allocates ID avoiding `inFlight` and `pendingSubscribes`, stores in `inFlight`, writes `PUBLISH`. If full: enqueues in `pendingQueue` without dropping `inFlight`. |
| `DISCONNECTED`/`CONNECTING` | `publish` | same | `!closing` | Inserts/deduplicates by `topic` in `pendingQueue` (evicting oldest if `>= MAX_PENDING_QUEUE`). |
| Any active socket | `handleData` decode/listener throws | `CLOSING_SOCKET` | `catch (err)` | Resets `rxBuffer` to `EMPTY_BUFFER`, emits `'error'`, calls `socket.destroy()`. |
| Any active socket | `socket` `close` | `RECONNECT_WAIT` or `CLOSED` | `this.socket === socket` | Sets `connected=false`, `socket=null`, `rxBuffer=EMPTY_BUFFER`, `clearTimers()`, clears `pendingSubscribes`; if `clean`, calls `requeueInFlight()` (preserving newer `pendingQueue` ahead of `inFlight`), else keeps `inFlight` for persistent session resume; emits `'close'` if `wasConnected`; if `!closing`, calls `scheduleReconnect()`. |
| `RECONNECT_WAIT` | `reconnectTimer` expires | `CONNECTING` | `!closing` | Clears `reconnectTimer`, calls `openConnection()`. |
| Any state | `endAsync` | `CLOSING` -> `CLOSED` | sets `closing=true` | `clearTimers()`, clears `pendingSubscribes`, detaches `this.socket=null`, `this.connected=false`, `rxBuffer=EMPTY_BUFFER`, writes `DISCONNECT` if `wasConnected`, calls `socket.end()`, arms 1s `forceTimer` to `socket.destroy()`, resolves on `'close'` or `forceTimer`. |

---

### M2: `Location` WebSocket and Device Discovery (`lib/ring-client/location.js`, `lib/ring-client/location-socket.js`, `lib/ring-client/ring-types.js`, `lib/observable.js`)

**State space**
Effective tuple: `LocationSocket` transport state (`disconnected, reconnecting, reconnectAttempt, reconnectTimer, resolveReconnectWait, abortConnect, connectTimer, livenessTimer, livenessProbeTimer, lastMessageAt, activeSocket, connectionPromise, onConnected`, proxied on `Location`) plus `Location` hub/device state (`assets, receivedAssetDeviceLists, offlineAssets, trackedDevices, lastPublishedDeviceCount, onDevices, securityPanel, seq`).
- Enforced locally: `Location.hasHubs` check in `getConnection` and `getDevices`; `activeSocket` ownership checks on `message`/`error`/`close`/`open` and `scheduleReconnect`; `this.disconnected` re-checks before/after ticket fetch, inside `'open'`, and inside reconnect wait; immediate `resolveReconnectWait`/`abortConnect` resolution, `clearConnectTimer()`/`clearLivenessTimers()`, and `CONNECTING` socket close in `disconnect()`; `connectTimeoutMs` (`30s`) handshake deadline and `startLivenessMonitor` (`5m` idle interval + `DeviceInfoDocGetList` probe + `30s` reply timeout) to detect silent TCP blackholes; non-blank string `host`/`ticket` validation, `isWebSocketSupportedAsset` type guard, and `try/catch` around `new WebSocket(url)` before `onAssetsUpdated(supportedAssets)` so malformed ticket responses preserve existing `assets` and schedule reconnect; `WebSocket.OPEN` guard in `sendMessage()`; `async triggerAlarm()` rejection containment; bounded timeout, `complete()`, and `AbortSignal` cleanup in `firstValueFrom`/`setAlarmMode()`.

**Invariants**
- **M2-I1 (`enforced`/`documented`, `Location.scheduleReconnect` & `test/resources.test.js`)**: At most one active WebSocket (`activeSocket`) or reconnect timer exists per `Location`; stale socket events and reconnect requests from superseded sockets are ignored. **Enforced (G2/F6).**
- **M2-I2 (`documented`, `test/resources.test.js`)**: `disconnect()` is terminal: once `disconnected === true`, no new `WebSocket` is created, in-flight ticket/connect/reconnect promises settle immediately as `{ disconnected: true }`, `CONNECTING` sockets close immediately, `onConnected` remains `false`, and `onDevices`/`RingDevice.onData` complete. **Enforced (G2/F7).**
- **M2-I3 (`documented`, `test/resources.test.js` & `README.md`)**: Transient ticket failures, missing/blank `host`/`ticket`, invalid WebSocket URLs (`new WebSocket(url)` throwing), missing asset `kind` fields, or empty `supportedAssets` during reconnect preserve existing `assets` and continue backed-off reconnection via `scheduleReconnect()` without poisoning `connectionPromise`. **Enforced (G2/F8, N4).**
- **M2-I4 (`inferred`, `Location.sendMessage` & `Location.setAlarmMode`)**: `sendMessage` rejects when disconnected or `readyState !== WebSocket.OPEN`, `firstValueFrom` rejects on `complete()`, `timeoutMs`, or `AbortSignal`, and `setAlarmMode` bounds waits (`15000ms`) and aborts its `securityPanel.onData` subscription on send failure. **Enforced (G2/F9).**
- **M2-I5 (`documented`, `README.md`)**: `onConnected` reflects actual live hub WebSocket reachability; `connectTimeoutMs` (`30s`) bounds stalled handshakes and `startLivenessMonitor` (`5m` idle probe + `30s` timeout) reconnects silently blackholed sockets while cancelling cleanly on incoming messages or `disconnect()`. **Enforced (F10).**

**Transition table**
| From state | Trigger | To state | Guard | Side effects |
| :--- | :--- | :--- | :--- | :--- |
| `IDLE` | `getConnection` | `ACQUIRING_TICKET` | `hasHubs && !connectionPromise` | Stores `createConnection()` in `connectionPromise`. |
| `ACQUIRING_TICKET` | `restClient.request(clap/tickets)` rejects | `RECONNECT_WAIT` | `!disconnected` | Calls `scheduleReconnect()`. |
| `ACQUIRING_TICKET` | `disconnect()` completes before ticket returns | `DISCONNECTED` | `this.disconnected` post-`await` | Returns `{ disconnected: true }` without constructing `WebSocket`. |
| `ACQUIRING_TICKET` | `clap/tickets` returns missing/blank `host`/`ticket`, 0 supported assets, or `new WebSocket(url)` throws | `RECONNECT_WAIT` | `!disconnected` | Preserves existing `assets`, logs error, and calls `scheduleReconnect()` instead of throwing or poisoning `connectionPromise`. |
| `ACQUIRING_TICKET` | `clap/tickets` returns valid `host`/`ticket`, `>= 1` supported assets, and `new WebSocket(url)` succeeds | `WS_CONNECTING` | `!disconnected && supportedAssets.length > 0` | Calls `onAssetsUpdated(supportedAssets)` (replacing `assets`, clearing `receivedAssetDeviceLists`/`offlineAssets`), closes any prior `activeSocket`, sets `activeSocket=socket`, `reconnecting=false`, registers `abortConnect`. |
| `WS_CONNECTING` | `socket` `open` | `WS_OPEN` | `!settled && !disconnected && activeSocket === socket` | Clears `connectTimer` and `abortConnect`, resets `reconnectAttempt=0`, records `lastMessageAt`, starts `startLivenessMonitor`, resolves `connectionPromise`, emits `onConnected(true)`, calls `requestList(...).catch(() => {})` per asset. |
| `WS_CONNECTING` | `connectTimer` expires (`connectTimeoutMs`) | `RECONNECT_WAIT` | `!settled && !disconnected` | Logs timeout, closes hung `socket`, rejects inner promise -> `.catch(reconnect)` calls `scheduleReconnect(socket)`. |
| `WS_CONNECTING` | `socket` `open` after `disconnect()` or supersede | `DISCONNECTED` | `disconnected \|\| activeSocket !== socket` | Closes `socket`, resolves `{ disconnected: true }` without emitting `onConnected(true)`. |
| `WS_CONNECTING` | `socket` `error` or `close` | `RECONNECT_WAIT` | `activeSocket === socket && !disconnected` | Clears `connectTimer`, rejects inner promise -> `.catch(reconnect)` and active listener call `scheduleReconnect(socket)`. |
| `WS_OPEN` | `livenessTimer` idle tick (`>= livenessIntervalMs`) | `WS_OPEN (AWAIT_PROBE)` | `activeSocket === socket && !disconnected && !livenessProbeTimer` | Invokes `onLivenessProbe(supportedAssets)` (`DeviceInfoDocGetList`) and arms `livenessProbeTimer` (`livenessTimeoutMs`); any server `message` clears `livenessProbeTimer`; expiry calls `scheduleReconnect(socket)`. |
| `WS_OPEN` | `message(DeviceInfoDocGetList)` | `WS_OPEN` | `activeSocket === socket && !disconnected && Array.isArray(m.body)` | Updates/inserts `trackedDevices`; when all `assets` reported and `trackedDevices.size !== lastPublishedDeviceCount`, emits `onDevices`. |
| `WS_OPEN` | `message(SessionInfo)` | `WS_OPEN` | `activeSocket === socket && !disconnected` | Tracks offline assets in `offlineAssets`; on return to `'online'`, calls `requestList(...).catch(() => {})`. |
| `WS_OPEN` | `message(HubDisconnectionEventType)` or `error` or `close` | `RECONNECT_WAIT` | `activeSocket === socket && !disconnected` | Emits `onConnected(false)`, sets `reconnecting=true`, clears and closes `activeSocket`, arms `reconnectTimer` (`resolveReconnectWait`), chains `createConnection()`. |
| `RECONNECT_WAIT` | `reconnectTimer` expires | `ACQUIRING_TICKET` | `!disconnected` | Clears `reconnectTimer`/`resolveReconnectWait`, sets `reconnecting=false`, invokes `createConnection()`. |
| `WS_OPEN` | `sendMessage` | `WS_OPEN` | `!disconnected && readyState === WebSocket.OPEN` | Assigns `seq++`, sends JSON frame; rejects cleanly if disconnected or not `OPEN`. |
| `WS_OPEN` | `setAlarmMode` | `WS_OPEN` | securityPanel found | Subscribes `firstValueFrom(securityPanel.onData, { skip: 1, timeoutMs: 15000, signal })`, sends `security-panel.switch-mode` (aborting subscription on error), compares `updatedData.mode === alarmMode`. |
| Any state | `disconnect` | `DISCONNECTED` | *(none)* | Sets `disconnected=true`, `reconnecting=false`, clears `reconnectTimer`, resolves `resolveReconnectWait` and `abortConnect`, closes and clears `activeSocket`, emits `onConnected(false)`, unsubscribes, disconnects `trackedDevices` (completing `onData`), completes `onDevices`. |

---

### M3: `RingRestClient` OAuth2, Session, and Retry Lifecycle (`lib/ring-client/rest-client.js`, `lib/ring-client/http.js`)

**State space**
Effective tuple: `(closed, refreshToken, authConfig, hardwareIdPromise, _authPromise, sessionPromise, sessionRefreshTimeout, timeouts, authRetryController, using2fa, promptFor2fa, onRefreshTokenUpdated, onSession)`.
- Enforced locally: `ensureOpen()` throws when `closed === true`; `setRefreshToken(token)` atomically updates `refreshToken`, `authConfig`, `hardwareIdPromise`, and clears `_authPromise`; `_authPromise` memoizes concurrent auth requests; `refreshAuth(rejectedAuth)` CAS-checks `this._authPromise === rejectedAuth`; `InvalidAuthResponseError` preserves existing `refreshToken`/`authConfig`; `refreshSession()` clears prior `sessionRefreshTimeout`, checks `this.sessionPromise === sessionPromise`, and schedules at most one active 12h timer on success only; `parseRetryAfterSeconds` clamps 429 delays (`1..600s`, defaulting invalid/missing values to `200s`); HTTP 401 (`maxAuthRetries = 2`) and 404-`hardwareId` (`maxSessionRetries = 2`) retries are bounded with `abortableDelay`; all `requestWithRetry` calls receive `{ signal: authRetryController.signal }` and `.unref()`ed timers.

**Invariants**
- **M3-I1 (`enforced`/`inferred`, `RingRestClient.setRefreshToken` & `RingMqtt.tokenWatchInterval`)**: `refreshToken`, `authConfig`, and `hardwareIdPromise` stay coupled via `setRefreshToken(token)` whenever tokens are initialized or restored. **Enforced (G3/F11).**
- **M3-I2 (`documented`, `test/ring-client.test.js`)**: Malformed OAuth responses without `refresh_token` preserve existing `refreshToken`/`authConfig`, and successful rotations emit `onRefreshTokenUpdated` with both old and wrapped new tokens. **Enforced.**
- **M3-I3 (`documented`, `test/ring-client.test.js` & `test/resources.test.js`)**: Retry backoffs are bounded and positive (including HTTP 429 `Retry-After` parsing clamped to `1..600s` with `200s` fallback), and persistent HTTP 401 and 404-`hardwareId` responses are capped at 2 retries with abortable backoff. **Enforced (G3/F12, G3/F13).**
- **M3-I4 (`enforced`/`inferred`, `RingRestClient.close`)**: Once `closed === true`, `authRetryController.abort()` cancels all in-flight fetches and all network/429/504/404/401 retry sleeps immediately. **Enforced (G3/F12, G3/F13).**
- **M3-I5 (`inferred`, `RingRestClient.refreshSession`)**: `refreshSession()` maintains at most one active 12h `sessionRefreshTimeout` across 404-`hardwareId` retries, overlapping refreshes, and failed `getSession()` calls, clearing it on `clearTimeouts()`/`close()`. **Enforced (N6).**

**Transition table**
| From state | Trigger | To state | Guard | Side effects |
| :--- | :--- | :--- | :--- | :--- |
| `READY (UNAUTH)` | `authPromise` getter | `AUTH_IN_FLIGHT` | `!_authPromise && !closed` | Calls `getAuth()`, stores `_authPromise`, schedules expiry clear at `(expires_in - 60) * 1000` in `timeouts`. |
| `AUTH_IN_FLIGHT` | OAuth 200 with valid `refresh_token` | `AUTHENTICATED` | `typeof newRefreshToken === 'string' && newRefreshToken` | Updates `authConfig` (`rt`, `hid`) and base64 `refreshToken`, emits `onRefreshTokenUpdated`. |
| `AUTH_IN_FLIGHT` | OAuth 200 missing `refresh_token` | `READY (UNAUTH)` | throws `InvalidAuthResponseError` | Keeps `refreshToken`/`authConfig`, clears `_authPromise` in catch. |
| `AUTH_IN_FLIGHT` | OAuth 400/401 `invalid_grant` | `TOKEN_CLEARED` | `grantData.refresh_token && invalidGrant` | Sets `refreshToken = undefined` and `authConfig = undefined`, recurses `getAuth()`, clears `_authPromise`. |
| `TOKEN_CLEARED` | `setRefreshToken(token)` | `READY (UNAUTH)` | caller supplies token | Atomically updates `refreshToken`, `authConfig`, `hardwareIdPromise`, and clears `_authPromise`. |
| `AUTH_IN_FLIGHT` | OAuth 412 or 400 `Verification Code*` | `AWAITING_2FA` | password grant | Sets `using2fa = true`, sets `promptFor2fa`, throws 2FA error. |
| `AUTHENTICATED` | Expiry timer fires | `READY (UNAUTH)` | `_authPromise === authPromise` | Removes timer from `timeouts`, clears `_authPromise`. |
| `AUTHENTICATED` | `request()` / `getSession()` receives HTTP 401 | `AUTH_IN_FLIGHT` -> retry or throw | `authRetries < maxAuthRetries (2)` | Calls `refreshAuth`, waits `abortableDelay(1000)`, retries with `authRetries + 1`; throws on limit. |
| `AUTHENTICATED` | `request()` receives HTTP 404 (`clientApi` + `hardwareId`) | `SESSION_REFRESH` -> retry or throw | `sessionRetries < maxSessionRetries (2)` | Calls `refreshSession()` if `sessionPromise === initialSessionPromise`, waits `abortableDelay(1000)`, retries with `sessionRetries + 1`; throws on limit. |
| `AUTHENTICATED` | `request()` receives HTTP 504 or 404 Ring error code | `RETRY_WAIT` -> retry | `status === 504` or known `ringErrorCodes` | Waits `abortableDelay(5000)` or `abortableDelay(20000)`, recurses `request()`. |
| `SESSION_REFRESH` | `getSession()` receives HTTP 429 | `RETRY_WAIT` -> retry | `response.status === 429` | Computes `parseRetryAfterSeconds(header, 200)` (`1..600s`), waits `abortableDelay((waitSeconds + 1) * 1000)`, recurses `getSession()`. |
| Any HTTP call | Network error (no `e.response`) | `NET_RETRY_WAIT` -> retry | `!allowNoResponse && !signal?.aborted` | Waits `abortableDelay(getRetryDelay(retryCount), signal)` (4s..60s) and recurses `requestWithRetry`. |
| Any state | `close` | `CLOSED` | *(none)* | Sets `closed = true`, aborts `authRetryController` (cancelling all active fetches and retry timers), clears `sessionRefreshTimeout` and calls `clearTimeouts()`. |

---

### M4: `RingMqtt`, `Mqtt`, and `HealthService` Bridge Orchestration (`lib/ring.js`, `lib/device-factory.js`, `lib/mqtt.js`, `lib/health.js`)

**State space**
Effective tuple: `(RingMqtt.client, RingMqtt.ringApiConnected, RingMqtt.mqttConnected, RingMqtt.discoveryPromise, RingMqtt.discoveryComplete, RingMqtt.locations, RingMqtt.devices, RingMqtt.refreshToken, RingMqtt.republishCount, RingMqtt.republishLoops, RingMqtt.disconnectTimers, RingMqtt.disconnectGraceMs, RingMqtt.shuttingDown, RingMqtt.tokenWatchInterval, Location.isSubscribed, Location.isConnected, Mqtt.client, Mqtt.connected, HealthService.server)`.
- Enforced locally: `listenersRegistered` idempotency guard; early `onRefreshTokenUpdated` subscription in `RingMqtt.init` before `getProfile()` with flush-on-failure and cleanup; `discoveryPromise` serialization of `initRingData` with `try/catch` in `mqtt_state`, per-location failure isolation in `_runDiscovery()`, `discoveryComplete` tracking so partial multi-location failures publish healthy locations immediately and retry missing locations on reconnect without duplicating existing ones; isolated per-location `republishLoops` counts with full active+idle location trigger on `ha_status` `'online'`; per-location `disconnectTimers` cancelled on `onConnected(true)`, duplicate `onConnected(false)`, and `shutdown()` (`clearDisconnectTimer`); `getHealth()` scoped to hub locations with discovered devices and active `restClient.refreshToken`; `evaluateHealth` pure conjunction of `mqttConnected && ringApiConnected && locationsTotal > 0 && locationsConnected === locationsTotal`.

**Invariants**
- **M4-I1 (`documented`, `README.md` & `test/ring-client.test.js`)**: Every refresh token rotated by `RingApi` is captured by subscribing `onRefreshTokenUpdated` before `getProfile()` and flushed via `State.flushIfDirty()` even on partial startup failure. **Enforced (G4/F14).**
- **M4-I2 (`inferred`, `RingMqtt.initRingData` & `RingMqtt.publishLocations`)**: Concurrent MQTT flaps share a single `discoveryPromise`, `mqtt_state` catches errors without unhandled rejections, per-location discovery failures in `_runDiscovery()` are isolated so healthy locations still publish immediately, locations are added to `this.locations` only after `location.getDevices()` succeeds, and `discoveryComplete` ensures partial failures retry missing locations on the next `mqtt_state: 'connected'` without duplicating existing locations or devices. **Enforced (G4/F15, N3).**
- **M4-I3 (`documented`, `test/resources.test.js` & `README.md`)**: Per-location `republishLoops` counters do not stomp each other via shared `republishCount`, and `ha_status` `'online'` republishes every discovered location with devices (bumping active loops and starting loops for idle locations). **Enforced (G4/F16).**
- **M4-I4 (`documented`, `README.md` & `test/state-and-health.test.js`)**: `/healthz` returns `200` if and only if MQTT, Ring API (including non-empty `restClient.refreshToken`), and all managed hub locations (those with discovered devices) are online, and `503` when degraded. **Enforced (G4/F17).**
- **M4-I5 (`inferred`, `RingMqtt.publishLocations`)**: `location.isConnected` enforces a strict continuous-outage `disconnectGraceMs` (`30s`) via per-location `disconnectTimers` cancelled on `onConnected(true)` and `shutdown()`, so stale timers from rapid flaps never prematurely mark devices offline. **Enforced (F18).**

**Transition table**
| From state | Trigger | To state | Guard | Side effects |
| :--- | :--- | :--- | :--- | :--- |
| `BOOT` | `RingMqtt.init(state)` | `RING_CONNECTED` or `BOOT` | `!this.client` | Creates `new RingApi`, subscribes `onRefreshTokenUpdated` immediately, awaits `getProfile()`. On success: keeps sub, sets `ringApiConnected=true`, emits `ring_api_state: 'connected'`. On catch: unsubscribes, flushes state if token rotated, disconnects `client`, resets `client=null`, `ringApiConnected=false`. |
| `RING_CONNECTED` | `ring_api_state: 'connected'` | `MQTT_CONNECTING` | `!Mqtt.client` | Calls `Mqtt.init()`, connects `MqttClient`, subscribes `hass_topic`, `hass/status`, `hassio/status`. |
| `MQTT_CONNECTING` | `MqttClient` `'connect'` | `DISCOVERING` | `!Mqtt.connected` | Sets `Mqtt.connected=true`, emits `mqtt_state: 'connected'`; `RingMqtt` sets `mqttConnected=true`, awaits serialized `initRingData()` (isolating per-location failures and updating `discoveryComplete`), pushes each location after `getDevices()` succeeds, calls `publishLocations()` if `locations.length > 0 && mqttConnected && !shuttingDown`. |
| `RUNNING` | `MqttClient` `'close'`/`'reconnect'`, or `'error'` when `!client.connected` | `MQTT_DISCONNECTED` | `!client.connected` on `'error'` | Sets `Mqtt.connected=false`, emits `mqtt_state: 'disconnected'`; `RingMqtt` sets `mqttConnected=false` (exits active `publishDevices` loops). |
| `MQTT_DISCONNECTED` | `MqttClient` `'connect'` | `RUNNING` or `DISCOVERING` | `discoveryComplete && locations.length > 0` vs. incomplete | Sets `Mqtt.connected=true`, `RingMqtt.mqttConnected=true`; if complete, calls `publishLocations()`; if incomplete, re-runs `initRingData()` to discover failed locations without duplicating existing ones, then publishes. |
| `RUNNING` | `location.onConnected(true)` | `LOC_ONLINE` | `!shuttingDown` | Clears pending `disconnectTimers` entry via `clearDisconnectTimer`; if `!location.isConnected`, sets `location.isConnected=true` and starts/bumps `publishDevices(location)`. |
| `LOC_ONLINE` | `location.onConnected(false)` | `LOC_OFFLINE` (after `disconnectGraceMs`) | `!shuttingDown && !location.onConnected.getValue()` | Replaces any prior `disconnectTimers` entry with a new `disconnectGraceMs` (`30s`) timer; on expiry, if still `!shuttingDown && !onConnected.getValue()`, sets `location.isConnected=false` and calls `device.offline()` for location devices. |
| `RUNNING` | `ha_status('online')` | `REPUBLISHING` | `republishLoops.size > 0` vs. `else` | If active loops exist: sets `republishCount=6`, bumps all active `republishLoops` to 6, and starts `publishDevices(loc, undefined, 6)` for every idle location with devices. Otherwise: sleeps 15s, sets `republishCount=6`, calls `publishLocations()`. |
| `RUNNING` | `tokenWatchInterval` (60s) | `RUNNING` | `client && !restClient.refreshToken && this.refreshToken` | Calls `client.restClient.setRefreshToken(this.refreshToken)`. |
| Any state | `GET /healthz` | same | `HealthService.server` listening | Evaluates `evaluateHealth({ mqttConnected: mqtt.connected, ...ring.getHealth() })`, returns `200` or `503`. |
| Any state | `RingMqtt.shutdown()` | `SHUTTING_DOWN` | *(none)* | Sets `shuttingDown=true`, `ringApiConnected=false`, `discoveryComplete=false`, clears `tokenWatchInterval` and all `disconnectTimers`, unsubscribes, calls `device.stop()`, disconnects `RingApi`. |

---

### M5: `State`, `writeFileAtomic`, and `init-ring-mqtt.js` Persistence (`lib/state.js`, `lib/atomic-write.js`, `lib/main.js`, `init-ring-mqtt.js`)

**State space**
Effective tuple: `(State.valid, State.dirty, State.tokenDirty, State.writeTimer, State.flushPromise, State.lastFileIdentity, State.file, State.data { ring_token, systemId, devices })` in `ring-mqtt.js`, plus on-disk JSON file `/data/ring-state.json` and transient sibling `.hex.tmp` files written by `writeFileAtomic` from either `ring-mqtt.js` or `init-ring-mqtt.js`.
- Enforced locally: `writeFileAtomic` opens temp file with `0o600`, writes, calls `fh.sync()`, `fh.chmod(mode)`, closes, renames, and best-effort `fsync`s parent directory; `State` serializes writes via `flushPromise` + `while (this.dirty)` loop, preserves `dirty`/`tokenDirty` and schedules retry on write error, awaits `flushPromise` and `dirty` in `flushIfDirty()`, skips `loadStateData()` whenever `dirty || tokenDirty || flushPromise` so unflushed rotated tokens cannot be overwritten by stale disk state, quarantines corrupt/non-object `ring-state.json` to `ring-state.json.corrupt.<ts>-<hex>` and fails closed with `ECORRUPTSTATE` (while self-healing valid objects with malformed `devices`), and merges externally updated on-disk `ring_token` when `lastFileIdentity` changes; `Main.attemptRingConnection()` calls `state.flushIfDirty()` before reloading `state.loadStateData()` when clean; `init-ring-mqtt.js` (`saveTokenToStateFile`) re-reads latest on-disk state right before saving `ring_token`.

**Invariants**
- **M5-I1 (`documented`, `README.md` & `test/state-and-health.test.js`)**: Persistent Ring state (`ring_token`, `systemId`, `devices`) is stored atomically (`0600`) in `ring-state.json`; writes are serialized by `flushPromise` so older writes cannot reorder over newer mutations, and `flushIfDirty()` awaits all in-flight and pending writes. **Enforced (G5/F19).**
- **M5-I2 (`inferred`, `State.flushStateFile` & `State.loadStateData`)**: Any mutation sets `dirty = true` until a write containing that snapshot succeeds on disk; transient I/O failures restore `dirty` (and `tokenDirty`) and reschedule a retry write, while `loadStateData()` refuses to overwrite dirty/flushing state and `Main.attemptRingConnection()` flushes dirty state before reloading clean disk updates. **Enforced (G5/F20, N7).**
- **M5-I3 (`documented`, `README.md`)**: Re-authenticating via `docker exec -it ringmqtt node init-ring-mqtt.js` preserves concurrent `devices` updates (`saveTokenToStateFile`), is not clobbered by in-process `State` device writes (`mergeExternalTokenIfChanged`), and is picked up on retry by `Main.attemptRingConnection()`. **Enforced (G5/F21).**
- **M5-I4 (`documented`, `README.md` & `test/state-and-health.test.js`)**: `RING_TOKEN` env var bootstraps only when `ring-state.json` has no saved token, `writeFileAtomic` fsyncs the temp file handle before rename and best-effort fsyncs the parent directory, and `loadStateData` quarantines corrupt or non-object JSON files to `ring-state.json.corrupt.<ts>-<hex>` and fails closed (`ECORRUPTSTATE`) while self-healing malformed `devices` maps on valid JSON objects. **Enforced (G5/F22, F23).**

**Transition table**
| From state | Trigger | To state | Guard | Side effects |
| :--- | :--- | :--- | :--- | :--- |
| `UNLOADED` | `State.init` -> `loadStateData` | `CLEAN` | file exists & plain JSON object | Parses `data`, validates plain-object `devices`, ensures string `systemId`/`ring_token`, records `lastFileIdentity`; strips legacy `push_credentials` (marks `dirty`, flushes); bootstraps `envRingToken` if `!data.ring_token` (marks `dirty`/`tokenDirty`, flushes). |
| `UNLOADED` | `loadStateData` (missing file) | `CLEAN` (fresh state) | `!exists` | `initStateData()` generates fresh `systemId`, empty `ring_token`, `{}` `devices`, clears `lastFileIdentity`. |
| `UNLOADED` | `loadStateData` (corrupt or non-object JSON) | `ERROR (ECORRUPTSTATE)` | `catch` | Renames `ring-state.json` to `ring-state.json.corrupt.<ts>-<hex>`, sets `valid=false`, clears `lastFileIdentity`, throws `ECORRUPTSTATE` (failing closed via `ProcessHandlers.shutdown(1)` without overwriting the corrupt file). |
| `CLEAN` | `updateToken` or `setDeviceSavedState` (changed) | `DIRTY_DEBOUNCED` | value changed | Mutates `this.data`, sets `dirty = true` (and `tokenDirty = true` for token), arms 1000ms `writeTimer` if none active. |
| `DIRTY_DEBOUNCED` | `writeTimer` fires | `FLUSHING` | `!flushPromise` | Clears `writeTimer`, starts single-flight `flushStateFile()` loop. |
| `FLUSHING` | Mutation arrives during write | `FLUSHING (RE-DIRTY)` | `flushPromise !== null` | Mutates `this.data`, sets `dirty = true`; active `while (this.dirty)` loop immediately serializes a follow-up write after current write completes. |
| `DIRTY_DEBOUNCED`/`FLUSHING` | `flushIfDirty()` (shutdown) | `CLEAN` | awaits `flushPromise`, then flushes if `dirty` | Cancels `writeTimer`, awaits in-flight `flushPromise`, runs one final `flushStateFile()` if still `dirty`. |
| `FLUSHING` | `writeFileAtomic` succeeds | `CLEAN` (or next loop tick) | no error | Merges newer external on-disk `ring_token` if `!hadTokenMutation && fileIdentityChanged`, writes + `fh.sync()` + `chmod` + `rename` + dir `fsync`, updates `lastFileIdentity`. |
| `FLUSHING` | `writeFileAtomic` rejects | `DIRTY_RETRY` | `catch (err)` | Restores `dirty = true` (and `tokenDirty`), logs error, calls `saveStateFile()` to schedule retry, breaks out of immediate loop. |
| Any state | External `init-ring-mqtt.js` | `DISK_UPDATED` | user completes 2FA | `saveTokenToStateFile` re-reads latest `ring-state.json`, updates only `ring_token`, writes atomically (`0600`); `Main.attemptRingConnection()` calls `state.flushIfDirty()` and reloads `state.loadStateData()` when `!state.dirty && !state.tokenDirty`. |

---

### M6: Alarm Device Discovery, Availability, and Peripherals (`devices/base-ring-device.js`, `devices/ha-discovery.js`, `devices/base-socket-device.js`, `devices/base-station.js`, `devices/binary-sensor.js`, `devices/keypad.js`)

**State space**
Effective tuple per device: `(availabilityState ∈ {'unpublished','online','offline'}, shutdown, entity[k].{published, state_topic, command_topic, json_attributes_topic}, attributeTimer, subscriptions, eventListeners, lastPublishedPayloads, userInfoCache)`, plus subclass state:
- `BaseStation`: `(volumeDetectTimer, resolveVolumeDetectWait, entity.volume)`.
- `BinarySensor`: `(data.bypass_mode, data.published_bypass_mode, data.chirp_tone, data.published_chirp_tone)`.
- `Keypad`: `(data.motion.{state, publishedState, timeout})`.
- Enforced locally: `availabilityState` check in `isOnline()`; `shutdown` and `isLocationConnected()` guards across every `await` in `RingSocketDevice.publish()` and `RingDevice.online()`/`publishDiscovery()`; `eventListeners` registration and `utils.event.off` cleanup in `RingDevice.stop()` plus `if (this.shutdown) return` and synchronous `try/catch` + promise `.catch(...)` containment around `processCommand()`; `!this.device.supportsVolume` guards and `.catch(...)` handlers on `setVolume()`/`setInfo()` in `Keypad`, `BaseStation`, and `BinarySensor`; `mqttPublishIfChanged` deduplicates unchanged live (`!force`) ticks and 300s `attributeTimer` refreshes while forced `publish()` always emits full non-retained state and `offline()`/`stop()` clear `lastPublishedPayloads`; `userInfoCache` bounds `getUserInfo` at 32 entries / 1h TTL (caching valid objects only and clearing on `stop()`); `BaseStation` re-publishing discovery when `entity.volume` is added post-discovery, `entity.volume?.state_topic` guard in `publishState()`, and `origVolume` restore if `stop()` aborts mid-probe.

**Invariants**
- **M6-I1 (`documented`, `test/devices.test.js` & `README.md`)**: Every MQTT publish from a device targets a valid populated discovery topic (`state_topic` / `json_attributes_topic`), never `undefined`; `BaseStation` re-runs `publishDiscovery()` if `entity.volume` is added after initial discovery and guards `publishState()` on `entity.volume?.state_topic`. **Enforced (G7/F24).**
- **M6-I2 (`inferred`, `RingSocketDevice.publish` & `ProcessHandlers.shutdown`)**: A device never transitions to `'online'` or calls `publishState()` after its location disconnects or `shutdown` begins. **Enforced (G7/F25, G7/F30).**
- **M6-I3 (`inferred`, `RingDevice.stop`)**: After `stop()` (`shutdown === true`), all `utils.event` command listeners are detached (`off`), no command executes `processCommand()`, and no listeners leak. **Enforced (G7/F26).**
- **M6-I4 (`inferred`, `BaseStation.detectVolumeAccess`)**: The startup volume capability probe restores `origVolume` on completion, error, or mid-probe cancellation via `stop()`. **Enforced (G7/F24).**
- **M6-I5 (`inferred`, `RingDevice.publishDiscovery` & device command handlers)**: Inbound MQTT command handlers contain synchronous throws and async rejections (`processCommand()`, `Keypad`/`BaseStation` `supportsVolume` + `setVolume()`, `Keypad`/`BinarySensor` `setInfo()`, and `async Location.triggerAlarm()`), preventing socket teardown or unhandled promise rejections. **Enforced (N2).**

**Transition table**
| From state | Trigger | To state | Guard | Side effects |
| :--- | :--- | :--- | :--- | :--- |
| `UNPUBLISHED` | `constructor` | `UNPUBLISHED` | *(none)* | Initializes `entity`, `eventListeners`, subscribes `device.onData`, starts `attributeTimer`; `BaseStation` starts unawaited `detectVolumeAccess()`. |
| `UNPUBLISHED`/`OFFLINE`/`ONLINE` | `publish(true)` | `ONLINE` (or abort) | `locationConnected && !shutdown && isLocationConnected()` before and after each `await` | Awaits `publishDiscovery()`, sleeps 2s (for HA subscribe timing & BaseStation probe), awaits `online()` (publishes `'online'`), checks `!shutdown && isOnline() && isLocationConnected()`, calls forced `publishState()`. |
| `ONLINE` | `device.onData` update | `ONLINE` | `isOnline()` | Calls `publishState(data)` -> publishes changed entity state topics and attributes via `mqttPublishIfChanged`. |
| `ONLINE` | `attributeTimer` fires (300s) | `ONLINE` | `!shutdown && availabilityState === 'online'` | Calls `publishAttributes(false)` (skipping unchanged payloads), reschedules `attributeTimer`. |
| `ONLINE`/`UNPUBLISHED` | `BaseStation.detectVolumeAccess()` succeeds | same (with `entity.volume` discovered) | `!shutdown && device.data.volume === testVolume` | Restores `origVolume`, adds `this.entity.volume`, and if `entity.info?.published`, awaits `publishDiscovery()` to populate `volume.state_topic` and `command_topic`. |
| `ONLINE`/`UNPUBLISHED` | `BaseStation.detectVolumeAccess()` aborted by `stop()` | `STOPPED` | `shutdown === true && volumeChanged` | Best-effort restores `origVolume` (`setVolume(origVolume).catch(() => {})`) and exits. |
| `ONLINE` | `offline()` | `OFFLINE` | *(none)* | Sets `availabilityState='offline'`, clears `lastPublishedPayloads`, publishes `'offline'` to `availabilityTopic`. |
| `ONLINE` | `Keypad` `keypad.motion` impulse | `MOTION_ON` -> `MOTION_OFF` (20s) | `isOnline()` | Publishes `'ON'`, arms 20s timeout to publish `'OFF'`. |
| Any state | `stop()` | `STOPPED` | *(none)* | Sets `shutdown=true`, clears timers, unsubscribes `this.subscriptions`, detaches all `this.eventListeners` from `utils.event`, clears `lastPublishedPayloads` and `userInfoCache`. |
| `STOPPED` | Inbound MQTT command on `utils.event` | `STOPPED` | listener detached & `if (this.shutdown) return` | Ignored; `processCommand()` never executes. |

---

### M7: `SecurityPanel` Alarm Mode, Countdown, and Retry Machine (`devices/security-panel.js`, `devices/alarm-helpers.js`)

**State space**
Effective tuple: `(data.publishedState, data.attributes { alarmClearedBy, alarmClearedTime, entrySecondsLeft, exitSecondsLeft, lastArmedBy, lastArmedTime, lastDisarmedBy, lastDisarmedTime, targetState }, lastEventTs, commandSeq, cancelRetrySleep, bypassCapableDevices, shutdown, availabilityState)`.
- Enforced locally: monotonic `commandSeq` and `cancelPendingCommand()`/`sleepCancellable()` cancelling earlier retrying arm/disarm loops immediately on any newer `alarm/command` or `stop()`; per-prefix monotonic `lastEventTs` checked before and after `await getUserInfo()`; `if (this.shutdown || !this.isOnline()) return` guard in `processAlarmMode()`; `eventOccurredTsMs` finiteness fallback (`test/devices.test.js`, `test/fuzz.test.js`).

**Invariants**
- **M7-I1 (`inferred`, `SecurityPanel.setAlarmMode`)**: A newer explicit alarm mode command (especially `DISARM`) or `stop()` immediately cancels any earlier retrying command via `commandSeq` + `cancelRetrySleep`; a stale retry loop can never re-arm a disarmed panel. **Enforced (G6/F27).**
- **M7-I2 (`inferred`, `SecurityPanel.updateAlarmAttributes`)**: Stale history (`initAlarmAttributes`) or slower earlier `getUserInfo` responses (`processAlarmMode`) with older `eventTs < lastEventTs[attrPrefix]` cannot overwrite newer attribution. **Enforced (G6/F28).**
- **M7-I3 (`inferred`, `SecurityPanel.processAlarmMode`)**: Mode-update publishing is skipped if `this.shutdown || !this.isOnline()` after awaiting `updateAlarmAttributes()`. **Enforced (G6/F28).**
- **M7-I4 (`documented`, `test/devices.test.js` & `test/fuzz.test.js`)**: Invalid or missing `eventOccurredTsMs` timestamps fall back to a valid ISO timestamp without throwing. **Enforced.**

**Transition table**
| From state | Trigger | To state | Guard | Side effects |
| :--- | :--- | :--- | :--- | :--- |
| `INIT` | `constructor` | `INIT_HISTORY` | *(none)* | Computes initial `publishedState`/`targetState`, initializes `commandSeq=0`, `lastEventTs={}`, fires unawaited `initAlarmAttributes()`, subscribes `location.onDataUpdate`. |
| `INIT_HISTORY` | `initAlarmAttributes()` resolves | same | `!shutdown && Array.isArray(alarmEvents)` | Awaits `updateAlarmAttributes` for latest historical arm/disarm events; writes only if `eventTs >= lastEventTs[attrPrefix]`. |
| `ONLINE` | `onDataUpdate` (`mode-switched.*` / `exit-delay` / `alarm-cleared`) | `UPDATING_MODE` -> `ONLINE` | `isOnline()` | Sets `targetState`, awaits monotonic `updateAlarmAttributes()`, checks `!shutdown && isOnline()`, calls `publishAlarmState()`. |
| `ONLINE` | `onDataUpdate` (`security-panel.countdown`) | `ONLINE` | `isOnline()` | Updates `entrySecondsLeft` / `exitSecondsLeft`; publishes attributes if `publishedState !== targetState`. |
| `ONLINE` | `alarm/command` (`disarm`/`arm_home`/`arm_away`) | `RETRYING_MODE` (up to 5x) | `!shutdown` | Calls `cancelPendingCommand()` (bumping `commandSeq` and waking prior retry timer), loops while `!setAlarmSuccess && !shutdown && seq === commandSeq`, using `sleepCancellable(1000, seq)` and `sleepCancellable(10000, seq)`. |
| `RETRYING_MODE` | Newer `alarm/command` or `stop()` | superseded / `STOPPED` | `seq !== commandSeq \|\| shutdown` | Cancels active sleep immediately; stale loop exits without issuing further arm/disarm calls. |
| `ONLINE` | `siren/command`, `police/command`, `fire/command` | `ONLINE` | `entity.hasOwnProperty(...)` for panic | Fires `soundSiren`/`silenceSiren`/`triggerBurglarAlarm`/`triggerFireAlarm`/`setAlarmMode('none')` with `.catch(...)`. |

---

### M8: `Main` and `ProcessHandlers` Startup and Shutdown (`ring-mqtt.js`, `lib/main.js`, `lib/process-handlers.js`, `lib/health.js`)

**State space**
Effective tuple: `(Main.shuttingDown, ProcessHandlers.initialized, ProcessHandlers.shuttingDown, HealthService.server, RingMqtt.shuttingDown)`.
- Enforced locally: `ProcessHandlers.initialized` prevents duplicate signal registration; `ProcessHandlers.shuttingDown` prevents re-entrant `shutdown()`; `ring-mqtt.js` attaches `.catch(...)` to `main.start()` forwarding fatal startup rejections to `processHandlers.shutdown(1)`; `Main.shuttingDown` stops `waitForNetwork()` and `attemptRingConnection()` loops; `HealthService.stop()` invokes `server.closeAllConnections?.()` with a 1000ms fallback timer; `ProcessHandlers.shutdown()` sets `ring.shuttingDown = true` and `ringDevice.shutdown = true` on all devices before awaiting `health.stop()`, isolates each teardown step in `try/catch`, and guarantees `process.exit(exitCode)` in `finally`.

**Invariants**
- **M8-I1 (`inferred`, `HealthService.stop` & `ProcessHandlers.shutdown`)**: Graceful shutdown is bounded in duration and closes active loopback `/healthz` sockets via `closeAllConnections()` plus a 1000ms fallback timer so teardown always reaches offline publication, `state.flushIfDirty()`, and `mqtt.shutdown()`. **Enforced (G7/F29).**
- **M8-I2 (`inferred`, `ProcessHandlers.shutdown`)**: Once shutdown begins, `ring.shuttingDown` and every device's `shutdown` flag are set synchronously before any `await`, preventing any device from transitioning to `'online'` or starting new discovery/republish cycles during teardown. **Enforced (G7/F30).**
- **M8-I3 (`inferred`, `ProcessHandlers.shutdown`)**: `shutdown(exitCode)` guarantees `process.exit(exitCode)` in `finally` even if any intermediate teardown step throws or rejects. **Enforced (G7/F30).**
- **M8-I4 (`documented`, `ring-mqtt.js` entrypoint)**: Fatal `Main.start()` startup errors (e.g. `HealthService.start()` `EADDRINUSE`) exit with non-zero code `1` via `ProcessHandlers.shutdown(1)` rather than exiting `0` after the non-exiting `unhandledRejection` listener handles them. **Enforced (N5).**

**Transition table**
| From state | Trigger | To state | Guard | Side effects |
| :--- | :--- | :--- | :--- | :--- |
| `STARTING` | `ring-mqtt.js` entry | `CONFIG_LOADED` or `SHUTTING_DOWN` -> `EXIT(1)` | `config.initOrExit()` and `health.start()` succeed | Registers `ProcessHandlers`, loads config, registers `mqtt`/`ring` listeners, starts `health` HTTP server; on fatal `main.start()` rejection, logs error and calls `processHandlers.shutdown(1)`. |
| `CONFIG_LOADED` | `Main.init()` | `WAIT_NETWORK` or `EXIT(1)` | `state.data.ring_token` non-empty | Loads `state`, exits 1 if no token; polls DNS for `oauth.ring.com` every 10s while `!shuttingDown`. |
| `WAIT_NETWORK` | DNS succeeds | `CONNECT_RING` -> `RUNNING` | `!shuttingDown` | Calls `ring.init(state)` every 60s until truthy `RingApi` returned, flushing dirty state via `state.flushIfDirty()` and reloading `state.loadStateData()` only when clean. |
| Any state | `SIGINT` / `SIGTERM` / `uncaughtException` / `fatal_error` | `SHUTTING_DOWN` -> `EXIT(exitCode)` | `!ProcessHandlers.shuttingDown` | Synchronously sets `ProcessHandlers.shuttingDown=true`, `Main.shuttingDown=true`, `RingMqtt.shuttingDown=true`, and `device.shutdown=true` on all devices; awaits bounded `health.stop()`; marks `'online'` devices `'offline'` and sleeps 500ms if any published; runs `ring.shutdown()`, `state.flushIfDirty()`, `mqtt.shutdown()` with per-step error isolation; always calls `process.exit(exitCode)` in `finally`. |
| `SHUTTING_DOWN` | Duplicate signal / exception | `SHUTTING_DOWN` | `ProcessHandlers.shuttingDown === true` | Returns immediately (no-op). |

---

## 3. Known Gaps

None. All four previously deferred `product-ambiguity` gaps (`F5`, `F10`, `F18`, `F23`) are now resolved and enforced with regression tests:

- **F5 (M1, Enforced)**: `MqttClient` defaults to `clean: true` with newer-wins `requeueInFlight()` (`N1`), supports `clean: false` persistent sessions with OASIS MQTT 3.1.1 §4.4 `DUP=1` / original-`packetId` redelivery when `CONNACK.sessionPresent === true`, and `Mqtt.init()` routes synchronous config/init errors through `'fatal_error'` -> `ProcessHandlers.shutdown(1)` so rotated tokens flush before exit.
- **F10 (M2 / M2-I5, Enforced)**: `LocationSocket` enforces a `30s` `connectTimeoutMs` handshake deadline and a `5m` idle `startLivenessMonitor` (`DeviceInfoDocGetList` probe with `30s` timeout) to detect and reconnect silently blackholed sockets.
- **F18 (M4 / M4-I5, Enforced)**: `RingMqtt.publishLocations` tracks per-location `disconnectTimers` (`clearDisconnectTimer` on `onConnected(true)` and `shutdown()`), enforcing a strict continuous `30s` outage window across rapid WebSocket flaps.
- **F23 (M5 / M5-I4, Enforced)**: `State.loadStateData` quarantines corrupt or non-object `ring-state.json` files to `ring-state.json.corrupt.<ts>-<hex>` and fails closed (`ECORRUPTSTATE`) rather than silently minting a new `systemId` or overwriting the corrupt file.

---

## 4. Unmodeled Coverage Gaps

- **G1 (`lib/observable.js`)**: `Subject`, `BehaviorSubject`, `ReplaySubject`, `firstValueFrom` (completion, timeout, and abort-signal semantics audited via M2).
- **G2 (`lib/ring-client/api.js`)**: `RingApi` (`disconnected`, `locationsPromise`). `fetchAndBuildLocations` fetches `fetchRawLocations()` and `fetchRingDevices()` in parallel via `Promise.all`, clears `locationsPromise` on rejection, and checks `this.disconnected`; hub classification feeds M4.
- **G3 (`lib/ring-client/ring-device.js`, `lib/ring-client/subscribed.js`)**: `RingDevice` data wrapper (`onData` completed on `disconnect()`) and `Subscribed` list.
- **G4 (`lib/ring-client/util.js`)**: Module-global `timeouts` `Set` in `delay()`/`clearTimeouts()` (no longer used by `RingRestClient` retries).
- **G5 (`lib/config.js`)**: One-shot startup config loader (`loaded`, `data`), immutable after `Main.start()`.
- **G6 (`lib/debug.js`)**: Process-local `DEBUG` env regex cache; pure read-only logging filter.
- **G7 (`devices/range-extender.js`)**: Stateless `RingSocketDevice` subclass covered by M6.
