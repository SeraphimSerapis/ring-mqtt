# ring-mqtt (Ring Alarm Edition)

Minimal, hardened fork of [tsightler/ring-mqtt](https://github.com/tsightler/ring-mqtt) stripped down exclusively to the Ring Alarm security system for Home Assistant MQTT discovery.

Cameras, chimes, intercoms, go2rtc, RTSP/WebRTC streaming, `s6-overlay`, `bashio`, the embedded Aedes IPC broker, and the Express 2FA web UI have all been removed. The Ring API client in `lib/ring-client/` is a trimmed MIT-licensed alarm subset derived from `ring-client-api` using Node 24 native `fetch`, `WebSocket`, and `node:crypto`.

## Supported Devices

* Alarm Control Panel (`security-panel`)
* Alarm Base Station (`hub.redsky`, `hub.kili`)
* Security Keypad (`security-keypad`)
* Contact Sensor, Motion Sensor, and Glassbreak Sensor (`sensor.contact`, `sensor.motion`, `sensor.glassbreak`)
* Z-Wave Range Extender (`range-extender.zwave`)

Home Assistant MQTT discovery topics and `unique_id` values remain compatible with upstream `ring-mqtt` v5.

## Configuration

Configuration is environment-first. An optional `/data/config.json` is still supported as a fallback, and environment variables override file values. Persistent Ring state (rotating refresh token, `systemId`, and per-sensor `bypass_mode`) is stored atomically in `/data/ring-state.json` (`0600`).

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `MQTT_URL` | (from components or `config.json`) | Full broker URL, e.g. `mqtt://<user>:<pass>@mosquitto:1883` |
| `MQTT_HOST` / `MQTTHOST` | (none) | Broker hostname (used when `MQTT_URL` is unset) |
| `MQTT_PORT` / `MQTTPORT` | `1883` (`8883` for `mqtts`) | Broker port (`1-65535`) |
| `MQTT_PROTOCOL` | `mqtt` | `mqtt` or `mqtts` |
| `MQTT_USER` / `MQTTUSER` | (empty) | Broker username |
| `MQTT_PASSWORD` / `MQTTPASSWORD` | (empty) | Broker password |
| `MQTT_OPTIONS` | (empty) | Optional comma-separated MQTT client flags |
| `RING_TOKEN` / `RINGTOKEN` | (empty) | Initial bootstrap token only when `ring-state.json` has no token |
| `RING_TOPIC` | `ring` | Base MQTT state/command prefix |
| `HASS_TOPIC` | `homeassistant/status` | Home Assistant birth/status topic |
| `DISARM_CODE` | (empty) | Optional Home Assistant alarm panel disarm code |
| `ENABLE_PANIC` | `false` | Expose police/fire panic switches on the alarm panel |
| `LOCATION_IDS` | (all) | Comma-separated Ring location IDs to filter discovery |
| `HEALTH_PORT` | `8080` | Loopback HTTP `/healthz` port (`0` disables) |
| `DEBUG` | `ring-mqtt` | Debug namespaces (`ring-*` enables verbose `ring-attr` and `ring-disc`) |

## Container Hardening & Healthcheck

* Base image: `alpine:3.23` with `nodejs` (Node 24 LTS) only, no `npm`, `yarn`, `git`, `curl`, `bash`, or `s6`.
* Runs non-root (`USER 1000:1000`, compatible with arbitrary `--user UID:GID` such as `1001:1001`), `--read-only`, `--cap-drop=ALL`, and `--security-opt=no-new-privileges:true` with only `/data` mounted writable.
* Loopback healthcheck: `node /app/ring-mqtt/healthcheck.js` queries `http://127.0.0.1:8080/healthz`, returning `200` only while MQTT, the Ring API, and all hub WebSocket connections are online.

## Re-authentication (2FA)

If Ring ever invalidates the stored refresh token, re-authenticate interactively against the mounted `/data` volume:

```bash
docker exec -it ringmqtt node init-ring-mqtt.js
```

## Development & Publishing

```bash
npm ci
npm run lint
npm test
npm audit --omit=dev --audit-level=high
```

Images build for `linux/amd64`, pass a digest-pinned Trivy `CRITICAL`/`HIGH` gate, and publish to `ghcr.io/seraphimserapis/ring-mqtt:YYYY.MDD.<run>` on pushes to `main` and weekly Mondays at `02:23 UTC` without cache.

## License & Attribution

MIT License. Based on [tsightler/ring-mqtt](https://github.com/tsightler/ring-mqtt) and [dgreif/ring](https://github.com/dgreif/ring) (`ring-client-api`, MIT License, see `lib/ring-client/LICENSE`).
