import http from 'node:http'
import debugModule from './debug.js'

const debug = debugModule('ring-mqtt')

export function evaluateHealth({ mqttConnected, ringApiConnected, locationsTotal, locationsConnected }) {
    const healthy = Boolean(
        mqttConnected &&
        ringApiConnected &&
        locationsTotal > 0 &&
        locationsConnected === locationsTotal
    )

    return {
        healthy,
        status: healthy ? 'ok' : 'degraded',
        mqtt: Boolean(mqttConnected),
        ringApi: Boolean(ringApiConnected),
        locationsConnected,
        locationsTotal,
        uptimeSeconds: Math.floor(process.uptime()),
    }
}

export function createHealthServer(getState) {
    return http.createServer((req, res) => {
        if (req.method !== 'GET' || req.url !== '/healthz') {
            res.writeHead(404, { 'Content-Type': 'application/json' })
            res.end(JSON.stringify({ error: 'not_found' }))
            return
        }

        const payload = evaluateHealth(getState())
        res.writeHead(payload.healthy ? 200 : 503, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify(payload))
    })
}

export default new class HealthService {
    constructor() {
        this.server = null
    }

    start(port, getState) {
        if (!port || port <= 0 || this.server) {
            return Promise.resolve(null)
        }

        return new Promise((resolve, reject) => {
            const server = createHealthServer(getState)
            server.on('error', (err) => {
                debug(`Healthcheck server failed on 127.0.0.1:${port}: ${err.message}`)
                reject(err)
            })
            server.listen(port, '127.0.0.1', () => {
                this.server = server
                server.unref?.()
                debug(`Healthcheck endpoint listening on http://127.0.0.1:${port}/healthz`)
                resolve(server)
            })
        })
    }

    stop(timeoutMs = 1000) {
        if (!this.server) {
            return Promise.resolve()
        }
        const server = this.server
        this.server = null
        return new Promise((resolve) => {
            let settled = false
            const done = () => {
                if (settled) {
                    return
                }
                settled = true
                clearTimeout(timer)
                resolve()
            }
            const timer = setTimeout(done, timeoutMs)
            timer.unref?.()
            server.close(done)
            server.closeAllConnections?.()
        })
    }
}()
