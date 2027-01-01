import { lookup } from 'node:dns/promises'
import { styleText } from 'node:util'
import debugModule from './debug.js'
import config from './config.js'
import health from './health.js'
import mqtt from './mqtt.js'
import ring from './ring.js'
import state from './state.js'
import utils from './utils.js'

const debug = debugModule('ring-mqtt')

async function isRingReachable() {
    try {
        await lookup('oauth.ring.com')
        return true
    } catch {
        return false
    }
}

export default new class Main {
    constructor() {
        this.shuttingDown = false
    }

    async start() {
        const origWarn = console.warn
        console.warn = (message, ...rest) => {
            const text = String(message)
            const suppressed = [
                /^Retry\.\.\./,
                /PHONE_REGISTRATION_ERROR/,
                /Message dropped as it could not be decrypted:/,
            ]
            if (!suppressed.some((re) => re.test(text))) {
                origWarn(message, ...rest)
            }
        }

        await config.initOrExit()
        mqtt.registerListeners()
        ring.registerListeners()

        await health.start(config.data.health_port, () => ({
            mqttConnected: mqtt.connected,
            ...ring.getHealth(),
        }))

        await this.init()
    }

    async init() {
        if (!state.valid) {
            await state.init()
        }

        if (!state.data.ring_token) {
            debug(styleText('red', 'No refresh token found in state file or RING_TOKEN/RINGTOKEN env var.'))
            debug(styleText('red', 'Generate one interactively with: docker exec -it ringmqtt node init-ring-mqtt.js'))
            process.exit(1)
        }

        await this.waitForNetwork()
        await this.attemptRingConnection()
    }

    async waitForNetwork() {
        while (!this.shuttingDown && !(await isRingReachable())) {
            debug(styleText('yellow', 'Network cannot resolve oauth.ring.com, waiting 10 seconds to retry...'))
            await utils.sleep(10)
        }
    }

    async attemptRingConnection() {
        while (!this.shuttingDown && !(await ring.init(state))) {
            debug(styleText('red', 'Failed to connect to Ring API using saved token. Retrying in 60 seconds...'))
            debug(styleText('yellow', 'If the token was revoked, re-authenticate via: docker exec -it ringmqtt node init-ring-mqtt.js'))
            await utils.sleep(60)
            if (!this.shuttingDown) {
                await state.flushIfDirty()
                if (!state.dirty && !state.tokenDirty) {
                    await state.loadStateData()
                }
            }
        }
    }
}()
