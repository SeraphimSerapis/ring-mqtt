import { styleText } from 'node:util'
import debugModule from './debug.js'
import health from './health.js'
import main from './main.js'
import mqtt from './mqtt.js'
import ring from './ring.js'
import state from './state.js'
import utils from './utils.js'

const debug = debugModule('ring-mqtt')

export default new class ProcessHandlers {
    constructor() {
        this.initialized = false
        this.shuttingDown = false
    }

    init() {
        if (this.initialized) {
            return
        }
        this.initialized = true

        process.on('SIGINT', () => this.shutdown(0))
        process.on('SIGTERM', () => this.shutdown(0))

        process.on('uncaughtException', (err) => {
            debug(styleText('red', 'ERROR - Uncaught Exception'))
            debug(styleText('red', err.message))
            debug(err.stack)
            this.shutdown(2)
        })

        process.on('unhandledRejection', (err) => {
            const msg = err?.message || String(err)
            if (/token is not valid|Refresh-Tokens|error: access_denied/.test(msg)) {
                debug(styleText('yellow', msg))
            } else {
                debug(styleText('yellow', 'WARNING - Unhandled Promise Rejection'))
                debug(styleText('yellow', msg))
                if (err?.stack) {
                    debug(err.stack)
                }
            }
        })
    }

    async shutdown(exitCode = 0) {
        if (this.shuttingDown) {
            return
        }
        this.shuttingDown = true
        main.shuttingDown = true

        debug('The ring-mqtt process is shutting down...')
        await health.stop()

        if (ring.devices.length > 0) {
            debug('Setting all devices offline...')
            ring.devices.forEach((ringDevice) => {
                if (ringDevice.availabilityState === 'online') {
                    ringDevice.shutdown = true
                    ringDevice.offline()
                }
            })
            await utils.msleep(500)
        }

        ring.shutdown()
        await state.flushIfDirty()
        await mqtt.shutdown()

        debug(`Exit code: ${exitCode}`)
        process.exit(exitCode)
    }
}()
