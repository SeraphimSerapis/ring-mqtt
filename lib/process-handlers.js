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

        utils.event.on('fatal_error', (err) => {
            debug(styleText('red', `Fatal error: ${err?.message || err}`))
            this.shutdown(1)
        })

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
        ring.shuttingDown = true

        debug('The ring-mqtt process is shutting down...')
        try {
            if (ring.devices.length > 0) {
                ring.devices.forEach((ringDevice) => {
                    ringDevice.shutdown = true
                })
            }

            try {
                await health.stop()
            } catch (err) {
                debug(`Error stopping health endpoint: ${err?.message || err}`)
            }

            if (ring.devices.length > 0) {
                debug('Setting all devices offline...')
                let publishedOffline = false
                ring.devices.forEach((ringDevice) => {
                    if (ringDevice.availabilityState === 'online') {
                        ringDevice.offline()
                        publishedOffline = true
                    }
                })
                if (publishedOffline) {
                    await utils.msleep(500)
                }
            }

            try {
                ring.shutdown()
            } catch (err) {
                debug(`Error during Ring shutdown: ${err?.message || err}`)
            }

            try {
                await state.flushIfDirty()
            } catch (err) {
                debug(`Error flushing state file during shutdown: ${err?.message || err}`)
            }

            try {
                await mqtt.shutdown()
            } catch (err) {
                debug(`Error during MQTT shutdown: ${err?.message || err}`)
            }
        } finally {
            debug(`Exit code: ${exitCode}`)
            process.exit(exitCode)
        }
    }
}()
