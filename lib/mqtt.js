import fs from 'node:fs'
import { styleText } from 'node:util'
import debugModule from './debug.js'
import * as mqttApi from './mqtt-client/index.js'
import utils from './utils.js'

const debug = debugModule('ring-mqtt')
const certOptionKeys = new Set(['key', 'cert', 'ca', 'pfx'])
const forbiddenOptionKeys = new Set(['__proto__', 'constructor', 'prototype'])

export function parseMqttOptions(rawOptions, readFileSyncImpl = fs.readFileSync) {
    if (typeof rawOptions !== 'string' || !rawOptions.trim()) {
        return {}
    }

    const parsed = Object.create(null)
    const tokens = rawOptions.split(',').map((t) => t.trim()).filter(Boolean)

    for (let i = 0; i < tokens.length; i++) {
        const token = tokens[i]
        if (!token.startsWith('--')) {
            continue
        }
        const stripped = token.slice(2)
        let key
        let value
        const eqIdx = stripped.indexOf('=')
        if (eqIdx !== -1) {
            key = stripped.slice(0, eqIdx).trim()
            value = stripped.slice(eqIdx + 1).trim()
        } else if (i + 1 < tokens.length && !tokens[i + 1].startsWith('--')) {
            key = stripped.trim()
            value = tokens[++i]
        } else {
            key = stripped.trim()
            value = true
        }

        if (!key || forbiddenOptionKeys.has(key)) {
            continue
        }

        if (certOptionKeys.has(key) && typeof value === 'string') {
            parsed[key] = readFileSyncImpl(value)
        } else if (value === 'true') {
            parsed[key] = true
        } else if (value === 'false') {
            parsed[key] = false
        } else {
            parsed[key] = value
        }
    }

    return { ...parsed }
}

export default new class Mqtt {
    constructor() {
        this.client = null
        this.connected = false
        this.listenersRegistered = false
    }

    registerListeners() {
        if (this.listenersRegistered) {
            return
        }
        this.listenersRegistered = true

        utils.event.on('ring_api_state', (apiState) => {
            if (!this.client && apiState === 'connected') {
                this.init()
            }
        })

        utils.event.on('mqtt_publish', (topic, message) => {
            if (!this.client) {
                return
            }
            this.client.publish(topic, typeof message === 'number' ? message.toString() : message, { qos: 1 })
        })

        utils.event.on('mqtt_subscribe', (topic) => {
            if (!this.client) {
                return
            }
            this.client.subscribe(topic)
        })
    }

    init() {
        try {
            let mqttOptions = {}
            if (utils.config().mqtt_options) {
                try {
                    mqttOptions = parseMqttOptions(utils.config().mqtt_options)
                } catch (err) {
                    debug(err)
                    debug(styleText('yellow', 'Could not parse MQTT advanced options, continuing with default settings'))
                }
            }

            debug('Attempting connection to MQTT broker...')
            this.client = mqttApi.connect(utils.config().mqtt_url, mqttOptions)
            this.start()

            this.client.subscribe(utils.config().hass_topic)
            this.client.subscribe('hass/status')
            this.client.subscribe('hassio/status')
        } catch (error) {
            debug(error)
            debug(styleText('red', 'Could not authenticate to MQTT broker. Please check the broker and configuration settings.'))
            if (utils.event.listenerCount('fatal_error') > 0) {
                utils.event.emit('fatal_error', error)
            } else {
                process.exit(1)
            }
        }
    }

    start() {
        this.client.on('connect', () => {
            if (!this.connected) {
                this.connected = true
                utils.event.emit('mqtt_state', 'connected')
            }
        })

        this.client.on('reconnect', () => {
            if (this.connected) {
                debug('Connection to MQTT broker lost. Attempting to reconnect...')
            } else {
                debug('Attempting to reconnect to MQTT broker...')
            }
            this.connected = false
            utils.event.emit('mqtt_state', 'disconnected')
        })

        this.client.on('close', () => {
            if (this.connected) {
                this.connected = false
                utils.event.emit('mqtt_state', 'disconnected')
            }
        })

        this.client.on('error', (error) => {
            debug('Unable to connect to MQTT broker', error.message)
            if (!this.client?.connected) {
                this.connected = false
                utils.event.emit('mqtt_state', 'disconnected')
            }
        })

        this.client.on('subscribeError', (error) => {
            debug('MQTT broker rejected subscription:', error.message)
        })

        this.client.on('message', (topic, message) => {
            const payload = message.toString()
            try {
                if (topic === utils.config().hass_topic || topic === 'hass/status' || topic === 'hassio/status') {
                    utils.event.emit('ha_status', topic, payload)
                } else {
                    utils.event.emit(topic, topic.split('/').slice(-2).join('/'), payload)
                }
            } catch (err) {
                debug('Error handling MQTT message on topic', topic, err)
            }
        })
    }

    async shutdown() {
        if (!this.client) {
            return
        }
        const client = this.client
        this.connected = false
        try {
            await Promise.race([
                client.endAsync(),
                utils.msleep(2000),
            ])
        } catch {
            // ignore disconnect errors during shutdown
        } finally {
            this.client = null
        }
    }
}()
