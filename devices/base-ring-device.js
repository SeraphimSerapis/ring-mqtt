import { styleText } from 'node:util'
import state from '../lib/state.js'
import utils from '../lib/utils.js'
import { buildDiscoveryPayload } from './ha-discovery.js'

// Base class with functions common to all Ring Alarm devices
export default class RingDevice {
    constructor(deviceInfo, category, primaryAttribute) {
        this.device = deviceInfo.device
        this.deviceId = deviceInfo.device.id
        this.locationId = deviceInfo.device.location.locationId
        this.availabilityState = 'unpublished'
        this.entity = {}
        this.shutdown = false
        this.attributeTimer = null
        this.subscriptions = []
        this.eventListeners = []

        this.isOnline = () => this.availabilityState === 'online'

        this.debug = (message, debugType) => {
            utils.debug(
                debugType === 'disc' ? message : styleText('green', `[${this.deviceData.name}] `) + message,
                debugType || 'mqtt'
            )
        }

        this.deviceTopic = `${utils.config().ring_topic}/${this.locationId}/${category}/${this.deviceId}`
        this.availabilityTopic = `${this.deviceTopic}/status`

        if (primaryAttribute !== 'disable') {
            this.initAttributeEntities(primaryAttribute)
            this.schedulePublishAttributes()
        }
    }

    async publishDiscovery() {
        if (this.shutdown) {
            return
        }
        const debugMsg = this.availabilityState === 'unpublished' ? 'Publishing new ' : 'Republishing existing '
        this.debug(debugMsg + 'device id: ' + this.deviceId, 'disc')
        const disarmCode = utils.config().disarm_code

        Object.keys(this.entity).forEach((entityKey) => {
            const entity = this.entity[entityKey]
            const { configTopic, discoveryMessage } = buildDiscoveryPayload({
                entity,
                entityKey,
                deviceId: this.deviceId,
                locationId: this.locationId,
                deviceTopic: this.deviceTopic,
                availabilityTopic: this.availabilityTopic,
                deviceData: this.deviceData,
                disarmCode,
            })

            this.debug(`HASS config topic: ${configTopic}`, 'disc')
            this.debug(discoveryMessage, 'disc')
            this.mqttPublish(configTopic, JSON.stringify(discoveryMessage), false)

            if (!this.entity[entityKey].hasOwnProperty('published')) {
                this.entity[entityKey].published = true
                Object.keys(discoveryMessage)
                    .filter((property) => property.match('topic'))
                    .forEach((topic) => {
                        this.entity[entityKey][topic] = discoveryMessage[topic]
                        if (topic.match('command_topic')) {
                            const commandTopic = discoveryMessage[topic]
                            utils.event.emit('mqtt_subscribe', commandTopic)
                            const handler = (command, message) => {
                                if (this.shutdown) {
                                    return
                                }
                                if (message) {
                                    this.processCommand(command, message)
                                } else {
                                    this.debug(`Received invalid or null value to command topic ${command}`)
                                }
                            }
                            this.eventListeners.push({ topic: commandTopic, handler })
                            utils.event.on(commandTopic, handler)
                        }
                    })
            }
        })
    }

    schedulePublishAttributes() {
        if (this.shutdown) {
            return
        }
        const delayMs = (this.availabilityState === 'offline' ? 60 : 300) * 1000
        this.attributeTimer = setTimeout(() => {
            this.attributeTimer = null
            if (this.shutdown) {
                return
            }
            if (this.availabilityState === 'online') {
                this.publishAttributes()
            }
            this.schedulePublishAttributes()
        }, delayMs)
        this.attributeTimer.unref?.()
    }

    publishAttributeEntities(attributes) {
        Object.keys(this.entity).forEach((entityKey) => {
            if (this.entity[entityKey].hasOwnProperty('attributes') && this.entity[entityKey].attributes !== true) {
                const entityAttributes = Object.keys(attributes)
                    .filter((key) => key.match(this.entity[entityKey].attributes.toLowerCase()))
                    .reduce((filteredAttributes, key) => {
                        filteredAttributes[key] = attributes[key]
                        return filteredAttributes
                    }, {})
                if (Object.keys(entityAttributes).length > 0) {
                    this.mqttPublish(this.entity[entityKey].json_attributes_topic, JSON.stringify(entityAttributes), 'attr')
                }
            }
        })
    }

    mqttPublish(topic, message, debugType, maskedMessage) {
        if (debugType !== false) {
            this.debug(
                styleText('blue', `${topic} `) + styleText('cyan', `${maskedMessage ? maskedMessage : message}`),
                debugType
            )
        }
        utils.event.emit('mqtt_publish', topic, message)
    }

    getSavedState() {
        return state.getDeviceSavedState(this.deviceId)
    }

    setSavedState(stateData) {
        state.setDeviceSavedState(this.deviceId, stateData)
    }

    async getUserInfo(userId) {
        const response = await this.device.location.restClient.request({
            url: `https://app.ring.com/api/v1/rs/users/summaries?locationId=${this.locationId}`,
            method: 'POST',
            json: [userId],
        })
        return Array.isArray(response) && response.length > 0 ? response[0] : false
    }

    async online() {
        if (this.shutdown) {
            return
        }
        const debugType = this.availabilityState === 'online' ? false : 'mqtt'
        this.availabilityState = 'online'
        this.mqttPublish(this.availabilityTopic, this.availabilityState, debugType)
        await utils.sleep(2)
        if (this.shutdown) {
            return
        }
    }

    offline() {
        const debugType = this.availabilityState === 'offline' ? false : 'mqtt'
        this.availabilityState = 'offline'
        this.mqttPublish(this.availabilityTopic, this.availabilityState, debugType)
    }

    stop() {
        this.shutdown = true
        if (this.attributeTimer) {
            clearTimeout(this.attributeTimer)
            this.attributeTimer = null
        }
        this.subscriptions.forEach((sub) => sub.unsubscribe())
        this.subscriptions.length = 0
        this.eventListeners.forEach(({ topic, handler }) => {
            utils.event.off(topic, handler)
        })
        this.eventListeners.length = 0
    }
}
