import RingSocketDevice from './base-socket-device.js'

export default class Keypad extends RingSocketDevice {
    constructor(deviceInfo) {
        super(deviceInfo, 'alarm')
        this.deviceData.mdl = 'Security Keypad'

        this.data = {
            motion: {
                state: 'OFF',
                publishedState: null,
                timeout: null,
            },
        }

        this.entity = {
            ...this.entity,
            volume: {
                component: 'number',
                category: 'config',
                min: 0,
                max: 100,
                mode: 'slider',
                icon: 'hass:volume-high',
            },
            motion: {
                component: 'binary_sensor',
                device_class: 'motion',
                attributes: true,
            },
            chirps: {
                component: 'switch',
                category: 'config',
                icon: 'mdi:bird',
            },
        }

        this.subscriptions.push(
            this.device.location.onDataUpdate.subscribe((message) => {
                if (
                    this.isOnline() &&
                    message.datatype === 'DeviceInfoDocType' &&
                    message.body?.[0]?.general?.v2?.zid === this.deviceId &&
                    message.body[0].impulse?.v1?.[0]?.impulseType === 'keypad.motion'
                ) {
                    this.debug('Received a keypad motion event')
                    this.processMotion()
                }
            })
        )
    }

    publishState(data) {
        const isPublish = Boolean(data === undefined)
        if (isPublish) {
            this.mqttPublish(`homeassistant/light/${this.locationId}/${this.deviceId}_audio/config`, '', false)
        }
        const currentVolume = this.device.data.volume && !isNaN(this.device.data.volume)
            ? Math.round(100 * this.device.data.volume)
            : 0
        this.mqttPublishIfChanged(this.entity.volume.state_topic, currentVolume.toString(), undefined, isPublish)
        this.mqttPublishIfChanged(
            this.entity.chirps.state_topic,
            this.device.data?.chirps === 'enabled' ? 'ON' : 'OFF',
            undefined,
            isPublish
        )
        this.publishMotionState(isPublish)
        this.publishAttributes(isPublish)
    }

    publishMotionState(isPublish) {
        if (this.data.motion.state !== this.data.motion.publishedState || isPublish) {
            this.mqttPublish(this.entity.motion.state_topic, this.data.motion.state)
            this.data.motion.publishedState = this.data.motion.state
        }
    }

    processMotion() {
        if (this.data.motion.timeout) {
            clearTimeout(this.data.motion.timeout)
            this.data.motion.timeout = null
        }
        this.data.motion.state = 'ON'
        this.publishMotionState()
        this.data.motion.timeout = setTimeout(() => {
            this.data.motion.state = 'OFF'
            this.publishMotionState()
            this.data.motion.timeout = null
        }, 20000)
        this.data.motion.timeout.unref?.()
    }

    processCommand(command, message) {
        switch (command) {
            case 'volume/command':
                this.setVolumeLevel(message)
                break
            case 'chirps/command':
                this.setChirpsState(message)
                break
            default:
                this.debug(`Received message to unknown command topic: ${command}`)
        }
    }

    setVolumeLevel(message) {
        const trimmed = typeof message === 'string' ? message.trim() : String(message ?? '').trim()
        const volume = trimmed === '' ? Number.NaN : Number(trimmed)
        this.debug(`Received set volume level to ${message}%`)
        if (!Number.isFinite(volume)) {
            this.debug('Volume command received but value is not a number')
        } else if (!(volume >= 0 && volume <= 100)) {
            this.debug('Volume command received but out of range (0-100)')
        } else if (!this.device.supportsVolume) {
            this.debug('Volume control is not supported for this device')
        } else {
            this.device.setVolume(volume / 100)?.catch((err) => { this.debug(err) })
        }
    }

    setChirpsState(message) {
        this.debug(`Received set chirps state ${message}`)
        const command = typeof message === 'string' ? message.trim().toLowerCase() : ''
        switch (command) {
            case 'on':
            case 'off':
                this.device.setInfo({ device: { v1: { chirps: command === 'on' ? 'enabled' : 'disabled' } } })
                    ?.catch((err) => { this.debug(err) })
                break
            default:
                this.debug('Received invalid command for chirps switch!')
        }
    }

    stop() {
        if (this.data.motion.timeout) {
            clearTimeout(this.data.motion.timeout)
            this.data.motion.timeout = null
        }
        super.stop()
    }
}
