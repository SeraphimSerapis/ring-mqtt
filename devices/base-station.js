import RingSocketDevice from './base-socket-device.js'

export default class BaseStation extends RingSocketDevice {
    constructor(deviceInfo) {
        super(deviceInfo, 'alarm', 'acStatus')
        this.deviceData.mdl = 'Alarm Base Station'
        this.deviceData.name = this.device.location.name + ' Base Station'
        this.volumeDetectTimer = null
        this.resolveVolumeDetectWait = null

        this.detectVolumeAccess()
    }

    waitVolumeProbe(ms = 1000) {
        return new Promise((resolve) => {
            this.resolveVolumeDetectWait = resolve
            this.volumeDetectTimer = setTimeout(() => {
                this.volumeDetectTimer = null
                this.resolveVolumeDetectWait = null
                resolve()
            }, ms)
            this.volumeDetectTimer.unref?.()
        })
    }

    async detectVolumeAccess() {
        let origVolume
        let volumeChanged = false
        try {
            origVolume = this.device.data.volume && !isNaN(this.device.data.volume) ? this.device.data.volume : 0
            const testVolume = origVolume === 1 ? 0.99 : origVolume + 0.01
            await this.device.setVolume(testVolume)
            volumeChanged = true
            if (this.shutdown) {
                await this.device.setVolume(origVolume).catch(() => {})
                return
            }
            await this.waitVolumeProbe(1000)
            if (this.shutdown) {
                await this.device.setVolume(origVolume).catch(() => {})
                return
            }
            if (this.device.data.volume === testVolume) {
                this.debug('Account has access to set volume on base station, enabling volume control')
                await this.device.setVolume(origVolume)
                volumeChanged = false
                if (this.shutdown) {
                    return
                }
                this.entity.volume = {
                    component: 'number',
                    category: 'config',
                    min: 0,
                    max: 100,
                    mode: 'slider',
                    icon: 'hass:volume-high',
                }
                if (this.entity.info?.published) {
                    await this.publishDiscovery()
                }
            } else {
                this.debug('Account does not have access to set volume on base station, disabling volume control')
            }
        } catch (err) {
            if (volumeChanged && origVolume !== undefined) {
                await this.device.setVolume(origVolume).catch(() => {})
            }
            this.debug(`Base station volume capability check skipped: ${err.message}`)
        }
    }

    stop() {
        if (this.volumeDetectTimer) {
            clearTimeout(this.volumeDetectTimer)
            this.volumeDetectTimer = null
        }
        if (this.resolveVolumeDetectWait) {
            const resolve = this.resolveVolumeDetectWait
            this.resolveVolumeDetectWait = null
            resolve()
        }
        super.stop()
    }

    publishState(data) {
        const isPublish = Boolean(data === undefined)

        if (this.entity.volume?.state_topic) {
            const currentVolume = this.device.data.volume && !isNaN(this.device.data.volume)
                ? Math.round(100 * this.device.data.volume)
                : 0
            this.mqttPublishIfChanged(this.entity.volume.state_topic, currentVolume.toString(), undefined, isPublish)

            if (isPublish) {
                this.mqttPublish(`homeassistant/light/${this.locationId}/${this.deviceId}_audio/config`, '', false)
            }
        }
        this.publishAttributes(isPublish)
    }

    processCommand(command, message) {
        const entityKey = command.split('/')[0]
        switch (command) {
            case 'volume/command':
                if (this.entity.hasOwnProperty(entityKey)) {
                    this.setVolumeLevel(message)
                }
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
}
