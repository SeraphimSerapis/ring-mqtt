import state from '../lib/state.js'
import utils from '../lib/utils.js'
import {
    resolveBypassDevices,
    resolveEventTimestamp,
    ringModeToMqttState,
    selectAlarmImpulse,
} from './alarm-helpers.js'
import RingSocketDevice from './base-socket-device.js'

export default class SecurityPanel extends RingSocketDevice {
    constructor(deviceInfo) {
        super(deviceInfo, 'alarm', 'alarmState')
        this.deviceData.mdl = 'Alarm Control Panel'
        this.deviceData.name = `${this.device.location.name} Alarm`

        this.bypassCapableDevices = deviceInfo.bypassCapableDevices || []
        this.commandSeq = 0
        this.cancelRetrySleep = null
        this.lastEventTs = {}

        this.data = {
            publishedState: this.ringModeToMqttState(),
            attributes: {
                alarmClearedBy: '',
                alarmClearedTime: '',
                entrySecondsLeft: 0,
                exitSecondsLeft: 0,
                lastArmedBy: 'Unknown',
                lastArmedTime: '',
                lastDisarmedBy: 'Unknown',
                lastDisarmedTime: '',
                targetState: this.ringModeToMqttState(this.device.data.mode),
            },
        }

        this.entity = {
            ...this.entity,
            alarm: {
                component: 'alarm_control_panel',
                attributes: true,
                isMainEntity: true,
            },
            siren: {
                component: 'switch',
                icon: 'mdi:alarm-light',
                name: 'Siren',
            },
            ...(utils.config().enable_panic
                ? {
                    police: {
                        component: 'switch',
                        name: 'Panic - Police',
                        icon: 'mdi:police-badge',
                    },
                    fire: {
                        component: 'switch',
                        name: 'Panic - Fire',
                        icon: 'mdi:fire',
                    },
                }
                : {}),
        }

        this.initAlarmAttributes()

        this.subscriptions.push(
            this.device.location.onDataUpdate.subscribe(async (message) => {
                if (!this.isOnline()) {
                    return
                }

                if (
                    message.datatype === 'DeviceInfoDocType' &&
                    message.body?.[0]?.general?.v2?.zid === this.deviceId &&
                    message.body[0].impulse?.v1?.[0] &&
                    message.body[0].impulse.v1.some((i) =>
                        i.impulseType.match('security-panel.mode-switched.') ||
                        i.impulseType.match('security-panel.exit-delay') ||
                        i.impulseType.match('security-panel.alarm-cleared')
                    )
                ) {
                    this.processAlarmMode(message)
                }

                if (
                    message.datatype === 'PassthruType' &&
                    message.body?.[0]?.zid === this.deviceId &&
                    message.body?.[0]?.type === 'security-panel.countdown' &&
                    message.body[0]?.data
                ) {
                    this.processCountdown(message.body[0].data)
                }
            })
        )
    }

    ringModeToMqttState(mode) {
        return ringModeToMqttState(this.device.data, mode)
    }

    async initAlarmAttributes() {
        try {
            const alarmEvents = await this.device.location.getHistory({ affectedId: this.deviceId })
            if (this.shutdown || !Array.isArray(alarmEvents)) {
                return
            }

            const armEvents = alarmEvents.filter((e) =>
                Array.isArray(e.body?.[0]?.impulse?.v1) &&
                e.body[0].impulse.v1.some((i) => i.impulseType.match(/security-panel\.mode-switched\.(?:some|all)/))
            )
            if (armEvents.length > 0) {
                await this.updateAlarmAttributes(armEvents[0], 'lastArmed')
            }

            const disarmEvents = alarmEvents.filter((e) =>
                Array.isArray(e.body?.[0]?.impulse?.v1) &&
                e.body[0].impulse.v1.some((i) => i.impulseType.match(/security-panel\.mode-switched\.none/))
            )
            if (disarmEvents.length > 0) {
                await this.updateAlarmAttributes(disarmEvents[0], 'lastDisarmed')
            }
        } catch (err) {
            this.debug(`Failed to initialize alarm history attributes: ${err.message}`)
        }
    }

    async updateAlarmAttributes(message, attrPrefix) {
        const { eventTs, isoTime } = resolveEventTimestamp(message)

        if (this.lastEventTs[attrPrefix] !== undefined && eventTs < this.lastEventTs[attrPrefix]) {
            return false
        }

        let initiatingUser = message.context?.initiatingEntityName
            ? message.context.initiatingEntityName
            : message.context?.initiatingEntityType || 'Unknown'

        if (message.context?.initiatingEntityType === 'user' && message.context?.initiatingEntityId) {
            try {
                const userInfo = await this.getUserInfo(message.context.initiatingEntityId)
                if (userInfo) {
                    initiatingUser = `${userInfo.firstName} ${userInfo.lastName}`
                } else {
                    throw new Error('Invalid user information was returned by API')
                }
            } catch (err) {
                this.debug(err.message)
                this.debug('Could not get user information from Ring API')
            }
        }

        if (this.shutdown) {
            return false
        }
        if (this.lastEventTs[attrPrefix] !== undefined && eventTs < this.lastEventTs[attrPrefix]) {
            return false
        }

        this.lastEventTs[attrPrefix] = eventTs
        this.data.attributes[`${attrPrefix}By`] = initiatingUser
        this.data.attributes[`${attrPrefix}Time`] = isoTime
        return true
    }

    async processAlarmMode(message) {
        const impulse = selectAlarmImpulse(message)
        if (!impulse) {
            return
        }
        switch (impulse.impulseType.split('.').pop()) {
            case 'some':
            case 'all':
            case 'exit-delay':
                this.data.attributes.targetState = this.ringModeToMqttState() === 'arming'
                    ? this.ringModeToMqttState(this.device.data.mode)
                    : this.ringModeToMqttState()
                await this.updateAlarmAttributes(message, 'lastArmed')
                break
            case 'alarm-cleared':
                this.data.attributes.targetState = this.ringModeToMqttState()
                await this.updateAlarmAttributes(message, 'alarmCleared')
                break
            case 'none':
                this.data.attributes.targetState = this.ringModeToMqttState()
                await this.updateAlarmAttributes(message, 'lastDisarmed')
                break
        }
        if (this.shutdown || !this.isOnline()) {
            return
        }
        this.publishAlarmState(true)
    }

    processCountdown(countdown) {
        if (countdown) {
            if (countdown.transition === 'exit') {
                this.data.attributes.entrySecondsLeft = 0
                this.data.attributes.exitSecondsLeft = countdown.timeLeft
            } else {
                this.data.attributes.entrySecondsLeft = countdown.timeLeft
                this.data.attributes.exitSecondsLeft = 0
            }

            if (this.data.publishedState !== this.data.attributes.targetState) {
                this.publishAlarmAttributes()
            }
        }
    }

    publishState(data) {
        const isPublish = Boolean(data === undefined)

        if (this.ringModeToMqttState().match(/pending|triggered/) || isPublish) {
            this.publishAlarmState(isPublish)
        }

        const sirenState = this.device.data.siren?.state === 'on' ? 'ON' : 'OFF'
        this.mqttPublishIfChanged(this.entity.siren.state_topic, sirenState, undefined, isPublish)

        if (utils.config().enable_panic) {
            const policeState = this.device.data.alarmInfo?.state?.match(/burglar|panic/) ? 'ON' : 'OFF'
            if (policeState === 'ON') {
                this.debug('Burglar alarm is triggered for ' + this.device.location.name)
            }
            this.mqttPublishIfChanged(this.entity.police.state_topic, policeState, undefined, isPublish)

            const fireState = this.device.data.alarmInfo?.state?.match(/co|fire/) ? 'ON' : 'OFF'
            if (fireState === 'ON') {
                this.debug('Fire alarm is triggered for ' + this.device.location.name)
            }
            this.mqttPublishIfChanged(this.entity.fire.state_topic, fireState, undefined, isPublish)
        }
    }

    publishAlarmState(force = false) {
        this.data.publishedState = this.ringModeToMqttState()
        this.mqttPublishIfChanged(this.entity.alarm.state_topic, this.data.publishedState, undefined, force)
        this.publishAlarmAttributes(force)
        this.publishAttributes(force)
    }

    publishAlarmAttributes(force = false) {
        if (!this.data.publishedState.match(/arming|pending/)) {
            this.data.attributes.entrySecondsLeft = 0
            this.data.attributes.exitSecondsLeft = 0
        }
        this.mqttPublishIfChanged(
            this.entity.alarm.json_attributes_topic,
            JSON.stringify(this.data.attributes),
            'attr',
            force
        )
    }

    processCommand(command, message) {
        const entityKey = command.split('/')[0]
        switch (command) {
            case 'alarm/command':
                this.setAlarmMode(message)
                break
            case 'siren/command':
                this.setSirenMode(message)
                break
            case 'police/command':
                if (this.entity.hasOwnProperty(entityKey)) {
                    this.setPoliceMode(message)
                }
                break
            case 'fire/command':
                if (this.entity.hasOwnProperty(entityKey)) {
                    this.setFireMode(message)
                }
                break
            default:
                this.debug(`Received message to unknown command topic: ${command}`)
        }
    }

    sleepCancellable(ms, seq) {
        return new Promise((resolve) => {
            if (this.shutdown || seq !== this.commandSeq) {
                resolve()
                return
            }
            let timer = null
            const cancel = () => {
                if (timer) {
                    clearTimeout(timer)
                    timer = null
                }
                if (this.cancelRetrySleep === cancel) {
                    this.cancelRetrySleep = null
                }
                resolve()
            }
            this.cancelRetrySleep = cancel
            timer = setTimeout(() => {
                timer = null
                if (this.cancelRetrySleep === cancel) {
                    this.cancelRetrySleep = null
                }
                resolve()
            }, ms)
            timer.unref?.()
        })
    }

    cancelPendingCommand() {
        this.commandSeq++
        if (this.cancelRetrySleep) {
            const cancel = this.cancelRetrySleep
            this.cancelRetrySleep = null
            cancel()
        }
    }

    stop() {
        this.cancelPendingCommand()
        super.stop()
    }

    async setAlarmMode(message) {
        if (this.shutdown) {
            return
        }
        this.cancelPendingCommand()
        const seq = this.commandSeq
        this.debug(`Received set alarm mode ${message} for location ${this.device.location.name} (${this.locationId})`)

        let retries = 5
        let setAlarmSuccess = false
        while (retries-- > 0 && !setAlarmSuccess && !this.shutdown && seq === this.commandSeq) {
            let bypassDevices = []

            if (message.toLowerCase() !== 'disarm') {
                bypassDevices = resolveBypassDevices(this.bypassCapableDevices, state.getAllSavedStates())

                if (bypassDevices.length > 0) {
                    this.debug(`The following sensors will be bypassed [Reason]: ${bypassDevices.map((d) => d.name).join(', ')}`)
                } else {
                    this.debug('No sensors will be bypassed')
                }
            }

            setAlarmSuccess = await this.trySetAlarmMode(message, bypassDevices.map((d) => d.id), seq)

            if (!setAlarmSuccess && retries > 0 && !this.shutdown && seq === this.commandSeq) {
                await this.sleepCancellable(10000, seq)
            }
        }

        if (seq !== this.commandSeq || this.shutdown) {
            this.debug(`Alarm mode command superseded or stopped: ${message}`)
            return
        }
        if (!setAlarmSuccess) {
            this.debug('Alarm could not enter proper arming mode after all retries...Giving up!')
        } else if (setAlarmSuccess === 'unknown') {
            this.debug('Unknown alarm arming mode requested.')
        }
    }

    async trySetAlarmMode(message, bypassDeviceIds, seq = this.commandSeq) {
        let alarmTargetMode
        this.debug(`Set alarm mode: ${message}`)
        switch (message.toLowerCase()) {
            case 'disarm':
                this.device.location.disarm().catch((err) => { this.debug(err) })
                alarmTargetMode = 'none'
                break
            case 'arm_home':
                this.device.location.armHome(bypassDeviceIds).catch((err) => { this.debug(err) })
                alarmTargetMode = 'some'
                break
            case 'arm_away':
                this.device.location.armAway(bypassDeviceIds).catch((err) => { this.debug(err) })
                alarmTargetMode = 'all'
                break
            default:
                this.debug('Cannot set alarm mode: Unknown')
                return 'unknown'
        }

        await this.sleepCancellable(1000, seq)
        if (this.shutdown || seq !== this.commandSeq) {
            return false
        }
        if (this.device.data.mode === alarmTargetMode) {
            this.debug(`Alarm for location ${this.device.location.name} successfully entered ${message} mode`)
            return true
        }
        this.debug(`Alarm for location ${this.device.location.name} failed to enter requested arm/disarm mode!`)
        return false
    }

    async setSirenMode(message) {
        switch (message.toLowerCase()) {
            case 'on':
                this.debug(`Activating siren for ${this.device.location.name}`)
                this.device.location.soundSiren().catch((err) => { this.debug(err) })
                break
            case 'off':
                this.debug(`Deactivating siren for ${this.device.location.name}`)
                this.device.location.silenceSiren().catch((err) => { this.debug(err) })
                break
            default:
                this.debug('Received invalid command for siren!')
        }
    }

    async setPoliceMode(message) {
        switch (message.toLowerCase()) {
            case 'on':
                this.debug(`Activating burglar alarm for ${this.device.location.name}`)
                this.device.location.triggerBurglarAlarm().catch((err) => { this.debug(err) })
                break
            case 'off':
                this.debug(`Deactivating burglar alarm for ${this.device.location.name}`)
                this.device.location.setAlarmMode('none').catch((err) => { this.debug(err) })
                break
            default:
                this.debug('Received invalid command for panic!')
        }
    }

    async setFireMode(message) {
        switch (message.toLowerCase()) {
            case 'on':
                this.debug(`Activating fire alarm for ${this.device.location.name}`)
                this.device.location.triggerFireAlarm().catch((err) => { this.debug(err) })
                break
            case 'off':
                this.debug(`Deactivating fire alarm for ${this.device.location.name}`)
                this.device.location.setAlarmMode('none').catch((err) => { this.debug(err) })
                break
            default:
                this.debug('Received invalid command for panic!')
        }
    }
}
