import { allAlarmStates } from '../lib/ring-client/index.js'

export function ringModeToMqttState(deviceData, mode, now = Date.now()) {
    if (!mode) {
        if (deviceData.mode?.match(/some|all/) && deviceData.transitionDelayEndTimestamp - now > 0) {
            return 'arming'
        } else if (allAlarmStates.includes(deviceData.alarmInfo?.state)) {
            return deviceData.alarmInfo.state === 'entry-delay' ? 'pending' : 'triggered'
        }
    }

    switch (mode ? mode : deviceData.mode) {
        case 'none':
            return 'disarmed'
        case 'some':
            return 'armed_home'
        case 'all':
            return 'armed_away'
        default:
            return 'unknown'
    }
}

export function resolveEventTimestamp(message, fallbackNow = Date.now()) {
    const rawTs = message?.context?.eventOccurredTsMs
    const validDate = typeof rawTs === 'number' && Number.isFinite(rawTs) ? new Date(rawTs) : null
    const eventTs = validDate && !Number.isNaN(validDate.getTime()) ? validDate.getTime() : fallbackNow
    return {
        eventTs,
        isoTime: new Date(eventTs).toISOString(),
    }
}

export function selectAlarmImpulse(message) {
    const impulses = message?.body?.[0]?.impulse?.v1
    if (!Array.isArray(impulses)) {
        return null
    }
    return impulses.find((i) => i.impulseType?.match(/some|all|none|exit-delay|alarm-cleared/)) || null
}

export function resolveBypassDevices(bypassCapableDevices, savedStates) {
    return bypassCapableDevices
        .filter((device) =>
            savedStates[device.id]?.bypass_mode === 'Always' ||
            (savedStates[device.id]?.bypass_mode === 'Faulted' && device.data.faulted)
        )
        .map((d) => ({ name: `${d.name} [${savedStates[d.id].bypass_mode}]`, id: d.id }))
}
