// Derived from ring-client-api (MIT License, Copyright (c) 2022 Dusty Greif)
// Trimmed to Ring Alarm device types and constants.

export const RingDeviceType = {
    BaseStation: 'hub.redsky',
    BaseStationPro: 'hub.kili',
    Keypad: 'security-keypad',
    SecurityPanel: 'security-panel',
    ContactSensor: 'sensor.contact',
    MotionSensor: 'sensor.motion',
    GlassbreakSensor: 'sensor.glassbreak',
    RangeExtender: 'range-extender.zwave',
    ZWaveExtender: 'range-extender.zwave',
    ZigbeeAdapter: 'adapter.zigbee',
    ZWaveAdapter: 'adapter.zwave',
    RingNetAdapter: 'adapter.ringnet',
    AccessCodeVault: 'access-code.vault',
    AccessCode: 'access-code',
}

export const allAlarmStates = [
    'burglar-alarm',
    'entry-delay',
    'fire-alarm',
    'co-alarm',
    'panic',
    'user-verified-burglar-alarm',
    'user-verified-co-or-fire-alarm',
    'burglar-accelerated-alarm',
    'fire-accelerated-alarm',
]

export const deviceTypesWithVolume = [
    RingDeviceType.BaseStation,
    RingDeviceType.BaseStationPro,
    RingDeviceType.Keypad,
]

export const DispatchSignalType = {
    Burglar: 'user-verified-burglar-xa',
    Fire: 'user-verified-fire-xa',
}

export function isWebSocketSupportedAsset(asset) {
    return typeof asset?.kind === 'string' && (asset.kind.startsWith('base_station') || asset.kind.startsWith('beams_bridge'))
}
