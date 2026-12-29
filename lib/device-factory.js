import BaseStation from '../devices/base-station.js'
import BinarySensor from '../devices/binary-sensor.js'
import Keypad from '../devices/keypad.js'
import RangeExtender from '../devices/range-extender.js'
import SecurityPanel from '../devices/security-panel.js'
import { RingDeviceType } from './ring-client/index.js'

export const ignoredDeviceTypes = new Set([
    'access-code',
    'access-code.vault',
    'adapter.sidewalk',
    'adapter.zigbee',
    'adapter.zwave',
    'adapter.shadow',
    'adapter.ringnet',
    'thermostat-operating-status',
])

export function createRingDevice(device, allDevices) {
    const deviceInfo = { device }

    switch (device.deviceType) {
        case RingDeviceType.ContactSensor:
        case RingDeviceType.MotionSensor:
        case RingDeviceType.GlassbreakSensor:
            deviceInfo.securityPanel = allDevices.find((d) => d.deviceType === RingDeviceType.SecurityPanel)
            return new BinarySensor(deviceInfo)
        case RingDeviceType.SecurityPanel:
            if (device.data.supportedAlarmTypes?.includes('burglar-alarm')) {
                deviceInfo.bypassCapableDevices = allDevices.filter((d) =>
                    d.deviceType === RingDeviceType.ContactSensor ||
                    d.deviceType === RingDeviceType.MotionSensor ||
                    d.deviceType === RingDeviceType.GlassbreakSensor
                )
                return new SecurityPanel(deviceInfo)
            }
            return 'ignore'
        case RingDeviceType.Keypad:
            return new Keypad(deviceInfo)
        case RingDeviceType.BaseStation:
        case RingDeviceType.BaseStationPro:
            return new BaseStation(deviceInfo)
        case RingDeviceType.RangeExtender:
            return new RangeExtender(deviceInfo)
        default:
            if (ignoredDeviceTypes.has(device.deviceType)) {
                return 'ignore'
            }
            return 'not-supported'
    }
}
