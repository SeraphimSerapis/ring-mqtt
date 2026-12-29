// Pure Home Assistant MQTT discovery config payload builder.

export function buildDiscoveryPayload({ entity, entityKey, deviceId, locationId, deviceTopic, availabilityTopic, deviceData, disarmCode }) {
    const entityTopic = `${deviceTopic}/${entityKey}`
    const entityStateTopic = Object.hasOwn(entity, 'parent_state_topic')
        ? `${deviceTopic}/${entity.parent_state_topic}`
        : `${entityTopic}/state`

    const discoveryMessage = {
        ...(Object.hasOwn(entity, 'isMainEntity') || Object.hasOwn(entity, 'name')
            ? { name: Object.hasOwn(entity, 'name') ? entity.name : '' }
            : { name: `${entityKey.replace(/_/g, ' ').replace(/(^\w{1})|(\s+\w{1})/g, (letter) => letter.toUpperCase())}` }),
        ...(Object.hasOwn(entity, 'isMainEntity') || Object.hasOwn(entity, 'unique_id')
            ? { unique_id: Object.hasOwn(entity, 'unique_id') ? entity.unique_id : `${deviceId}` }
            : { unique_id: `${deviceId}_${entityKey}` }),
        state_topic: entityStateTopic,
        ...(entity.component.match(/^(switch|number|alarm_control_panel|select)$/)
            ? { command_topic: `${entityTopic}/command` }
            : {}),
        ...(Object.hasOwn(entity, 'device_class') ? { device_class: entity.device_class } : {}),
        ...(Object.hasOwn(entity, 'unit_of_measurement') ? { unit_of_measurement: entity.unit_of_measurement } : {}),
        ...(Object.hasOwn(entity, 'state_class') ? { state_class: entity.state_class } : {}),
        ...(Object.hasOwn(entity, 'value_template') ? { value_template: entity.value_template } : {}),
        ...(Object.hasOwn(entity, 'min') ? { min: entity.min } : {}),
        ...(Object.hasOwn(entity, 'max') ? { max: entity.max } : {}),
        ...(Object.hasOwn(entity, 'mode') ? { mode: entity.mode } : {}),
        ...(Object.hasOwn(entity, 'category') ? { entity_category: entity.category } : {}),
        ...(Object.hasOwn(entity, 'attributes')
            ? { json_attributes_topic: `${entityTopic}/attributes` }
            : entityKey === 'info'
                ? { json_attributes_topic: `${entityStateTopic}` }
                : {}),
        ...(Object.hasOwn(entity, 'icon')
            ? { icon: entity.icon }
            : entityKey === 'info'
                ? { icon: 'mdi:information-outline' }
                : {}),
        ...(entity.component === 'alarm_control_panel'
            ? {
                supported_features: ['arm_home', 'arm_away'],
                code_arm_required: false,
                code_disarm_required: Boolean(disarmCode),
                ...(disarmCode ? { code: disarmCode.toString() } : {}),
            }
            : {}),
        ...(entity.component === 'select' ? { options: entity.options } : {}),
        availability_topic: availabilityTopic,
        payload_available: 'online',
        payload_not_available: 'offline',
        device: deviceData,
    }

    const configTopic = `homeassistant/${entity.component}/${locationId}/${deviceId}_${entityKey}/config`
    return { configTopic, discoveryMessage }
}
