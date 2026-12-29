import fs from 'node:fs'
import { readFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { styleText } from 'node:util'
import debugModule from './debug.js'

const debug = debugModule('ring-mqtt')
const repoRoot = dirname(fileURLToPath(new URL('.', import.meta.url)))

function parseBoolean(value, fallback) {
    if (typeof value === 'boolean') {
        return value
    }
    if (typeof value === 'string') {
        const normalized = value.trim().toLowerCase()
        if (['true', '1', 'yes', 'on'].includes(normalized)) {
            return true
        }
        if (['false', '0', 'no', 'off'].includes(normalized)) {
            return false
        }
    }
    return fallback
}

function parseLocationIds(value) {
    if (Array.isArray(value)) {
        return value.map((v) => String(v).trim()).filter(Boolean)
    }
    if (typeof value === 'string') {
        return value.split(',').map((v) => v.trim()).filter(Boolean)
    }
    return []
}

function resolveDataDir(env = process.env) {
    if (env.RING_DATA_DIR) {
        return env.RING_DATA_DIR
    }
    const runmode = env.RUNMODE || 'standard'
    return runmode === 'docker' ? '/data' : repoRoot
}

export function maskMqttUrl(urlString) {
    const mqttURL = new URL(urlString)
    const port = mqttURL.port || (mqttURL.protocol === 'mqtts:' ? '8883' : '1883')
    const auth = mqttURL.username ? `${mqttURL.username}:********@` : ''
    return `${mqttURL.protocol}//${auth}${mqttURL.hostname}:${port}`
}

function parsePort(raw, name, { allowZero = false } = {}) {
    const str = String(raw).trim()
    if (!/^\d+$/.test(str)) {
        throw new Error(`Invalid ${name}: "${raw}" (must be an integer port).`)
    }
    const port = Number(str)
    const min = allowZero ? 0 : 1
    if (port < min || port > 65535) {
        throw new Error(`Invalid ${name}: ${port} (must be between ${min} and 65535).`)
    }
    return port
}

function resolveMqttUrl(fileUrl, env) {
    if (env.MQTT_URL && env.MQTT_URL.trim()) {
        return env.MQTT_URL.trim()
    }

    const host = env.MQTT_HOST ?? env.MQTTHOST
    const port = env.MQTT_PORT ?? env.MQTTPORT
    const protocol = env.MQTT_PROTOCOL
    const user = env.MQTT_USER ?? env.MQTTUSER
    const pass = env.MQTT_PASSWORD ?? env.MQTTPASSWORD

    const hasComponentEnv = [host, port, protocol, user, pass].some((v) => v !== undefined && v !== '')

    if (!hasComponentEnv) {
        return fileUrl || ''
    }

    let url
    if (fileUrl) {
        try {
            url = new URL(fileUrl)
        } catch {
            url = new URL('mqtt://localhost:1883')
        }
    } else {
        url = new URL('mqtt://localhost:1883')
    }

    if (protocol) {
        url.protocol = protocol.endsWith(':') ? protocol : `${protocol}:`
    }
    if (host) {
        url.hostname = host.trim()
    }
    if (port !== undefined && String(port).trim() !== '') {
        url.port = String(parsePort(port, 'MQTT_PORT'))
    } else if (!url.port) {
        url.port = url.protocol === 'mqtts:' ? '8883' : '1883'
    }
    if (user !== undefined) {
        url.username = user
    }
    if (pass !== undefined) {
        url.password = pass
    }

    return url.href
}

export async function loadConfig(env = process.env, options = {}) {
    const runmode = env.RUNMODE || 'standard'
    const dataDir = options.dataDir || resolveDataDir(env)
    const configFile = options.configFile || (
        runmode === 'standard' && env.RINGMQTT_CONFIG
            ? join(dataDir, env.RINGMQTT_CONFIG)
            : join(dataDir, 'config.json')
    )

    let fileData = {}
    let loadedFromFile = false
    if (fs.existsSync(configFile)) {
        loadedFromFile = true
        const raw = await readFile(configFile, 'utf8')
        const parsed = JSON.parse(raw)
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
            throw new Error(`Configuration file ${configFile} must contain a JSON object.`)
        }
        fileData = parsed
    }

    const mqttUrl = resolveMqttUrl(fileData.mqtt_url, env)
    if (!mqttUrl) {
        throw new Error(`No MQTT configuration found. Set MQTT_URL or MQTT_HOST/MQTTHOST, or provide ${configFile}.`)
    }

    // Validate URL syntax upfront
    const parsedUrl = new URL(mqttUrl)
    if (!parsedUrl.hostname) {
        throw new Error('MQTT URL is missing a hostname.')
    }

    const healthPortRaw = env.HEALTH_PORT ?? fileData.health_port
    const healthPort = healthPortRaw !== undefined && String(healthPortRaw).trim() !== ''
        ? parsePort(healthPortRaw, 'HEALTH_PORT', { allowZero: true })
        : 8080

    const data = {
        mqtt_url: mqttUrl,
        mqtt_options: env.MQTT_OPTIONS ?? fileData.mqtt_options ?? '',
        ring_topic: env.RING_TOPIC ?? fileData.ring_topic ?? 'ring',
        hass_topic: env.HASS_TOPIC ?? fileData.hass_topic ?? 'homeassistant/status',
        disarm_code: env.DISARM_CODE ?? fileData.disarm_code ?? '',
        enable_panic: parseBoolean(env.ENABLE_PANIC, parseBoolean(fileData.enable_panic, false)),
        location_ids: env.LOCATION_IDS !== undefined
            ? parseLocationIds(env.LOCATION_IDS)
            : parseLocationIds(fileData.location_ids),
        health_port: healthPort,
    }

    const envRingToken = (env.RING_TOKEN ?? env.RINGTOKEN ?? '').trim()

    return {
        runmode,
        dataDir,
        configFile,
        loadedFromFile,
        data,
        envRingToken,
    }
}

export default new class Config {
    constructor() {
        this.data = {}
        this.dataDir = resolveDataDir()
        this.file = ''
        this.envRingToken = ''
        this.loaded = false
    }

    async init(env = process.env) {
        const result = await loadConfig(env)
        this.data = result.data
        this.dataDir = result.dataDir
        this.file = result.configFile
        this.envRingToken = result.envRingToken
        this.loaded = true

        debug(`Detected runmode: ${result.runmode}`)
        if (result.loadedFromFile) {
            debug(`Configuration file: ${result.configFile}`)
        } else {
            debug('Configuration loaded from environment variables (no config.json present)')
        }
        debug(`MQTT URL: ${maskMqttUrl(this.data.mqtt_url)}`)
        return this.data
    }

    async initOrExit(env = process.env) {
        try {
            return await this.init(env)
        } catch (err) {
            debug(styleText('red', err.message))
            process.exit(1)
        }
    }
}()
