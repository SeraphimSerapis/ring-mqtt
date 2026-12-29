import { createHash, randomBytes } from 'node:crypto'
import fs from 'node:fs'
import { readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { isDeepStrictEqual, styleText } from 'node:util'
import debugModule from './debug.js'
import writeFileAtomic from './atomic-write.js'
import config from './config.js'

const debug = debugModule('ring-mqtt')

export default new class State {
    constructor() {
        this.valid = false
        this.writeTimer = null
        this.file = ''
        this.data = {
            ring_token: '',
            systemId: '',
            devices: {},
        }
    }

    async init(stateFilePath) {
        this.file = stateFilePath || join(config.dataDir, 'ring-state.json')
        await this.loadStateData()

        // Strip legacy push_credentials from older ring-mqtt versions
        if (this.data.hasOwnProperty('push_credentials')) {
            delete this.data.push_credentials
            await this.flushStateFile()
        }

        // Bootstrap token from env var only if ring-state.json has no saved token yet
        if (!this.data.ring_token && config.envRingToken) {
            debug('Bootstrapping Ring refresh token from environment variable')
            this.data.ring_token = config.envRingToken
            await this.flushStateFile()
        }
    }

    async loadStateData() {
        if (fs.existsSync(this.file)) {
            debug(`Reading latest data from state file: ${this.file}`)
            try {
                this.data = JSON.parse(await readFile(this.file, 'utf8'))
                this.valid = true
                if (!this.data.systemId) {
                    this.data.systemId = createHash('sha256').update(randomBytes(32)).digest('hex')
                }
                if (!this.data.devices || Array.isArray(this.data.devices)) {
                    this.data.devices = {}
                }
            } catch (err) {
                debug(err.message)
                debug(styleText('red', 'Saved state file exists but could not be parsed!'))
                this.initStateData()
            }
        } else {
            this.initStateData()
        }
    }

    initStateData() {
        this.data = {
            ring_token: '',
            systemId: createHash('sha256').update(randomBytes(32)).digest('hex'),
            devices: {},
        }
        this.valid = true
        debug(styleText('yellow', `State file ${this.file} not found. Initializing new state.`))
    }

    saveStateFile() {
        if (this.writeTimer) {
            return
        }
        this.writeTimer = setTimeout(async () => {
            this.writeTimer = null
            await this.flushStateFile()
        }, 1000)
        this.writeTimer.unref?.()
    }

    async flushIfDirty() {
        if (!this.writeTimer) {
            return
        }
        await this.flushStateFile()
    }

    async flushStateFile() {
        if (this.writeTimer) {
            clearTimeout(this.writeTimer)
            this.writeTimer = null
        }
        try {
            await writeFileAtomic(this.file, JSON.stringify(this.data), { mode: 0o600 })
            debug(`Successfully saved updated state file: ${this.file}`)
        } catch (err) {
            debug(styleText('red', `Failed to save updated state file: ${this.file}`))
            debug(err.message)
        }
    }

    updateToken(newRefreshToken) {
        if (this.data.ring_token === newRefreshToken) {
            return
        }
        debug('Saving updated refresh token to state file')
        this.data.ring_token = newRefreshToken
        this.saveStateFile()
    }

    setDeviceSavedState(deviceId, stateData) {
        if (isDeepStrictEqual(this.data.devices[deviceId], stateData)) {
            return
        }
        this.data.devices[deviceId] = stateData
        this.saveStateFile()
    }

    getDeviceSavedState(deviceId) {
        return this.data.devices.hasOwnProperty(deviceId) ? this.data.devices[deviceId] : false
    }

    getAllSavedStates() {
        return this.data.devices
    }
}()
