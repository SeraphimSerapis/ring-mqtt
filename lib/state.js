import { createHash, randomBytes } from 'node:crypto'
import fs from 'node:fs'
import { readFile, rename, stat } from 'node:fs/promises'
import { join } from 'node:path'
import { isDeepStrictEqual, styleText } from 'node:util'
import debugModule from './debug.js'
import writeFileAtomic from './atomic-write.js'
import config from './config.js'

const debug = debugModule('ring-mqtt')

function isPlainObject(value) {
    return Boolean(value && typeof value === 'object' && !Array.isArray(value))
}

export default new class State {
    constructor() {
        this.valid = false
        this.writeTimer = null
        this.dirty = false
        this.tokenDirty = false
        this.flushPromise = null
        this.lastFileIdentity = null
        this.file = ''
        this.data = {
            ring_token: '',
            systemId: '',
            devices: {},
        }
    }

    async init(stateFilePath) {
        this.file = stateFilePath || join(config.dataDir, 'ring-state.json')
        if (this.writeTimer) {
            clearTimeout(this.writeTimer)
            this.writeTimer = null
        }
        this.dirty = false
        this.tokenDirty = false
        await this.loadStateData()

        // Strip legacy push_credentials from older ring-mqtt versions
        if (this.data.hasOwnProperty('push_credentials')) {
            delete this.data.push_credentials
            this.dirty = true
            await this.flushStateFile()
        }

        // Bootstrap token from env var only if ring-state.json has no saved token yet
        if (!this.data.ring_token && config.envRingToken) {
            debug('Bootstrapping Ring refresh token from environment variable')
            this.data.ring_token = config.envRingToken
            this.dirty = true
            this.tokenDirty = true
            await this.flushStateFile()
        }
    }

    async recordFileIdentity() {
        try {
            const info = await stat(this.file)
            this.lastFileIdentity = { mtimeMs: info.mtimeMs, ino: info.ino, size: info.size }
        } catch {
            this.lastFileIdentity = null
        }
    }

    async mergeExternalTokenIfChanged(hadTokenMutation) {
        if (hadTokenMutation || !this.file) {
            return
        }
        let currentStat
        try {
            currentStat = await stat(this.file)
        } catch {
            return
        }
        const prev = this.lastFileIdentity
        const changed = !prev ||
            prev.mtimeMs !== currentStat.mtimeMs ||
            prev.ino !== currentStat.ino ||
            prev.size !== currentStat.size
        if (!changed) {
            return
        }
        try {
            const onDisk = JSON.parse(await readFile(this.file, 'utf8'))
            if (isPlainObject(onDisk) &&
                typeof onDisk.ring_token === 'string' &&
                onDisk.ring_token &&
                onDisk.ring_token !== this.data.ring_token) {
                debug('Preserving externally updated refresh token from state file')
                this.data.ring_token = onDisk.ring_token
            }
        } catch {
            // Ignore unreadable external state file during merge
        }
    }

    async loadStateData() {
        if (this.dirty || this.tokenDirty || this.flushPromise) {
            return
        }
        if (fs.existsSync(this.file)) {
            debug(`Reading latest data from state file: ${this.file}`)
            try {
                const parsed = JSON.parse(await readFile(this.file, 'utf8'))
                if (!isPlainObject(parsed)) {
                    throw new Error('State file must contain a JSON object')
                }
                this.data = parsed
                this.valid = true
                if (!this.data.systemId || typeof this.data.systemId !== 'string') {
                    this.data.systemId = createHash('sha256').update(randomBytes(32)).digest('hex')
                }
                if (!isPlainObject(this.data.devices)) {
                    this.data.devices = {}
                }
                if (typeof this.data.ring_token !== 'string') {
                    this.data.ring_token = ''
                }
                await this.recordFileIdentity()
            } catch (err) {
                debug(err.message)
                const quarantinePath = `${this.file}.corrupt.${Date.now()}-${randomBytes(2).toString('hex')}`
                let quarantined = false
                try {
                    await rename(this.file, quarantinePath)
                    quarantined = true
                    debug(styleText('red', `Saved state file is corrupt and was quarantined to ${quarantinePath}`))
                } catch (renameErr) {
                    debug(styleText('red', `Saved state file exists but could not be parsed or quarantined: ${renameErr.message}`))
                }
                this.valid = false
                this.lastFileIdentity = null
                const failure = new Error(
                    quarantined
                        ? `Corrupt state file ${this.file} quarantined to ${quarantinePath}: ${err.message}`
                        : `Corrupt state file ${this.file} could not be parsed: ${err.message}`
                )
                failure.code = 'ECORRUPTSTATE'
                failure.quarantinePath = quarantined ? quarantinePath : null
                throw failure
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
        this.lastFileIdentity = null
        debug(styleText('yellow', `State file ${this.file} not found. Initializing new state.`))
    }

    saveStateFile() {
        this.dirty = true
        if (this.writeTimer) {
            return
        }
        this.writeTimer = setTimeout(() => {
            this.writeTimer = null
            this.flushStateFile()
        }, 1000)
        this.writeTimer.unref?.()
    }

    async flushIfDirty() {
        if (this.writeTimer) {
            clearTimeout(this.writeTimer)
            this.writeTimer = null
        }
        if (this.flushPromise) {
            await this.flushPromise
        }
        if (this.dirty) {
            await this.flushStateFile()
        }
    }

    flushStateFile() {
        if (this.writeTimer) {
            clearTimeout(this.writeTimer)
            this.writeTimer = null
        }
        if (this.flushPromise) {
            return this.flushPromise
        }
        const run = async () => {
            while (this.dirty) {
                const hadTokenMutation = this.tokenDirty
                this.dirty = false
                this.tokenDirty = false
                try {
                    await this.mergeExternalTokenIfChanged(hadTokenMutation)
                    const snapshot = JSON.stringify(this.data)
                    await writeFileAtomic(this.file, snapshot, { mode: 0o600 })
                    await this.recordFileIdentity()
                    debug(`Successfully saved updated state file: ${this.file}`)
                } catch (err) {
                    this.dirty = true
                    if (hadTokenMutation) {
                        this.tokenDirty = true
                    }
                    debug(styleText('red', `Failed to save updated state file: ${this.file}`))
                    debug(err.message)
                    this.saveStateFile()
                    break
                }
            }
        }
        this.flushPromise = run().finally(() => {
            this.flushPromise = null
        })
        return this.flushPromise
    }

    updateToken(newRefreshToken) {
        if (this.data.ring_token === newRefreshToken) {
            return
        }
        debug('Saving updated refresh token to state file')
        this.data.ring_token = newRefreshToken
        this.tokenDirty = true
        this.saveStateFile()
    }

    setDeviceSavedState(deviceId, stateData) {
        if (!isPlainObject(this.data.devices)) {
            this.data.devices = {}
        }
        if (isDeepStrictEqual(this.data.devices[deviceId], stateData)) {
            return
        }
        this.data.devices[deviceId] = stateData
        this.saveStateFile()
    }

    getDeviceSavedState(deviceId) {
        return isPlainObject(this.data.devices) && this.data.devices.hasOwnProperty(deviceId)
            ? this.data.devices[deviceId]
            : false
    }

    getAllSavedStates() {
        return this.data.devices
    }
}()
