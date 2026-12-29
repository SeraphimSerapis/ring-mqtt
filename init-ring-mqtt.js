#!/usr/bin/env node
import fs from 'node:fs'
import { readFile } from 'node:fs/promises'
import { createHash, randomBytes } from 'node:crypto'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import writeFileAtomic from './lib/atomic-write.js'
import { requestHiddenInput, requestInput, RingRestClient } from './lib/ring-client/index.js'

async function getRefreshToken(systemId) {
    const email = await requestInput('Email: ')
    const password = await requestHiddenInput('Password: ')
    const restClient = new RingRestClient({
        email,
        password,
        controlCenterDisplayName: `ring-mqtt-${systemId.slice(-5)}`,
        systemId,
    })

    try {
        const auth = await restClient.getCurrentAuth()
        if (auth?.refresh_token) {
            return auth.refresh_token
        }
    } catch (err) {
        if (restClient.using2fa) {
            console.log(restClient.promptFor2fa || 'Username/Password accepted, enter 2FA code.')
        } else {
            throw err
        }
    }

    const code = await requestInput('2FA Code: ')
    const generatedToken = await restClient.getAuth(code)
    if (!generatedToken?.refresh_token) {
        throw new Error('Failed to validate the entered 2FA code.')
    }
    return generatedToken.refresh_token
}

function isPlainObject(value) {
    return Boolean(value && typeof value === 'object' && !Array.isArray(value))
}

export async function saveTokenToStateFile(stateFile, newRefreshToken, systemId) {
    let latestData = { ring_token: '', systemId, devices: {} }
    if (fs.existsSync(stateFile)) {
        try {
            const parsed = JSON.parse(await readFile(stateFile, 'utf8'))
            if (isPlainObject(parsed)) {
                latestData = parsed
            }
        } catch {
            // Preserve newly generated token if on-disk file became unreadable
        }
    }

    if (!latestData.systemId || typeof latestData.systemId !== 'string') {
        latestData.systemId = systemId
    }
    if (!isPlainObject(latestData.devices)) {
        latestData.devices = {}
    }
    latestData.ring_token = newRefreshToken

    await writeFileAtomic(stateFile, JSON.stringify(latestData), { mode: 0o600 })
    return latestData
}

const main = async () => {
    const repoDir = dirname(fileURLToPath(import.meta.url))
    const dataDir = process.env.RING_DATA_DIR || (
        process.env.RUNMODE === 'docker' || fs.existsSync('/data') ? '/data' : repoDir
    )
    const stateFile = join(dataDir, 'ring-state.json')

    let stateData = { ring_token: '', systemId: '', devices: {} }
    if (fs.existsSync(stateFile)) {
        console.log(`Reading existing state file: ${stateFile}`)
        try {
            const parsed = JSON.parse(await readFile(stateFile, 'utf8'))
            if (!isPlainObject(parsed)) {
                throw new Error('State file must contain a JSON object')
            }
            stateData = parsed
        } catch (err) {
            console.error(err.message)
            console.error(`Saved state file ${stateFile} exists but could not be parsed.`)
            process.exit(1)
        }
    }

    if (!stateData.systemId || typeof stateData.systemId !== 'string') {
        stateData.systemId = createHash('sha256').update(randomBytes(32)).digest('hex')
    }
    if (!isPlainObject(stateData.devices)) {
        stateData.devices = {}
    }

    let newRefreshToken
    try {
        newRefreshToken = await getRefreshToken(stateData.systemId)
    } catch (err) {
        console.error(err.message || err)
        console.error('Please re-run this tool to retry authentication.')
        process.exit(1)
    }

    try {
        const saved = await saveTokenToStateFile(stateFile, newRefreshToken, stateData.systemId)
        console.log(`State file ${stateFile} saved with updated refresh token.`)
        console.log(`Device name: ring-mqtt-${saved.systemId.slice(-5)}`)
    } catch (err) {
        console.error(`Saving state file ${stateFile} failed:`, err.message)
        process.exit(1)
    }
}

function isEntryPoint() {
    if (!process.argv[1]) {
        return false
    }
    try {
        return fs.realpathSync(fileURLToPath(import.meta.url)) === fs.realpathSync(process.argv[1])
    } catch {
        return false
    }
}

if (isEntryPoint()) {
    main()
}
