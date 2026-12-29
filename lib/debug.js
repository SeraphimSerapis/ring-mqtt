import { format } from 'node:util'

let cachedSpec = undefined
let includes = []
let excludes = []

function compilePattern(pattern) {
    const escaped = pattern.replace(/[.+?^${}()|[\]\\]/g, '\\$&').replace(/\*/g, '.*')
    return new RegExp(`^${escaped}$`)
}

function refreshRules() {
    const spec = process.env.DEBUG || ''
    if (spec === cachedSpec) {
        return
    }
    cachedSpec = spec
    includes = []
    excludes = []

    for (const raw of spec.split(/[\s,]+/)) {
        const token = raw.trim()
        if (!token) {
            continue
        }
        if (token.startsWith('-')) {
            const name = token.slice(1)
            if (name) {
                excludes.push(compilePattern(name))
            }
        } else {
            includes.push(compilePattern(token))
        }
    }
}

export function isDebugEnabled(namespace) {
    refreshRules()
    if (excludes.some((re) => re.test(namespace))) {
        return false
    }
    return includes.some((re) => re.test(namespace))
}

export default function createDebug(namespace) {
    return function log(...args) {
        if (!isDebugEnabled(namespace)) {
            return
        }
        const message = format(...args)
        process.stderr.write(`${new Date().toISOString()} ${namespace} ${message}\n`)
    }
}
