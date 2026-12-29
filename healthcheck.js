#!/usr/bin/env node
const port = Number(process.env.HEALTH_PORT || 8080)
const url = `http://127.0.0.1:${port}/healthz`

try {
    const response = await fetch(url, { signal: AbortSignal.timeout(3000) })
    process.exit(response.ok ? 0 : 1)
} catch {
    process.exit(1)
}
