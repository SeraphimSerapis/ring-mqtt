import { randomBytes } from 'node:crypto'
import { chmod, rename, stat, unlink, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'

// Atomic same-directory temp write + rename (works on read-only rootfs with writable /data).
export default async function writeFileAtomic(filePath, data, options = {}) {
    const dir = dirname(filePath)
    const tmpPath = join(dir, `.${randomBytes(8).toString('hex')}.tmp`)

    let mode = options.mode
    if (mode === undefined) {
        try {
            const existing = await stat(filePath)
            mode = existing.mode & 0o777
        } catch {
            mode = 0o600
        }
    }

    try {
        await writeFile(tmpPath, data, { encoding: 'utf8', mode })
        await chmod(tmpPath, mode)
        await rename(tmpPath, filePath)
    } catch (err) {
        await unlink(tmpPath).catch(() => {})
        throw err
    }
}
