import { randomBytes } from 'node:crypto'
import { open, rename, stat, unlink } from 'node:fs/promises'
import { dirname, join } from 'node:path'

const IGNORED_DIR_FSYNC_CODES = new Set(['EINVAL', 'EPERM', 'EBADF', 'EACCES', 'EISDIR', 'ENOSYS'])

// Atomic same-directory temp write + fsync + rename (works on read-only rootfs with writable /data).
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

    let fh = null
    try {
        fh = await open(tmpPath, 'w', mode)
        await fh.writeFile(data, 'utf8')
        await fh.sync()
        await fh.chmod(mode)
        await fh.close()
        fh = null
        await rename(tmpPath, filePath)
    } catch (err) {
        if (fh) {
            await fh.close().catch(() => {})
        }
        await unlink(tmpPath).catch(() => {})
        throw err
    }

    // Best-effort parent directory fsync so the directory entry survives sudden power loss
    try {
        const dirFh = await open(dir, 'r')
        try {
            await dirFh.sync()
        } finally {
            await dirFh.close()
        }
    } catch (dirErr) {
        if (!IGNORED_DIR_FSYNC_CODES.has(dirErr?.code)) {
            throw dirErr
        }
    }
}
