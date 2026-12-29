// Lightweight zero-dependency reactive primitives replacing rxjs.

export class Subject {
    listeners = new Set()
    closed = false

    subscribe(observerOrNext) {
        const nextFn = typeof observerOrNext === 'function'
            ? observerOrNext
            : observerOrNext?.next?.bind(observerOrNext)
        const completeFn = typeof observerOrNext === 'object' && observerOrNext !== null
            ? observerOrNext.complete?.bind(observerOrNext)
            : undefined
        const listener = { next: nextFn, complete: completeFn }

        if (this.closed) {
            completeFn?.()
        } else if (nextFn || completeFn) {
            this.listeners.add(listener)
        }

        return {
            unsubscribe: () => {
                this.listeners.delete(listener)
            },
        }
    }

    next(value) {
        if (this.closed) {
            return
        }
        for (const listener of [...this.listeners]) {
            if (this.listeners.has(listener)) {
                listener.next?.(value)
            }
        }
    }

    complete() {
        if (this.closed) {
            return
        }
        this.closed = true
        const listeners = [...this.listeners]
        this.listeners.clear()
        for (const listener of listeners) {
            listener.complete?.()
        }
    }

    asObservable() {
        return {
            subscribe: (observerOrNext) => this.subscribe(observerOrNext),
        }
    }
}

export class BehaviorSubject extends Subject {
    value

    constructor(initialValue) {
        super()
        this.value = initialValue
    }

    getValue() {
        return this.value
    }

    next(value) {
        if (this.closed) {
            return
        }
        this.value = value
        super.next(value)
    }

    subscribe(observerOrNext) {
        const nextFn = typeof observerOrNext === 'function'
            ? observerOrNext
            : observerOrNext?.next?.bind(observerOrNext)
        const sub = super.subscribe(observerOrNext)
        if (!this.closed && nextFn) {
            nextFn(this.value)
        }
        return sub
    }
}

export class ReplaySubject extends Subject {
    bufferSize
    buffer = []

    constructor(bufferSize = 1) {
        super()
        this.bufferSize = Math.max(1, bufferSize)
    }

    next(value) {
        if (this.closed) {
            return
        }
        this.buffer.push(value)
        if (this.buffer.length > this.bufferSize) {
            this.buffer.shift()
        }
        super.next(value)
    }

    subscribe(observerOrNext) {
        const nextFn = typeof observerOrNext === 'function'
            ? observerOrNext
            : observerOrNext?.next?.bind(observerOrNext)
        const sub = super.subscribe(observerOrNext)
        if (!this.closed && nextFn) {
            for (const item of [...this.buffer]) {
                nextFn(item)
            }
        }
        return sub
    }
}

export function firstValueFrom(observable, { skip = 0, predicate, timeoutMs, signal } = {}) {
    return new Promise((resolve, reject) => {
        if (signal?.aborted) {
            reject(new Error('Aborted waiting for observable value'))
            return
        }

        let skipped = 0
        let settled = false
        let sub = null
        let timer = null

        const cleanup = () => {
            if (timer) {
                clearTimeout(timer)
                timer = null
            }
            if (signal) {
                signal.removeEventListener('abort', onAbort)
            }
            sub?.unsubscribe()
        }

        const finishResolve = (value) => {
            if (settled) {
                return
            }
            settled = true
            cleanup()
            resolve(value)
        }

        const finishReject = (err) => {
            if (settled) {
                return
            }
            settled = true
            cleanup()
            reject(err)
        }

        const onAbort = () => {
            finishReject(new Error('Aborted waiting for observable value'))
        }

        if (signal) {
            signal.addEventListener('abort', onAbort, { once: true })
        }

        if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
            timer = setTimeout(() => {
                finishReject(new Error(`Timed out waiting for observable value after ${timeoutMs}ms`))
            }, timeoutMs)
            timer.unref?.()
        }

        sub = observable.subscribe({
            next: (value) => {
                if (settled) {
                    return
                }
                if (skipped < skip) {
                    skipped++
                    return
                }
                if (predicate && !predicate(value)) {
                    return
                }
                finishResolve(value)
            },
            complete: () => {
                finishReject(new Error('Observable completed before emitting a matching value'))
            },
        })

        // Handle synchronous settlement during subscribe (BehaviorSubject / ReplaySubject / already completed)
        if (settled) {
            cleanup()
        }
    })
}
