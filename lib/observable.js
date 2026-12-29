// Lightweight zero-dependency reactive primitives replacing rxjs.

export class Subject {
    listeners = new Set()
    closed = false

    subscribe(observerOrNext) {
        const nextFn = typeof observerOrNext === 'function'
            ? observerOrNext
            : observerOrNext?.next?.bind(observerOrNext)
        const listener = { next: nextFn }

        if (!this.closed && nextFn) {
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
                listener.next(value)
            }
        }
    }

    complete() {
        this.closed = true
        this.listeners.clear()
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

export function firstValueFrom(observable, { skip = 0, predicate } = {}) {
    return new Promise((resolve) => {
        let skipped = 0
        let settled = false
        let sub = null

        const finish = (value) => {
            if (settled) {
                return
            }
            settled = true
            sub?.unsubscribe()
            resolve(value)
        }

        sub = observable.subscribe((value) => {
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
            finish(value)
        })

        // Handle synchronous settlement during subscribe (BehaviorSubject / ReplaySubject)
        if (settled) {
            sub?.unsubscribe()
        }
    })
}
