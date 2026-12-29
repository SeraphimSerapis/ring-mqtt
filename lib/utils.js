import { EventEmitter } from 'node:events'
import { styleText } from 'node:util'
import debug from 'debug'
import config from './config.js'

const debuggers = {
    mqtt: debug('ring-mqtt'),
    attr: debug('ring-attr'),
    disc: debug('ring-disc'),
}

export function colorText(format, text) {
    return styleText(format, String(text))
}

class Utils {
    constructor() {
        this.event = new EventEmitter()
        this.event.setMaxListeners(100)
    }

    config() {
        return config.data
    }

    sleep(sec) {
        return this.msleep(sec * 1000)
    }

    msleep(msec) {
        return new Promise((res) => setTimeout(res, msec))
    }

    getISOTime(epoch) {
        return new Date(epoch).toISOString().slice(0, -5) + 'Z'
    }

    isNumeric(num) {
        return !isNaN(parseFloat(num)) && isFinite(num)
    }

    debug(message, debugType = 'mqtt') {
        debuggers[debugType]?.(message)
    }
}

export default new Utils()
