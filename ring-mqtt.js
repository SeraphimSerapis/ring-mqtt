#!/usr/bin/env node
import main from './lib/main.js'
import processHandlers from './lib/process-handlers.js'

processHandlers.init()
main.start()
