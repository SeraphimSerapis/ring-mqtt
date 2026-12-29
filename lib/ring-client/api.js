// Derived from ring-client-api@15.0.1 (MIT License, Copyright (c) 2022 Dusty Greif)
// Alarm-only Ring API client (no cameras, chimes, intercoms, push receiver, or ffmpeg).

import { Location } from './location.js'
import { clientApi, deviceApi, RingRestClient } from './rest-client.js'
import { Subscribed } from './subscribed.js'
import { clearTimeouts, enableDebug, logError } from './util.js'

export class RingApi extends Subscribed {
    restClient
    onRefreshTokenUpdated
    options
    disconnected = false
    locationsPromise

    constructor(options, restClient) {
        super()
        this.options = options
        this.restClient = restClient ?? new RingRestClient(this.options)
        this.onRefreshTokenUpdated = this.restClient.onRefreshTokenUpdated.asObservable()
        if (options.debug) {
            enableDebug()
        }
        const { locationIds } = options
        if (locationIds && !locationIds.length) {
            logError('Your Ring config has `"locationIds": []`, which means no locations will be used and no devices will be found.')
        }
    }

    async fetchRingDevices() {
        const {
            base_stations: baseStations = [],
            beams_bridges: beamBridges = [],
        } = await this.restClient.request({ url: clientApi('ring_devices') })

        return {
            baseStations,
            beamBridges,
        }
    }

    async fetchRawLocations() {
        const { user_locations: rawLocations } = await this.restClient.request({ url: deviceApi('locations') })
        if (!rawLocations) {
            throw new Error('The Ring account used to generate a refresh token does not have any associated locations.')
        }
        return rawLocations
    }

    async fetchAndBuildLocations() {
        const rawLocations = await this.fetchRawLocations()
        if (this.disconnected) {
            return []
        }
        const { baseStations, beamBridges } = await this.fetchRingDevices()
        if (this.disconnected) {
            return []
        }

        const locationIdsWithHubs = [...baseStations, ...beamBridges].map((x) => x.location_id)
        return rawLocations
            .filter((location) => !Array.isArray(this.options.locationIds) || this.options.locationIds.includes(location.location_id))
            .map((location) => new Location(location, {
                hasHubs: locationIdsWithHubs.includes(location.location_id),
                hasAlarmBaseStation: baseStations.some((station) => station.location_id === location.location_id),
            }, this.restClient))
    }

    getLocations() {
        if (!this.locationsPromise) {
            const locationsPromise = this.fetchAndBuildLocations()
            this.locationsPromise = locationsPromise
            locationsPromise.catch(() => {
                if (this.locationsPromise === locationsPromise) {
                    this.locationsPromise = undefined
                }
            })
        }
        return this.locationsPromise
    }

    getProfile() {
        return this.restClient.request({
            url: clientApi('profile'),
        })
    }

    disconnect({ preserveRestClient = false } = {}) {
        this.disconnected = true
        this.unsubscribe()
        if (this.locationsPromise) {
            this.locationsPromise
                .then((locations) => locations.forEach((location) => location.disconnect()))
                .catch(logError)
        }
        if (!preserveRestClient) {
            this.restClient.close()
            clearTimeouts()
        }
    }
}
