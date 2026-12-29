// Derived from ring-client-api (MIT License, Copyright (c) 2022 Dusty Greif)

export class Subscribed {
    subscriptions = []

    addSubscriptions(...subscriptions) {
        this.subscriptions.push(...subscriptions)
    }

    unsubscribe() {
        this.subscriptions.forEach((subscription) => subscription.unsubscribe())
        this.subscriptions.length = 0
    }
}
