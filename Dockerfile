FROM node:24-alpine AS deps

WORKDIR /app/ring-mqtt
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund && \
    rm -rf \
        node_modules/@types \
        node_modules/rxjs/src \
        node_modules/rxjs/dist/bundles \
        node_modules/rxjs/dist/esm \
        node_modules/rxjs/dist/esm5 \
        node_modules/rxjs/dist/types \
        node_modules/mqtt/dist \
        node_modules/mqtt/test \
        node_modules/mqtt/types \
        node_modules/mqtt/bin && \
    find node_modules -type f \( -name '*.map' -o -name '*.d.ts' -o -name '*.ts' -o -name '*.md' \) -delete && \
    chmod -R a+rX node_modules

FROM alpine:3.23

RUN apk upgrade --no-cache && \
    apk add --no-cache nodejs && \
    addgroup -g 1000 node && \
    adduser -u 1000 -G node -S -D -H node && \
    mkdir -p /app/ring-mqtt /data && \
    chown -R node:node /app/ring-mqtt /data

WORKDIR /app/ring-mqtt

COPY --from=deps --chown=node:node /app/ring-mqtt/node_modules ./node_modules
COPY --chown=node:node package.json ring-mqtt.js init-ring-mqtt.js healthcheck.js ./
COPY --chown=node:node lib ./lib
COPY --chown=node:node devices ./devices

RUN chmod -R a+rX package.json ring-mqtt.js init-ring-mqtt.js healthcheck.js lib devices

ENV LANG="C.UTF-8" \
    NODE_ENV="production" \
    RUNMODE="docker" \
    DEBUG="ring-mqtt" \
    HEALTH_PORT="8080"

USER 1000:1000

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["node", "/app/ring-mqtt/healthcheck.js"]

ENTRYPOINT ["node", "/app/ring-mqtt/ring-mqtt.js"]

ARG BUILD_VERSION
ARG BUILD_DATE

LABEL \
    org.opencontainers.image.title="Ring-MQTT (Alarm Edition)" \
    org.opencontainers.image.description="Minimal hardened Ring Alarm bridge for MQTT and Home Assistant" \
    org.opencontainers.image.licenses="MIT" \
    org.opencontainers.image.source="https://github.com/SeraphimSerapis/ring-mqtt" \
    org.opencontainers.image.created=${BUILD_DATE} \
    org.opencontainers.image.version=${BUILD_VERSION}
