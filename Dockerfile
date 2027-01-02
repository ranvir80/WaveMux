# Stage 1: Builder - Compile TypeScript to dist/
FROM node:22-bookworm-slim AS builder

RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY package*.json tsconfig.json ./
RUN npm ci

COPY src/ ./src/
COPY plugins/ ./plugins/
COPY scripts/ ./scripts/
COPY config.default.ts ./config.default.ts

RUN npm run build && npm prune --omit=dev

# Stage 2: Runner (Debian slim / glibc for native @livekit/rtc-node bindings)
FROM node:22-bookworm-slim

ARG GIT_COMMIT="unknown"
ARG GIT_BRANCH="unknown"
ARG BUILD_TIME="unknown"

WORKDIR /app

COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/dist ./dist
COPY --from=builder /app/dist/config.default.js ./config.default.js
COPY package*.json ./
COPY config.default.ts ./config.default.ts

EXPOSE 3000

ENV NODE_ENV=production \
    WAVEMUX_SERVER_PORT=3000 \
    WAVEMUX_SERVER_HOST=0.0.0.0 \
    WAVEMUX_CLUSTER_ENABLED=true \
    GIT_COMMIT=${GIT_COMMIT} \
    GIT_BRANCH=${GIT_BRANCH} \
    BUILD_TIME=${BUILD_TIME}

LABEL org.opencontainers.image.title="WaveMux" \
      org.opencontainers.image.description="Fluxer-native LiveKit/WebRTC audio server" \
      org.opencontainers.image.authors="Ranvir Pardeshi (https://ranvirpardeshi.vercel.app)" \
      org.opencontainers.image.url="https://ranvirpardeshi.vercel.app" \
      org.opencontainers.image.source="https://github.com/ranvir80/wavemux" \
      org.opencontainers.image.licenses="GPL-3.0-or-later" \
      org.opencontainers.image.revision="${GIT_COMMIT}"

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:' + (process.env.WAVEMUX_SERVER_PORT || 3000) + '/health', { signal: AbortSignal.timeout(3000) }).then(r => process.exit(r.ok ? 0 : 1)).catch(() => process.exit(1))"

CMD ["node", "--dns-result-order=ipv4first", "dist/src/index.js"]
