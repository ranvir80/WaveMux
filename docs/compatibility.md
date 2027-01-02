# Compatibility Matrix & Provider Support Tiers

WaveMux exposes a **Lavalink v4-like control protocol** over HTTP REST and WebSocket while replacing Discord voice egress with **Fluxer-native voice transports**: LiveKit/WebRTC (`@livekit/rtc-node`) and `fluxer_voice` QUIC/DAVE E2EE (`@fluxerjs/voice`).

> **Scope note:** WaveMux is Lavalink v4-like for bot control, not a drop-in replacement for Discord voice servers.

## HTTP Endpoints

| Endpoint | Method | Status | Notes |
|---|---|---|---|
| `/health` | `GET`, `HEAD` | Stable | Unauthenticated container readiness probe (`{ status: "ok", uptime }`) |
| `/version` | `GET` | Stable | Plain-text version (requires `Authorization`) |
| `/v4/info` | `GET` | Stable | Reports `isWavemux: true`, `voice.name: "wavemux-fluxer-livekit"`, `voice.backends: ["fluxer-livekit", "fluxer-voice"]`, sources, filters, plugins (`basename` only) |
| `/v4/stats` | `GET` | Stable | Server/player/memory/CPU stats |
| `/v4/metrics` | `GET` | Stable | Prometheus metrics (`wavemux_*`); enforces configured `Bearer` or `Basic` auth + rate limit |
| `/v4/loadtracks` | `GET` | Stable | Supports URLs, `source:query`, `search:query`, `isrc:<code>`; HTTP source enforces per-hop SSRF validation |
| `/v4/decodetrack` / `/v4/decodetracks` | `GET` / `POST` | Stable | Invalid `encodedTrack` returns `400 Bad Request` |
| `/v4/encodetrack` / `/v4/encodetracks` | `POST` | Stable | Lavalink v4-like binary track encoding |
| `/v4/sessions/:id` | `PATCH` | Stable | Session resuming toggle & timeout (capped at `2147483`s) |
| `/v4/sessions/:id/players` | `GET` | Stable | List players for session |
| `/v4/sessions/:id/players/:guildId` | `GET`, `PATCH`, `DELETE` | Stable | Accepts Lavalink v4-like track/volume/paused/filters plus Fluxer `voice` fields (`endpoint`, `token`, `sessionId`, `channelId`, optional `room`, `connection_id`/`connectionId`, `fluxer_voice`/`backend`, `selfMute`, `selfDeaf`; rejects `p2p: true`) |
| `/v4/websocket` | `WS` | Stable | Unidirectional server → client gateway; accepts raw password or `Bearer <password>` |

## WebSocket Events & Voice Semantics

- **Supported opcodes/events:** `ready`, `playerUpdate`, `stats`, `TrackStartEvent`, `TrackEndEvent` (`finished`, `stopped`, `loadFailed`, `replaced`, `cleanup`, `gapless`, `crossfading`), `TrackStuckEvent`, `TrackExceptionEvent`, `WebSocketClosedEvent`, `PlayerConnectedEvent`, `PlayerReconnectingEvent`, `PlayerDestroyedEvent`, `PauseEvent`, `SeekEvent`, `VolumeChangedEvent`, `FiltersChangedEvent`.
- **Credential redaction:** `voice.token` is redacted in `PlayerConnectedEvent`, `PlayerReconnectingEvent`, and HTTP request logs.
- **Fluxer reconnect behavior:** `sessionId`-only PATCH updates preserve the live LiveKit room. Changing `endpoint`, `token`, or `room` reconnects cleanly while preserving the active track.
- **Metrics:** `ping` reports nominated WebRTC `candidatePair.currentRoundTripTime` in milliseconds (polled every 5s while connected).

## Source Provider Support Tiers

| Tier | Default in `config.default.ts` | Providers |
|---|---|---|
| **Core (opt-out)** | `enabled: true` | `youtube`, `spotify`, `soundcloud`, `applemusic`, `jiosaavn`, `qobuz`, `deezer`, `tidal`, `bandcamp`, `twitch`, `http` |
| **Opt-in / Experimental** | `enabled: false` | `local`, `anghami`, `amazonmusic`, `audiomack`, `bilibili`, `bluesky`, `chzzk`, `flowery`, `gaana`, `genius`, `googledrive`, `google-tts`, `iheartradio`, `instagram`, `kwai`, `lastfm`, `lazypytts`, `letrasmus`, `mixcloud`, `netease`, `newgrounds`, `nicovideo`, `pandora`, `pinterest`, `qqmusic`, `reddit`, `rss`, `shazam`, `songlink`, `telegram`, `tiktok`, `tumblr`, `twitter`, `vimeo`, `yandexmusic`, `zingmp3` |

> Live external providers can break independently when upstream sites change APIs or block datacenter IPs. Use `sources.youtube` OAuth refresh tokens where needed and keep only required providers enabled in `config.ts`.

## Verification Coverage

- **Automated in Node 22 CI (`npm test`):** config migration, trusted proxy/admission, hardened RFC 6455 WS server, per-hop SSRF + 302 blocking, real WAV → `streamProcessor` → `WaveMuxVoiceConnection` E2E, gapless/backpressure/drain/circuit-breaker/LiveKit `InvalidState` regressions, atomic updater lock, and HTTP+WS+Fluxer PATCH smoke test.
- **Automated in Bun CI (`bun test`):** `bunServer.test.ts` and `bunResponse.test.ts`.
- **Not yet automated in CI:** live internet source probes, real LiveKit server multi-guild soak/jitter benchmarks, and multi-worker crash/failover chaos tests.
