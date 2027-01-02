# WaveMux — Open-Source Audio Server for Fluxer Voice

**WaveMux** is an open-source, self-hosted music and audio server built natively for **Fluxer** voice channels. It supports both **LiveKit/WebRTC** and Fluxer's new **`fluxer_voice` (QUIC/DAVE E2EE)** backend via `@fluxerjs/voice`, exposing a clean **Lavalink v4-like** HTTP REST and WebSocket API.

Stream high-bitrate audio from **YouTube, Spotify, SoundCloud, Apple Music, Deezer, JioSaavn, Tidal, Qobuz**, and 40+ other sources with Opus/AAC/MP3/FLAC/Vorbis/WAV decoding, real-time DSP filters, crossfade, auto-ducking, and multi-worker scaling.

## Highlights

- **Fluxer-native voice backends:** LiveKit/WebRTC (`@livekit/rtc-node`, up to 256 kbps stereo) and `fluxer_voice` QUIC/DAVE E2EE (`@fluxerjs/voice`, 192 kbps Opus passthrough).
- **Lavalink v4-like API:** Familiar `/v4/loadtracks`, `/v4/sessions/:id/players/:guildId`, `/v4/websocket`, stats, and events — plus Fluxer voice fields and `wavemux-client` SDK support.
- **Broad source support:** YouTube (multi-client + SABR/PO token + OAuth), Spotify (anonymous/mobile/official tiers), SoundCloud, Apple Music, Deezer, Tidal, Qobuz, JioSaavn, Bandcamp, Twitch, HTTP, and local files.
- **Audio quality & DSP:** 48 kHz stereo PCM pipeline, equalizer, timescale, reverb, fading/crossfade, loudness normalization, voice receive relay, and auto-ducking.
- **Self-hosted & Docker ready:** Zero-config `.env` setup with `docker compose`, health checks, admission control, rate limiting, and cluster/source workers.

## Author

Built and maintained by **Ranvir Pardeshi**
- GitHub: https://github.com/ranvir80
- Portfolio: https://ranvirpardeshi.vercel.app
- Repository: https://github.com/ranvir80/wavemux
- Official Client SDK: `wavemux-client`

---

## Quick Start — Docker (Recommended)

Runs out of the box with `.env` — **no `config.ts` required**:

```bash
cp .env.example .env
# Edit .env and set a strong WAVEMUX_SERVER_PASSWORD
docker compose up --build -d
```

Check health:

```bash
curl http://localhost:3000/health
```

Logs and stop:

```bash
docker compose logs -f wavemux
docker compose down
```

### Optional: custom `config.ts` in Docker

If you want to customize sources, OAuth tokens, or filters via `config.ts`:

```bash
cp config.default.ts config.ts
```

Then uncomment this line in `docker-compose.yml`:

```yaml
- ./config.ts:/app/config.ts:ro
```

> **Tip:** Run `docker compose config` to verify your resolved env vars and ports before starting.
> The image uses `node:22-bookworm-slim` (glibc) so `@livekit/rtc-node` and `@fails-components/webtransport-transport-http3-quiche` native bindings load properly.

---

## Quick Start — Direct (Node.js)

Requires **Node.js 22.22.2+**.

```bash
npm install
npm run build
WAVEMUX_SERVER_PASSWORD=change-me npm run start:dist
```

Or copy `config.default.ts` to `config.ts` and edit it directly.

For dev mode:

```bash
npm start
```

Tests, lint, and type-check:

```bash
npm run type-check
npm run lint
npm test
```

---

## Configuration & Environment Variables

WaveMux loads `config.default.ts`, merges `config.ts` (if present), and then applies `WAVEMUX_*` environment variable overrides. Nested config keys map to uppercase without extra underscores inside camelCase names (e.g., `playback.voice.outputFormat` → `WAVEMUX_PLAYBACK_VOICE_OUTPUTFORMAT`).

See [`.env.example`](.env.example) for a copy-paste template. Common variables:

| Variable | Default | Notes |
| --- | --- | --- |
| `WAVEMUX_SERVER_HOST` | `0.0.0.0` | Bind address |
| `WAVEMUX_SERVER_PORT` | `3000` | HTTP/WS port (also updates Docker healthcheck) |
| `WAVEMUX_SERVER_PASSWORD` | `youshallnotpass` | **Change in production** |
| `WAVEMUX_CLUSTER_ENABLED` | `true` | `true` / `false` |
| `WAVEMUX_CLUSTER_WORKERS` | `0` | Worker count (`0` = auto) |
| `WAVEMUX_LOGGING_LEVEL` | `debug` | Set `info` in production |
| `WAVEMUX_PLAYBACK_VOICE_TRANSPORT` | `fluxer` | `'fluxer'` (LiveKit), `'fluxer-voice'` (QUIC/DAVE), or `'mock'` |
| `WAVEMUX_PLAYBACK_VOICE_OUTPUTFORMAT` | `pcm` | `'pcm'` or `'opus'` |
| `WAVEMUX_PLAYBACK_VOICE_RECEIVEENABLED` | `false` | Enable voice receive relay / ducking |
| `WAVEMUX_ADMISSION_TRUSTPROXY` | `false` | Only enable behind a proxy you control |
| `WAVEMUX_ADMISSION_TRUSTEDPROXIES` | *(empty)* | Comma-separated proxy IPs/CIDRs (e.g. `127.0.0.1,10.0.0.0/8`) |
| `WAVEMUX_UPDATE_REPO` | `ranvir80/wavemux` | Optional updater repo |

> **Security:** If `WAVEMUX_ADMISSION_TRUSTPROXY=true`, list only the directly adjacent TLS-terminating proxy IPs/CIDRs in `WAVEMUX_ADMISSION_TRUSTEDPROXIES`.

Fluxer voice settings in `config.ts` / `config.default.ts`:

```ts
voice: {
  transport: 'fluxer', // 'fluxer' | 'fluxer-voice' | 'mock'
  outputFormat: 'pcm', // direct 48kHz s16le PCM
  autoReconnect: true,
  reconnectMaxAttempts: 5,
  reconnectBaseDelayMs: 1000,
  receiveEnabled: false,
  defaultRoomPattern: 'guild_{guildId}_channel_{channelId}'
}
```

---

## Connecting a Fluxer Voice Session

Send Fluxer's voice server + state credentials to the Lavalink v4-like player endpoint.

### LiveKit (default)

```bash
curl -X PATCH "http://localhost:3000/v4/sessions/<SESSION_ID>/players/<GUILD_ID>" \
  -H "Authorization: <WAVEMUX_SERVER_PASSWORD>" \
  -H "Content-Type: application/json" \
  -d '{
    "voice": {
      "endpoint": "wss://voice.fluxer.example",
      "token": "<LIVEKIT_JWT_GRANT>",
      "sessionId": "<FLUXER_VOICE_SESSION_ID>",
      "channelId": "<CHANNEL_ID>",
      "room": "guild_<GUILD_ID>_channel_<CHANNEL_ID>",
      "selfMute": false,
      "selfDeaf": false
    }
  }'
```

### New `fluxer_voice` backend (QUIC / DAVE E2EE)

Include `fluxer_voice: true` (or `backend: "fluxer_voice"`) and `connection_id` (or `connectionId`) from `VOICE_SERVER_UPDATE`:

```bash
curl -X PATCH "http://localhost:3000/v4/sessions/<SESSION_ID>/players/<GUILD_ID>" \
  -H "Authorization: <WAVEMUX_SERVER_PASSWORD>" \
  -H "Content-Type: application/json" \
  -d '{
    "voice": {
      "endpoint": "voice.fluxer.example",
      "token": "<FLUXER_VOICE_TOKEN>",
      "sessionId": "<FLUXER_VOICE_SESSION_ID>",
      "channelId": "<CHANNEL_ID>",
      "connection_id": "<CONNECTION_ID>",
      "fluxer_voice": true
    }
  }'
```

- `p2p: true` grants return `400 Bad Request` (peer-to-peer calls are not supported by a music server).
- `fluxer_voice` requires `connection_id` / `connectionId` (`400` if missing).
- Switching `backend` between LiveKit and `fluxer_voice` cleanly tears down and recreates the transport.
- `/v4/info` reports `voice.backends: ["fluxer-livekit", "fluxer-voice"]`.

See [docs/compatibility.md](docs/compatibility.md) for the full API matrix and source provider tiers.

---

## YouTube OAuth Refresh Token

1. Set `sources.youtube.getOAuthToken: 'TV'` (or `true` / `'AndroidVR_OAUTH'` — use boolean `false` when disabled, **not** `'false'`) in `config.ts`.
2. Start WaveMux and follow the device code URL printed in the console.
3. Paste the printed token into `sources.youtube.clients.settings.TV.refreshToken` (or `AndroidVR_OAUTH.refreshToken`).
4. Set `getOAuthToken: false` and restart.

## License

WaveMux is open source under the **GNU General Public License v3 (GPL-3.0-or-later)** — see [LICENSE](LICENSE).

The vendored WebSocket server in [src/vendor/ws-server/](src/vendor/ws-server/) is under the BSD 2-Clause license (see [src/vendor/ws-server/LICENSE](src/vendor/ws-server/LICENSE)).
