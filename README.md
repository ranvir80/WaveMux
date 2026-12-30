# WaveMux
[![Vibe score](https://isvibecoded.com/api/badge?repo=ranvir80/WaveMux)](https://isvibecoded.com/ranvir80/WaveMux)


An open-source, self-hosted audio server built natively for **Fluxer** voice (LiveKit/WebRTC), with a **Lavalink v4-compatible** HTTP and WebSocket API.

It handles decoding (Opus, AAC, MP3, FLAC, Vorbis, WAV/PCM, ALAC), DSP filters, fading/crossfade, auto-ducking, source resolution, and worker scaling — then streams 48 kHz stereo PCM directly into Fluxer LiveKit rooms using `@livekit/rtc-node`.

## Author

Built and maintained by **Ranvir Pardeshi**
- GitHub: https://github.com/ranvir80
- Portfolio: https://ranvirpardeshi.vercel.app
- Repository: https://github.com/ranvir80/wavemux

## Quick Start

Requires **Node.js 22.22.2+**.

```bash
npm install
npm run build
npm run start:dist
```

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

## Docker

```bash
docker compose up --build -d
```

Or pull from GHCR once published:

```yaml
services:
  wavemux:
    image: ghcr.io/ranvir80/wavemux:main
```

The Dockerfile uses `node:22-bookworm-slim` (glibc) so `@livekit/rtc-node` native bindings load properly.

## Configuration

Copy `config.default.ts` to `config.ts` and edit what you need.

Key environment variables:
- `WAVEMUX_SERVER_HOST` (default `0.0.0.0`)
- `WAVEMUX_SERVER_PORT` (default `3000`)
- `WAVEMUX_CLUSTER_ENABLED` (`true` / `false`)
- `WAVEMUX_CLUSTER_WORKERS` (worker count)
- `WAVEMUX_UPDATE_REPO` (default `ranvir80/wavemux`)

Fluxer voice settings live under `playback.voice` in `config.default.ts`:
```ts
voice: {
  transport: 'fluxer', // 'fluxer' | 'mock'
  outputFormat: 'pcm', // direct 48kHz s16le PCM to LiveKit
  autoReconnect: true,
  reconnectMaxAttempts: 5,
  reconnectBaseDelayMs: 1000,
  receiveEnabled: false,
  defaultRoomPattern: 'guild_{guildId}_channel_{channelId}'
}
```

## Connecting a Fluxer Voice Session

Send Fluxer's voice server + state credentials to the standard Lavalink v4 player endpoint:

```bash
curl -X PATCH "http://localhost:3000/v4/sessions/<SESSION_ID>/players/<GUILD_ID>" \
  -H "Authorization: youshallnotpass" \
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

`room`, `selfMute`, and `selfDeaf` are optional. `sessionId`-only updates keep the live LiveKit room connected; changing `endpoint`, `token`, or `room` reconnects cleanly while preserving the active track.

## YouTube OAuth Refresh Token

To mint a YouTube refresh token:
1. Set `sources.youtube.getOAuthToken: true` in `config.ts`.
2. Start WaveMux and follow the device code URL printed in the console.
3. Paste the printed token into `sources.youtube.clients.settings.TV.refreshToken` (or `AndroidVR_OAUTH.refreshToken`).
4. Set `getOAuthToken: false` and restart.

## License

WaveMux is open source under the **GNU General Public License v3 (GPL-3.0-or-later)** — see [LICENSE](LICENSE).

In short: anyone is free to use, study, modify, copy, and share this code, or build their own project from it — as long as any modified or redistributed version is also kept public and open source under the same GPL-3.0 license.

The vendored WebSocket server in [src/vendor/ws-server/](src/vendor/ws-server/) is under the BSD 2-Clause license (see [src/vendor/ws-server/LICENSE](src/vendor/ws-server/LICENSE)).

