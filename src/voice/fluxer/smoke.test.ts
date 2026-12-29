import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import http from 'node:http'
import net from 'node:net'
import { PassThrough } from 'node:stream'
import { describe, it } from 'node:test'
import { verifySnowflakeID } from '../../utils.ts'
import { WaveMuxWebSocketServer } from '../../vendor/ws-server/index.ts'
import {
  createVoiceConnection,
  FluxerVoiceTransport,
  MockVoiceTransport,
  resolveFluxerRoomName
} from '../index.ts'
import {
  PCM_BYTES_PER_FRAME,
  PCM_CHANNELS,
  PCM_INT16_SAMPLES_PER_FRAME,
  PCM_SAMPLE_RATE,
  PcmFrameFramer
} from './framePacer.ts'

function generateSinePcm(frameCount: number, freqHz = 440): Buffer {
  const totalSamples = PCM_INT16_SAMPLES_PER_FRAME * frameCount
  const pcm = new Int16Array(totalSamples)
  for (let i = 0; i < totalSamples / PCM_CHANNELS; i++) {
    const sample = Math.round(
      Math.sin((2 * Math.PI * freqHz * i) / PCM_SAMPLE_RATE) * 12000
    )
    pcm[i * 2] = sample
    pcm[i * 2 + 1] = sample
  }
  return Buffer.from(pcm.buffer)
}

function waitMs(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

describe('WaveMux Fluxer voice layer', () => {
  it('resolves Fluxer LiveKit room names accurately', () => {
    assert.equal(
      resolveFluxerRoomName({
        guildId: '1489002100000043904',
        channelId: '1489002100000043905'
      }),
      'guild_1489002100000043904_channel_1489002100000043905'
    )
    assert.equal(
      resolveFluxerRoomName({
        guildId: '1489002100000043904',
        channelId: '1489002100000043905',
        stageShard: 2
      }),
      'guild_1489002100000043904_channel_1489002100000043905_s2'
    )
    assert.equal(
      resolveFluxerRoomName({
        channelId: '1489002100000043999',
        isDm: true
      }),
      'dm_channel_1489002100000043999'
    )
    assert.equal(
      resolveFluxerRoomName({
        guildId: '1489002100000043904',
        channelId: '1489002100000043905',
        room: 'custom_fluxer_room'
      }),
      'custom_fluxer_room'
    )
  })

  it('validates Fluxer 64-bit decimal snowflake IDs', () => {
    assert.equal(verifySnowflakeID('1489002100000043904'), true)
    assert.equal(verifySnowflakeID('12345678901234567'), true)
    assert.equal(verifySnowflakeID('not-a-snowflake'), false)
    assert.equal(verifySnowflakeID('12345'), false)
  })

  it('frames unaligned s16le PCM chunks into 20ms Int16Array frames', () => {
    const framer = new PcmFrameFramer()
    const raw = generateSinePcm(3)
    const first = framer.push(raw.subarray(0, PCM_BYTES_PER_FRAME - 100))
    assert.equal(first.length, 0)
    const second = framer.push(raw.subarray(PCM_BYTES_PER_FRAME - 100))
    assert.equal(second.length, 3)
    assert.equal(second[0]?.length, PCM_INT16_SAMPLES_PER_FRAME)
  })

  it('rejects empty Fluxer endpoint/token cleanly before loading native FFI', async () => {
    const transport = new FluxerVoiceTransport()
    await assert.rejects(
      () =>
        transport.connect({
          endpoint: '   ',
          token: '',
          sessionId: 'sess-1',
          guildId: '1489002100000043904'
        }),
      /non-empty endpoint and token/
    )
  })

  it('smoke test: HTTP boot -> WS handshake -> Fluxer voice PATCH -> PCM egress -> token refresh -> teardown', async () => {
    const wsServer = new WaveMuxWebSocketServer()
    let receivedWsSession = false

    const server = http.createServer((req, res) => {
      if (req.url === '/v4/info') {
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'WaveMux-Api-Version': '4',
          IamWaveMux: 'true'
        })
        res.end(
          JSON.stringify({
            isWavemux: true,
            voice: { name: 'wavemux-fluxer-livekit' }
          })
        )
        return
      }
      res.writeHead(404)
      res.end()
    })

    server.on('upgrade', (req, socket, head) => {
      if (req.url !== '/v4/websocket') {
        socket.destroy()
        return
      }
      wsServer.handleUpgrade(
        req,
        socket as net.Socket,
        head,
        { 'WaveMux-Api-Version': '4', IamWaveMux: 'true' },
        (ws) => {
          receivedWsSession = true
          ws.send(JSON.stringify({ op: 'ready', sessionId: 'smoke-session' }))
        }
      )
    })

    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const addr = server.address() as net.AddressInfo

    try {
      // 1. Verify /v4/info headers and WaveMux branding
      const infoRes = await fetch(`http://127.0.0.1:${addr.port}/v4/info`)
      assert.equal(infoRes.status, 200)
      assert.equal(infoRes.headers.get('wavemux-api-version'), '4')
      assert.equal(infoRes.headers.get('iamwavemux'), 'true')
      const infoJson = (await infoRes.json()) as {
        isWavemux: boolean
        voice: { name: string }
      }
      assert.equal(infoJson.isWavemux, true)
      assert.equal(infoJson.voice.name, 'wavemux-fluxer-livekit')

      // 2. Verify vendored RFC 6455 WebSocket upgrade handshake
      const wsKey = crypto.randomBytes(16).toString('base64')
      const expectedAccept = crypto
        .createHash('sha1')
        .update(`${wsKey}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
        .digest('base64')

      const handshake = await new Promise<string>((resolve, reject) => {
        const client = net.connect(addr.port, '127.0.0.1', () => {
          client.write(
            [
              'GET /v4/websocket HTTP/1.1',
              `Host: 127.0.0.1:${addr.port}`,
              'Upgrade: websocket',
              'Connection: Upgrade',
              `Sec-WebSocket-Key: ${wsKey}`,
              'Sec-WebSocket-Version: 13',
              '',
              ''
            ].join('\r\n')
          )
        })
        let data = ''
        client.on('data', (chunk) => {
          data += chunk.toString('latin1')
          if (data.includes('\r\n\r\n')) {
            client.destroy()
            resolve(data)
          }
        })
        client.on('error', reject)
      })

      assert.match(handshake, /HTTP\/1\.1 101 Switching Protocols/)
      assert.ok(handshake.includes(`Sec-WebSocket-Accept: ${expectedAccept}`))
      assert.equal(receivedWsSession, true)

      // 3. Connect MockVoiceTransport via WaveMuxVoiceConnection and stream real PCM
      const mock = new MockVoiceTransport()
      const conn = createVoiceConnection(
        {
          guildId: '1489002100000043904',
          userId: '1489002100000043901',
          channelId: '1489002100000043905',
          transport: 'mock'
        },
        mock
      )

      let connectedCalled = false
      await new Promise<void>((resolve) => {
        conn.voiceStateUpdate({
          session_id: 'smoke-session',
          channel_id: '1489002100000043905'
        })
        conn.voiceServerUpdate({
          endpoint: 'wss://voice.fluxer.local',
          token: 'jwt-grant-v1'
        })
        conn.connect(() => {
          connectedCalled = true
          resolve()
        })
      })
      assert.equal(connectedCalled, true)

      const pcmStream = new PassThrough()
      const audioResource = {
        pcmStream,
        stream: pcmStream,
        setVolume() {},
        setFilters() {},
        destroy() {
          pcmStream.destroy()
        }
      }

      conn.play(audioResource)
      pcmStream.write(generateSinePcm(5))
      pcmStream.end()

      await waitMs(180)

      // 4. Token refresh (simulating Fluxer ~600s LiveKit grant rotation)
      await new Promise<void>((resolve) => {
        conn.voiceServerUpdate({
          endpoint: 'wss://voice.fluxer.local',
          token: 'jwt-grant-v2'
        })
        conn.connect(() => resolve())
      })

      await conn.setMute(true)
      await conn.setDeaf(true)
      conn.destroy()
      await waitMs(20)

      const snap = mock.getSnapshot()
      assert.equal(snap.framesReceived, 5)
      assert.equal(snap.samplesReceived, 5 * PCM_INT16_SAMPLES_PER_FRAME)
      assert.deepEqual(snap.tokenHistory, ['jwt-grant-v1', 'jwt-grant-v2'])
      assert.equal(snap.muted, true)
      assert.equal(snap.deafened, true)
      assert.equal(snap.state.status, 'disconnected')
      assert.equal(snap.disconnectCount, 1)
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }
  })
})
