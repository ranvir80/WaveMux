import assert from 'node:assert/strict'
import { PassThrough } from 'node:stream'
import { describe, it } from 'node:test'
import { DuckingController } from '../../playback/processing/DuckingController.ts'
import { applyEnvOverrides, timingSafeEqualString } from '../../utils.ts'
import {
  createVoiceConnection,
  FluxerVoiceTransport,
  MockVoiceTransport
} from '../index.ts'
import {
  parseVoiceFrameHeader,
  VOICE_FORMATS,
  VOICE_FRAME_OPS
} from '../voiceFrames.ts'
import { createVoiceRelay } from '../voiceRelay.ts'
import {
  PCM_BYTES_PER_FRAME,
  PCM_INT16_SAMPLES_PER_FRAME,
  PCM_SAMPLE_RATE,
  PcmFrameFramer
} from './framePacer.ts'

function makeSinePcm(frameCount: number, amplitude = 16000): Buffer {
  const samples = PCM_INT16_SAMPLES_PER_FRAME * frameCount
  const buf = new Int16Array(samples)
  for (let i = 0; i < samples / 2; i++) {
    const v = Math.round(
      Math.sin((2 * Math.PI * 440 * i) / PCM_SAMPLE_RATE) * amplitude
    )
    buf[i * 2] = v
    buf[i * 2 + 1] = v
  }
  return Buffer.from(buf.buffer)
}

function waitMs(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

describe('WaveMux regression suite', () => {
  it('1.1 PcmFrameFramer handles odd byteOffset Buffers without RangeError', () => {
    const framer = new PcmFrameFramer()
    const raw = makeSinePcm(2)
    const padded = Buffer.alloc(raw.length + 1)
    raw.copy(padded, 1)
    const oddView = padded.subarray(1)
    assert.equal(oddView.byteOffset % 2, 1)

    const frames = framer.push(oddView)
    assert.equal(frames.length, 2)
    assert.equal(frames[0]?.length, PCM_INT16_SAMPLES_PER_FRAME)
    assert.equal(frames[0]?.[1], raw.readInt16LE(2))

    // Also verify single-byte-shifted remainder across chunks.
    const f2 = new PcmFrameFramer()
    assert.equal(f2.push(oddView.subarray(0, 15)).length, 0)
    const out = f2.push(oddView.subarray(15))
    assert.equal(out.length, 2)
    assert.equal(out[0]?.[1], raw.readInt16LE(2))
  })

  it('1.2 voiceRelay forwards raw PCM frames without OpusDecoder and cleans up on detach', async () => {
    const sent: Buffer[] = []
    const relay = createVoiceRelay({
      enabled: true,
      format: 'pcm_s16le',
      sendFrame: (frame) => sent.push(frame)
    })
    assert.ok(relay)

    const receiveStream = new PassThrough()
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      { guildId: '100', userId: '200', transport: 'mock' },
      mock
    )
    conn.getSpeakStream = () => receiveStream
    relay.attach(conn, '100')

    conn.emit('speakStart', 'user-1', 42)
    const pcm = makeSinePcm(1, 10000)
    receiveStream.write(pcm)
    await waitMs(30)

    assert.ok(sent.length >= 2)
    const startHeader = parseVoiceFrameHeader(sent[0] as Buffer)
    const dataHeader = parseVoiceFrameHeader(sent[1] as Buffer)
    assert.equal(startHeader?.op, VOICE_FRAME_OPS.start)
    assert.equal(startHeader?.format, VOICE_FORMATS.pcm_s16le)
    assert.equal(dataHeader?.op, VOICE_FRAME_OPS.data)
    assert.equal(dataHeader?.format, VOICE_FORMATS.pcm_s16le)
    assert.equal(
      (sent[1] as Buffer).subarray(dataHeader?.payloadOffset ?? 0).length,
      PCM_BYTES_PER_FRAME
    )

    // Detach removes listeners and prevents further relayed frames.
    const countBeforeDetach = sent.length
    relay.detach(conn)
    receiveStream.write(pcm)
    await waitMs(20)
    assert.equal(sent.length, countBeforeDetach)
    conn.destroy()
  })

  it('1.2 DuckingController computes RMS directly on raw PCM streams', async () => {
    const duckedCalls: number[] = []
    const receiveStream = new PassThrough()
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      { guildId: '100', userId: '200', transport: 'mock' },
      mock
    )
    conn.getSpeakStream = () => receiveStream

    const controller = new DuckingController('100', {
      enabled: true,
      targetVolume: 0.25,
      duration: 200,
      curve: 'linear'
    })
    controller.setStreamControl({
      fadeTo: (vol) => duckedCalls.push(vol)
    })
    controller.attach(conn)
    conn.emit('speakStart', 'user-1', 9)

    // Loud 440Hz sine wave exceeds RMS_THRESHOLD (3500)
    receiveStream.write(makeSinePcm(2, 20000))
    await waitMs(30)

    assert.ok(duckedCalls.length >= 1)
    assert.ok((duckedCalls[0] ?? 1) < 1)

    controller.destroy()
    conn.destroy()
  })

  it('1.5 WaveMuxVoiceConnection drains queued frames before emitting idle and keeps live stats', async () => {
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043904',
        userId: '1489002100000043901',
        transport: 'mock'
      },
      mock
    )

    let idleSeenAtFrames = -1
    conn.on('playerStateChange', (_prev, next) => {
      if (next.status === 'idle' && next.reason === 'ended') {
        idleSeenAtFrames = mock.getSnapshot().framesReceived
      }
    })

    conn.voiceStateUpdate({
      session_id: 's1',
      channel_id: '1489002100000043905'
    })
    conn.voiceServerUpdate({ endpoint: 'wss://voice.local', token: 'tok-1' })
    await new Promise<void>((resolve) => conn.connect(resolve))

    const pcmStream = new PassThrough()
    // Listener attached immediately AFTER conn.play() must receive 'playing'.
    const playingSeen = new Promise<void>((resolve) => {
      conn.once('playerStateChange', (_prev, next) => {
        if (next.status === 'playing') resolve()
      })
    })
    conn.play({
      pcmStream,
      stream: pcmStream,
      setVolume() {},
      setFilters() {},
      destroy() {
        pcmStream.destroy()
      }
    })
    await playingSeen
    pcmStream.write(makeSinePcm(6))
    pcmStream.end()

    // Immediately after stream.end(), player must still be playing while draining.
    assert.equal(conn.playerState.status, 'playing')
    await waitMs(250)

    assert.equal(idleSeenAtFrames, 6)
    assert.equal(conn.statistics.packetsSent, 6)
    assert.equal(conn.statistics.packetsExpected, 6)
    conn.destroy()
  })

  it('1.5 cancelPlaybackTimers + unpause restarts the FramePacer', async () => {
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043904',
        userId: '1489002100000043901',
        transport: 'mock'
      },
      mock
    )
    conn.voiceStateUpdate({
      session_id: 's1',
      channel_id: '1489002100000043905'
    })
    conn.voiceServerUpdate({ endpoint: 'wss://voice.local', token: 'tok-1' })
    await new Promise<void>((resolve) => conn.connect(resolve))

    const pcmStream = new PassThrough()
    const playingSeen = new Promise<void>((resolve) => {
      conn.once('playerStateChange', (_prev, next) => {
        if (next.status === 'playing') resolve()
      })
    })
    conn.play({
      pcmStream,
      stream: pcmStream,
      setVolume() {},
      setFilters() {},
      destroy() {
        pcmStream.destroy()
      }
    })
    await playingSeen
    pcmStream.write(makeSinePcm(4))
    conn.cancelPlaybackTimers()
    conn.pause('test')
    const pausedFrames = mock.getSnapshot().framesReceived

    conn.unpause('test')
    await waitMs(160)
    assert.ok(mock.getSnapshot().framesReceived > pausedFrames)
    conn.destroy()
  })

  it('1.5 concurrent connect() calls only invoke latest callback', async () => {
    let resolveFirst: () => void = () => {}
    let calls = 0
    const slowTransport = new MockVoiceTransport()
    slowTransport.connect = async () => {
      calls++
      if (calls === 1) {
        await new Promise<void>((resolve) => {
          resolveFirst = resolve
        })
      }
    }

    const conn = createVoiceConnection(
      { guildId: '100', userId: '200', transport: 'mock' },
      slowTransport
    )
    conn.voiceStateUpdate({ session_id: 's1', channel_id: '300' })
    conn.voiceServerUpdate({ endpoint: 'wss://voice.local', token: 't1' })

    const fired: string[] = []
    conn.connect(() => fired.push('first'))
    conn.voiceServerUpdate({ endpoint: 'wss://voice.local', token: 't2' })
    conn.connect(() => fired.push('second'))

    await waitMs(20)
    resolveFirst()
    await waitMs(20)

    assert.deepEqual(fired, ['second'])
    conn.destroy()
  })

  it('1.6 applyEnvOverrides defaults to WAVEMUX_ prefix', () => {
    const prevHost = process.env.WAVEMUX_SERVER_HOST
    const prevPort = process.env.WAVEMUX_SERVER_PORT
    const prevCluster = process.env.WAVEMUX_CLUSTER_ENABLED
    process.env.WAVEMUX_SERVER_HOST = '127.0.0.1'
    process.env.WAVEMUX_SERVER_PORT = '4567'
    process.env.WAVEMUX_CLUSTER_ENABLED = 'false'

    try {
      const cfg: Record<string, unknown> = {
        server: { host: '0.0.0.0', port: 3000 },
        cluster: { enabled: true }
      }
      applyEnvOverrides(cfg)
      assert.deepEqual(cfg.server, { host: '127.0.0.1', port: 4567 })
      assert.deepEqual(cfg.cluster, { enabled: false })
    } finally {
      if (prevHost === undefined) delete process.env.WAVEMUX_SERVER_HOST
      else process.env.WAVEMUX_SERVER_HOST = prevHost
      if (prevPort === undefined) delete process.env.WAVEMUX_SERVER_PORT
      else process.env.WAVEMUX_SERVER_PORT = prevPort
      if (prevCluster === undefined) delete process.env.WAVEMUX_CLUSTER_ENABLED
      else process.env.WAVEMUX_CLUSTER_ENABLED = prevCluster
    }
  })

  it('1.7 timingSafeEqualString compares safely across lengths and empties', () => {
    assert.equal(timingSafeEqualString('secret123', 'secret123'), true)
    assert.equal(timingSafeEqualString('secret123', 'secret124'), false)
    assert.equal(timingSafeEqualString('short', 'very-long-password'), false)
    assert.equal(timingSafeEqualString('', ''), false)
    assert.equal(timingSafeEqualString(undefined, 'secret'), false)
    assert.equal(timingSafeEqualString('secret', null), false)
  })

  it('2.2 FluxerVoiceTransport validates endpoint URL format in connect() and updateCredentials()', async () => {
    const transport = new FluxerVoiceTransport()
    await assert.rejects(
      () =>
        transport.connect({
          endpoint: 'http://insecure.local',
          token: 'valid-token',
          sessionId: 's1',
          guildId: '1489002100000043904'
        }),
      /Invalid Fluxer voice endpoint URL/
    )
    // Seed existing credentials and verify updateCredentials enforces the exact same check.
    ;(transport as unknown as { credentials: unknown }).credentials = {
      endpoint: 'wss://valid.fluxer.local',
      token: 'old-token',
      sessionId: 's1',
      guildId: '1489002100000043904'
    }
    await assert.rejects(
      () => transport.updateCredentials({ endpoint: 'http://insecure.local' }),
      /Invalid Fluxer voice endpoint URL/
    )
  })

  it('voiceRelay handles async detach race and underlying source stream errors safely', async () => {
    const sent: Buffer[] = []
    const relay = createVoiceRelay({
      enabled: true,
      format: 'opus',
      sendFrame: (frame) => sent.push(frame)
    })
    assert.ok(relay)

    const receiveStream = new PassThrough()
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      { guildId: '101', userId: '201', transport: 'mock' },
      mock
    )
    conn.getSpeakStream = () => receiveStream
    relay.attach(conn, '101')

    // Trigger speakStart (awaits OpusEncoder) then detach immediately before it resolves.
    conn.emit('speakStart', 'user-race', 77)
    relay.detach(conn)
    await waitMs(40)
    assert.equal(sent.length, 0)

    // Verify source stream error handler is attached and doesn't crash process.
    relay.attach(conn, '101')
    conn.emit('speakStart', 'user-err', 88)
    await waitMs(30)
    receiveStream.emit('error', new Error('simulated remote read failure'))
    await waitMs(20)
    relay.detach(conn)
    conn.destroy()
  })

  it('backpressure pauses fast PCM source and resumes on low-water mark without dropping track', async () => {
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043904',
        userId: '1489002100000043901',
        transport: 'mock'
      },
      mock
    )
    conn.voiceStateUpdate({
      session_id: 's1',
      channel_id: '1489002100000043905'
    })
    conn.voiceServerUpdate({ endpoint: 'wss://voice.local', token: 'tok-1' })
    await new Promise<void>((resolve) => conn.connect(resolve))

    const pcmStream = new PassThrough()
    conn.play({
      pcmStream,
      stream: pcmStream,
      setVolume() {},
      setFilters() {},
      destroy() {
        pcmStream.destroy()
      }
    })

    // Write 55 frames in one burst (> maxBufferedFrames = 50): stream must pause.
    pcmStream.write(makeSinePcm(55))
    await waitMs(20)
    assert.equal(pcmStream.isPaused(), true)

    // After draining past low-water mark (25 frames ~ 500ms+), stream resumes automatically.
    await waitMs(700)
    assert.equal(pcmStream.isPaused(), false)

    conn.destroy()
  })
})
