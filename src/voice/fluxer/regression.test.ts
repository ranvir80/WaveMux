import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { PassThrough, Readable } from 'node:stream'
import { describe, it } from 'node:test'
import { parseUpdateManifest } from '../../bootstrap/updater/manifest.ts'
import { UpdateManager } from '../../bootstrap/updater/updater.ts'
import SessionManager from '../../managers/sessionManager.ts'
import { AudioMixer } from '../../playback/processing/AudioMixer.ts'
import { DuckingController } from '../../playback/processing/DuckingController.ts'
import { FadeTransformer } from '../../playback/processing/FadeTransformer.ts'
import { LoudnessNormalizer } from '../../playback/processing/LoudnessNormalizer.ts'
import { canPassthroughWebmOpus } from '../../playback/processing/OpusPassthrough.ts'
import { createAudioResource } from '../../playback/processing/streamProcessor.ts'
import { VolumeTransformer } from '../../playback/processing/VolumeTransformer.ts'
import { formatYouTubeHttpError } from '../../sources/youtube/common.ts'
import { LogSanitizer } from '../../utils/sanitizer.ts'
import { assertPublicHttpUrl, isBlockedIp } from '../../utils/urlSafety.ts'
import { applyEnvOverrides, timingSafeEqualString } from '../../utils.ts'
import {
  createVoiceConnection,
  createVoiceTransport,
  FluxerNewVoiceTransport,
  FluxerVoiceTransport,
  MockVoiceTransport,
  type VoiceTransport,
  type VoiceTransportState
} from '../index.ts'
import { isValidFluxerVoiceEndpoint } from '../types.ts'
import {
  parseVoiceFrameHeader,
  VOICE_FORMATS,
  VOICE_FRAME_OPS
} from '../voiceFrames.ts'
import { createVoiceRelay } from '../voiceRelay.ts'
import { buildAudioPublishOptions } from './FluxerVoiceTransport.ts'
import {
  FramePacer,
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
      if (next.status === 'idle' && next.reason === 'finished') {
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

  it('1.5 concurrent connect() calls transfer earlier callbacks to latest connect', async () => {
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

    assert.deepEqual(fired, ['first', 'second'])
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

  it('play() emits playing with reason "requested" to trigger player TrackStartEvent contract', async () => {
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043910',
        userId: '1489002100000043911',
        transport: 'mock'
      },
      mock
    )
    conn.voiceStateUpdate({
      session_id: 's1',
      channel_id: '1489002100000043912'
    })
    conn.voiceServerUpdate({ endpoint: 'wss://voice.local', token: 'tok-1' })
    await new Promise<void>((resolve) => conn.connect(resolve))

    const pcmStream = new PassThrough()
    const playingState = new Promise<{ status: string; reason?: string }>(
      (resolve) => {
        conn.once('playerStateChange', (_prev, next) => resolve(next))
      }
    )
    conn.play({
      pcmStream,
      stream: pcmStream,
      setVolume() {},
      setFilters() {},
      destroy() {
        pcmStream.destroy()
      }
    })
    const next = await playingState
    assert.equal(next.status, 'playing')
    assert.equal(next.reason, 'requested')
    conn.destroy()
  })

  it('play() with destroyed/missing stream emits idle with loadFailed instead of hanging', async () => {
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043920',
        userId: '1489002100000043921',
        transport: 'mock'
      },
      mock
    )
    const states: Array<{ status: string; reason?: string }> = []
    conn.on('playerStateChange', (_prev, next) => states.push(next))

    const destroyed = new PassThrough()
    destroyed.destroy()
    conn.play({
      pcmStream: destroyed,
      stream: destroyed,
      setVolume() {},
      setFilters() {},
      destroy() {}
    })
    assert.deepEqual(states, [{ status: 'idle', reason: 'loadFailed' }])
    conn.destroy()
  })

  it('connect() does not double-emit error when transport already reported failure via stateChange', async () => {
    let listener: ((state: VoiceTransportState, error?: Error) => void) | null =
      null
    const failingTransport: VoiceTransport = {
      async connect() {
        const err = new Error('livekit dns failure')
        listener?.(
          {
            status: 'failed',
            ping: 0,
            connected: false,
            room: 'r1',
            reason: err.message
          },
          err
        )
        throw err
      },
      async updateCredentials() {},
      async pushPcmFrame() {
        return true
      },
      async setMute() {},
      async setDeaf() {},
      async disconnect() {},
      getState: () => ({
        status: 'failed',
        ping: 0,
        connected: false,
        room: null
      }),
      onStateChange(cb) {
        listener = cb
        return () => {
          listener = null
        }
      }
    }

    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043930',
        userId: '1489002100000043931',
        transport: 'mock'
      },
      failingTransport
    )
    const errors: string[] = []
    conn.on('error', (err) => errors.push(err.message))
    conn.voiceStateUpdate({
      session_id: 's1',
      channel_id: '1489002100000043932'
    })
    conn.voiceServerUpdate({ endpoint: 'wss://voice.local', token: 'tok-1' })
    conn.connect()
    await waitMs(25)

    assert.deepEqual(errors, ['livekit dns failure'])
    conn.destroy()
  })

  it('forwards reconnect_circuit_breaker stateChange even when already disconnected', () => {
    const listeners = new Set<
      (state: VoiceTransportState, error?: Error) => void
    >()
    const emitState = (state: VoiceTransportState) => {
      for (const cb of listeners) cb(state)
    }
    const transport: VoiceTransport = {
      async connect() {},
      async updateCredentials() {},
      async pushPcmFrame() {
        return true
      },
      async setMute() {},
      async setDeaf() {},
      async disconnect() {},
      getState: () => ({
        status: 'disconnected',
        ping: 0,
        connected: false,
        room: null
      }),
      onStateChange(cb) {
        listeners.add(cb)
        return () => {
          listeners.delete(cb)
        }
      }
    }

    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043940',
        userId: '1489002100000043941',
        transport: 'mock'
      },
      transport
    )
    const seen: Array<{ status: string; reason?: string }> = []
    conn.on('stateChange', (_prev, next) => seen.push(next))

    emitState({
      status: 'disconnected',
      ping: 0,
      connected: false,
      room: null,
      reason: 'SERVER_SHUTDOWN'
    })
    emitState({
      status: 'disconnected',
      ping: 0,
      connected: false,
      room: null,
      reason: 'reconnect_circuit_breaker'
    })
    assert.deepEqual(seen, [
      { status: 'disconnected', reason: 'reconnect_circuit_breaker' }
    ])
    conn.destroy()
  })

  it('FramePacer.stop(true) ignores stale in-flight frame errors from a replaced track', async () => {
    let rejectFirst: ((err: Error) => void) | null = null
    const errors: string[] = []
    const pacer = new FramePacer({
      frameDurationMs: 10,
      onFrame: () =>
        new Promise<boolean>((_resolve, reject) => {
          if (!rejectFirst) rejectFirst = reject
        }),
      onError: (err) => errors.push(err.message)
    })

    pacer.enqueue(new Int16Array(1920))
    pacer.start()
    await waitMs(25)
    assert.ok(rejectFirst !== null)

    pacer.stop(true)
    ;(rejectFirst as (err: Error) => void)(new Error('stale frame failure'))
    await waitMs(15)

    assert.deepEqual(errors, [])
  })

  it('canPassthroughWebmOpus disables passthrough when outputFormat is pcm and allows it for opus', () => {
    const baseCtx = {
      isWebmOpus: true,
      returnPCM: false,
      isProtectedMode: false,
      enableCrossfade: false,
      enableAGC: false,
      hasSeekOrTrim: false,
      volume: 1.0,
      audioMixer: null
    }
    const pcmNode = {
      options: { playback: { voice: { outputFormat: 'pcm' } } }
    } as unknown as Parameters<typeof canPassthroughWebmOpus>[0]['nodelink']
    const opusNode = {
      options: { playback: { voice: { outputFormat: 'opus' } } }
    } as unknown as Parameters<typeof canPassthroughWebmOpus>[0]['nodelink']

    assert.equal(
      canPassthroughWebmOpus({ ...baseCtx, nodelink: pcmNode }),
      false
    )
    assert.equal(
      canPassthroughWebmOpus({ ...baseCtx, nodelink: opusNode }),
      true
    )
  })

  it('SessionManager.clearSessions() clears resumable timeout timers', () => {
    const sm = new SessionManager(
      {} as unknown as ConstructorParameters<typeof SessionManager>[0],
      null
    )
    let fired = false
    const timer = setTimeout(() => {
      fired = true
    }, 50)
    sm.resumableSessions.set('sess-1', {
      id: 'sess-1',
      timeoutFuture: timer
    } as unknown as Parameters<typeof sm.resumableSessions.set>[1])

    sm.clearSessions()
    assert.equal(sm.resumableCount, 0)
    assert.equal(fired, false)
  })

  it('FluxerVoiceTransport absorbs transient InvalidState captureFrame errors and escalates when sustained', async () => {
    const transport = new FluxerVoiceTransport()
    let cleared = 0
    let failCount = 2
    const internal = transport as unknown as {
      state: VoiceTransportState
      lk: { AudioFrame: new (...args: unknown[]) => unknown }
      audioSource: {
        captureFrame: () => Promise<void>
        clearQueue: () => void
      }
      pushPcmFrame: (
        frame: Int16Array,
        sampleRate: number,
        channels: number
      ) => Promise<void>
    }
    internal.state = {
      status: 'connected',
      ping: 10,
      connected: true,
      room: 'r1'
    }
    internal.lk = { AudioFrame: class {} }
    internal.audioSource = {
      async captureFrame() {
        if (failCount > 0) {
          failCount--
          throw new Error(
            'an RtcError occurred: InvalidState - failed to capture frame'
          )
        }
      },
      clearQueue() {
        cleared++
      }
    }

    const frame = new Int16Array(1920)
    await internal.pushPcmFrame(frame, 48000, 2)
    await internal.pushPcmFrame(frame, 48000, 2)
    await internal.pushPcmFrame(frame, 48000, 2)
    assert.equal(cleared, 2)

    // Sustained failure (25 consecutive frames) escalates cleanly.
    failCount = 30
    let escalated: Error | null = null
    for (let i = 0; i < 25; i++) {
      try {
        await internal.pushPcmFrame(frame, 48000, 2)
      } catch (err) {
        escalated = err as Error
        break
      }
    }
    assert.ok(escalated?.message.includes('InvalidState'))
  })

  it('gapless play() returns previous stream instead of new resource', () => {
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043950',
        userId: '1489002100000043951',
        transport: 'mock'
      },
      mock
    )
    const oldStream = new PassThrough()
    const newStream = new PassThrough()
    const oldRes = {
      pcmStream: oldStream,
      stream: oldStream,
      setVolume() {},
      setFilters() {},
      destroy() {
        oldStream.destroy()
      }
    }
    const newRes = {
      pcmStream: newStream,
      stream: newStream,
      setVolume() {},
      setFilters() {},
      destroy() {
        newStream.destroy()
      }
    }

    assert.equal(conn.play(oldRes), null)
    const returned = conn.play(newRes)
    assert.equal(returned, oldRes)
    assert.notEqual(returned, newRes)
    returned?.destroy()
    assert.equal(oldStream.destroyed, true)
    assert.equal(newStream.destroyed, false)
    conn.destroy()
  })

  it('empty 0-byte stream ends in idle/finished and never gets stuck in playing', async () => {
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043960',
        userId: '1489002100000043961',
        transport: 'mock'
      },
      mock
    )
    conn.voiceStateUpdate({
      session_id: 's1',
      channel_id: '1489002100000043962'
    })
    conn.voiceServerUpdate({ endpoint: 'wss://voice.local', token: 'tok-1' })
    await new Promise<void>((resolve) => conn.connect(resolve))

    const empty = new PassThrough()
    conn.play({
      pcmStream: empty,
      stream: empty,
      setVolume() {},
      setFilters() {},
      destroy() {
        empty.destroy()
      }
    })
    empty.end()
    await waitMs(40)

    assert.deepEqual(conn.playerState, { status: 'idle', reason: 'finished' })
    conn.unpause('requested')
    assert.deepEqual(conn.playerState, { status: 'idle', reason: 'finished' })
    conn.destroy()
  })

  it('FramePacer backpressure signals false without dropping frames at maxBufferedFrames', () => {
    const pacer = new FramePacer({
      maxBufferedFrames: 5,
      onFrame: async () => true
    })
    const results: boolean[] = []
    for (let i = 0; i < 8; i++) {
      results.push(pacer.enqueue(new Int16Array(1920)))
    }
    assert.equal(results[3], true)
    assert.equal(results[4], false)
    assert.equal(pacer.stats.framesDropped, 0)
    assert.equal(pacer.queuedCount, 8)
  })

  it('FluxerVoiceTransport.setMute(true) handles closed audioSource without throwing and pushPcmFrame returns false when disconnected', async () => {
    const transport = new FluxerVoiceTransport()
    const internal = transport as unknown as {
      audioSource: { clearQueue: () => void }
    }
    internal.audioSource = {
      clearQueue() {
        throw new Error('source closed')
      }
    }
    await transport.setMute(true)
    const sent = await transport.pushPcmFrame(new Int16Array(1920), 48000, 2)
    assert.equal(sent, false)
  })

  it('assertPublicHttpUrl blocks loopback, link-local metadata, private, and IPv6 local targets', async () => {
    const blocked = [
      'http://127.0.0.1:13999/version',
      'http://localhost:3000/v4/info',
      'http://169.254.169.254/latest/meta-data/',
      'http://10.0.0.1/secret',
      'http://192.168.1.1/admin',
      'http://[::1]:3000/',
      'http://[::ffff:127.0.0.1]/',
      'file:///etc/passwd'
    ]
    for (const url of blocked) {
      await assert.rejects(() => assertPublicHttpUrl(url))
    }
  })

  it('http1makeRequest disableRedirects stops auto-following 302 redirects', async () => {
    const http = await import('node:http')
    const { http1makeRequest } = await import('../../utils.ts')
    let secretHit = false
    const server = http.createServer((req, res) => {
      if (req.url === '/secret') {
        secretHit = true
        res.writeHead(200)
        res.end('nope')
        return
      }
      res.writeHead(302, { Location: '/secret' })
      res.end()
    })
    await new Promise<void>((resolve) =>
      server.listen(0, '127.0.0.1', () => resolve())
    )
    try {
      const addr = server.address() as { port: number }
      const res = await http1makeRequest(
        `http://127.0.0.1:${addr.port}/start`,
        {
          method: 'GET',
          disableRedirects: true
        }
      )
      assert.equal(res.statusCode, 302)
      assert.equal(res.headers?.location, '/secret')
      assert.equal(secretHit, false)
    } finally {
      server.closeAllConnections?.()
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }
  })

  it('WaveMuxVoiceConnection Opus fallback attaches error listener on encodedStream', () => {
    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043970',
        userId: '1489002100000043971',
        transport: 'mock'
      },
      mock
    )
    const encoded = new PassThrough()
    conn.play({
      stream: encoded,
      setVolume() {},
      setFilters() {},
      destroy() {
        encoded.destroy()
      }
    })
    assert.ok(encoded.listenerCount('error') >= 1)
    conn.destroy()
    assert.equal(encoded.listenerCount('error'), 0)
  })

  it('real WAV audio pipeline E2E: createAudioResource -> Filters/Flow -> WaveMuxVoiceConnection -> MockVoiceTransport', async () => {
    const pcm = makeSinePcm(8, 12000)
    const wavHeader = Buffer.alloc(44)
    wavHeader.write('RIFF', 0)
    wavHeader.writeUInt32LE(36 + pcm.length, 4)
    wavHeader.write('WAVE', 8)
    wavHeader.write('fmt ', 12)
    wavHeader.writeUInt32LE(16, 16)
    wavHeader.writeUInt16LE(1, 20)
    wavHeader.writeUInt16LE(2, 22)
    wavHeader.writeUInt32LE(48000, 24)
    wavHeader.writeUInt32LE(48000 * 2 * 2, 28)
    wavHeader.writeUInt16LE(4, 32)
    wavHeader.writeUInt16LE(16, 34)
    wavHeader.write('data', 36)
    wavHeader.writeUInt32LE(pcm.length, 40)
    const wavBuffer = Buffer.concat([wavHeader, pcm])

    const mockNodeLink = {
      options: {
        playback: {
          voice: { outputFormat: 'pcm' },
          audio: { resamplingQuality: 'fastest', processingMode: 'legacy' }
        }
      },
      extensions: { audioInterceptors: [] }
    } as unknown as Parameters<typeof createAudioResource>[3]

    const resource = createAudioResource(
      '1489002100000043980',
      Readable.from(wavBuffer),
      'audio/wav',
      mockNodeLink,
      {},
      0.8,
      null,
      false,
      false,
      false
    )
    assert.ok(resource.pcmStream)

    const mock = new MockVoiceTransport()
    const conn = createVoiceConnection(
      {
        guildId: '1489002100000043980',
        userId: '1489002100000043981',
        transport: 'mock'
      },
      mock
    )
    conn.voiceStateUpdate({
      session_id: 's1',
      channel_id: '1489002100000043982'
    })
    conn.voiceServerUpdate({ endpoint: 'wss://voice.local', token: 'tok-1' })
    await new Promise<void>((resolve) => conn.connect(resolve))

    const finished = new Promise<{ status: string; reason?: string }>(
      (resolve, reject) => {
        // Keep the event loop alive while FramePacer's unref'd timer drains the decoded frames.
        const keepAlive = setTimeout(() => {
          reject(new Error('Timed out waiting for WAV pipeline drain'))
        }, 3000)
        conn.on('playerStateChange', (_prev, next) => {
          if (next.status === 'idle' && next.reason === 'finished') {
            clearTimeout(keepAlive)
            resolve(next)
          }
        })
      }
    )

    conn.play(resource)
    const endState = await finished
    assert.deepEqual(endState, { status: 'idle', reason: 'finished' })
    assert.ok(mock.getSnapshot().framesReceived >= 8)
    resource.destroy()
    conn.destroy()
  })

  it('UpdateManager.acquireLock() is atomic under concurrent callers', async () => {
    const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'wavemux-lock-'))
    try {
      const updater = new UpdateManager(tmpDir)
      const [a, b] = await Promise.all([
        updater.acquireLock(),
        updater.acquireLock()
      ])
      assert.equal(Number(a) + Number(b), 1)
      await updater.releaseLock()
      assert.equal(await updater.acquireLock(), true)
      await updater.releaseLock()
    } finally {
      await fs.rm(tmpDir, { recursive: true, force: true })
    }
  })

  it('buildAudioPublishOptions disables DTX/RED and sets stereo music bitrate', async () => {
    const lk = await import('@livekit/rtc-node')
    const opts = buildAudioPublishOptions(lk)
    assert.equal(opts.source, lk.TrackSource.SOURCE_MICROPHONE)
    assert.equal(opts.dtx, false)
    assert.equal(opts.red, false)
    assert.equal(opts.audioEncoding?.maxBitrate, 256_000n)
  })

  it('FramePacer keeps frames queued during transient in-flight saturation without dropping them', async () => {
    const delivered: number[] = []
    const resolvers: Array<() => void> = []
    const pacer = new FramePacer({
      frameDurationMs: 5,
      maxInFlight: 1,
      maxBufferedFrames: 10,
      onFrame: (pcm) => {
        delivered.push(pcm[0] ?? -1)
        return new Promise<boolean>((resolve) => {
          resolvers.push(() => resolve(true))
        })
      }
    })

    for (let i = 1; i <= 3; i++) {
      const frame = new Int16Array(1920)
      frame[0] = i
      pacer.enqueue(frame)
    }

    pacer.start()
    await waitMs(25)
    assert.deepEqual(delivered, [1])
    assert.equal(pacer.stats.framesDropped, 0)
    assert.equal(pacer.queuedCount, 2)

    while (delivered.length < 3) {
      const release = resolvers.shift()
      if (release) release()
      await waitMs(15)
    }
    for (const release of resolvers.splice(0)) {
      release()
    }
    pacer.stop(true)

    assert.deepEqual(delivered, [1, 2, 3])
    assert.equal(pacer.stats.framesDropped, 0)
  })

  it('VolumeTransformer rounds samples and keeps stereo L/R gain identical during fades', () => {
    const vt = new VolumeTransformer({
      sampleRate: 48000,
      channels: 2,
      volume: 1,
      fadeDurationMs: 100,
      lookaheadMs: 0,
      enableAGC: false
    })
    vt.setVolume(0.5)
    const input = Buffer.alloc(16)
    for (let i = 0; i < 8; i++) {
      input.writeInt16LE(1001, i * 2)
    }
    const out = vt.process(input)
    for (let f = 0; f < 4; f++) {
      const left = out.readInt16LE(f * 4)
      const right = out.readInt16LE(f * 4 + 2)
      assert.equal(left, right)
    }
    vt.destroy()

    const rounder = new VolumeTransformer({
      sampleRate: 48000,
      channels: 2,
      volume: 0.5,
      fadeDurationMs: 0,
      lookaheadMs: 1,
      enableAGC: false
    })
    const buf = Buffer.alloc(480 * 2)
    for (let i = 0; i < 480; i++) buf.writeInt16LE(3, i * 2)
    rounder.process(buf)
    const flushed = rounder.process(Buffer.alloc(480 * 2))
    assert.equal(flushed.readInt16LE(0), 2)
    rounder.destroy()
  })

  it('FadeTransformer keeps stereo L/R gain identical and rounds s16le samples', () => {
    const fade = new FadeTransformer({
      sampleRate: 48000,
      channels: 2,
      volume: 1
    })
    fade.fadeTo(0.5, 1, 'linear')
    const input = Buffer.alloc(16)
    for (let i = 0; i < 8; i++) input.writeInt16LE(1001, i * 2)
    const out = fade.process(input)
    for (let f = 0; f < 4; f++) {
      assert.equal(out.readInt16LE(f * 4), out.readInt16LE(f * 4 + 2))
    }
    fade.setGain(0.5)
    const single = Buffer.alloc(4)
    single.writeInt16LE(3, 0)
    single.writeInt16LE(3, 2)
    const rounded = fade.process(single)
    assert.equal(rounded.readInt16LE(0), 2)
    assert.equal(rounded.readInt16LE(2), 2)
  })

  it('AudioMixer.mixBuffers returns aligned output and rounds layer contributions', () => {
    const mixer = new AudioMixer({ enabled: true })
    const main = Buffer.alloc(8)
    main.writeInt16LE(100, 0)
    main.writeInt16LE(-100, 2)
    const layer = Buffer.alloc(8)
    layer.writeInt16LE(3, 0)
    layer.writeInt16LE(-3, 2)
    const mixed = mixer.mixBuffers(
      main,
      new Map([['l1', { buffer: layer, volume: 0.5 }]])
    )
    assert.equal(mixed.byteOffset % 2, 0)
    assert.equal(mixed.readInt16LE(0), 102)
    assert.equal(mixed.readInt16LE(2), -101)
    mixer.destroy()
  })

  it('LoudnessNormalizer.process ignores trailing partial frame samples', () => {
    const norm = new LoudnessNormalizer({ sampleRate: 48000, channels: 2 })
    const view = new Int16Array([1000, -1000, 32000])
    assert.doesNotThrow(() => norm.process(view))
    assert.equal(view[2], 32000)
    norm.destroy()
  })

  it('formatYouTubeHttpError summarizes IP blocks, titles, and API messages safely', () => {
    assert.match(
      formatYouTubeHttpError(
        'youtube',
        403,
        '<html><title>Sorry...</title><p>sending automated queries</p></html>'
      ),
      /403.*automated-query IP block/
    )
    assert.equal(
      formatYouTubeHttpError(
        'youtube',
        503,
        '<html><title>Service Unavailable</title></html>'
      ),
      'Failed to load results from youtube. Status: 503 (Service Unavailable)'
    )
    assert.equal(
      formatYouTubeHttpError('youtube', 400, { error: { message: 'Bad key' } }),
      'Failed to load results from youtube. Status: 400 (Bad key)'
    )
    assert.equal(
      formatYouTubeHttpError('youtube', 403, undefined),
      'Failed to load results from youtube. Status: 403'
    )
  })

  it('isBlockedIp blocks IPv4-mapped, IPv4-compatible, NAT64, 6to4, and Teredo loopback/private IPv6', () => {
    for (const ip of [
      '0:0:0:0:0:ffff:7f00:1',
      '::127.0.0.1',
      '64:ff9b::127.0.0.1',
      '64:ff9b:1::1',
      '2002:7f00:0001::',
      '2001::1'
    ]) {
      assert.equal(isBlockedIp(ip), true, `expected ${ip} to be blocked`)
    }
    assert.equal(isBlockedIp('2001:4860:4860::8888'), false)
    assert.equal(isBlockedIp('8.8.8.8'), false)
  })

  it('LogSanitizer redacts refresh_token/accessToken and preserves ::1', () => {
    const sanitizer = new LogSanitizer()
    const out = sanitizer.sanitize(
      'refresh_token=secret123 accessToken=tok456 peer=::1 ok'
    )
    assert.equal(out.includes('secret123'), false)
    assert.equal(out.includes('tok456'), false)
    assert.equal(out.includes('::1'), true)
  })

  it('parseUpdateManifest validates commit hex and HTTPS URLs', () => {
    assert.equal(
      parseUpdateManifest({
        version: '1.0.1',
        commit: '../evil',
        url: 'https://github.com/ranvir80/wavemux/archive/main.tar.gz'
      }),
      null
    )
    assert.equal(
      parseUpdateManifest({
        version: '1.0.1',
        commit: 'deadbeef',
        url: 'http://example.com/update.tar.gz'
      }),
      null
    )
    const valid = parseUpdateManifest({
      version: '1.0.1',
      commit: 'deadbeef1234',
      url: 'https://github.com/ranvir80/wavemux/archive/main.tar.gz'
    })
    assert.equal(valid?.commit, 'deadbeef1234')
  })

  it('FluxerVoiceTransport fails fast for p2p and fluxer_voice before loading LiveKit FFI', async () => {
    const transport = new FluxerVoiceTransport()
    await assert.rejects(
      () =>
        transport.connect({
          endpoint: 'wss://voice.fluxer.local',
          token: 'tok-1',
          sessionId: 'sess-1',
          guildId: '1489002100000043904',
          p2p: true
        }),
      /Peer-to-peer \(p2p\)/
    )
    await assert.rejects(
      () =>
        transport.connect({
          endpoint: 'wss://voice.fluxer.local',
          token: 'tok-1',
          sessionId: 'sess-1',
          guildId: '1489002100000043904',
          backend: 'fluxer_voice'
        }),
      /fluxer_voice QUIC\/DAVE backend is not yet supported/
    )
  })

  it('WaveMuxVoiceConnection forwards connectionId and backend to transport credentials', async () => {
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
    conn.voiceServerUpdate({
      endpoint: 'wss://voice.fluxer.local',
      token: 'tok-1',
      connection_id: 'conn-abc',
      backend: 'livekit'
    })
    await new Promise<void>((resolve) => conn.connect(resolve))
    const snap = mock.getSnapshot()
    assert.equal(snap.credentials?.connectionId, 'conn-abc')
    assert.equal(snap.credentials?.backend, 'livekit')

    conn.voiceServerUpdate({
      endpoint: 'wss://voice.fluxer.local',
      token: 'tok-1',
      connection_id: 'conn-xyz',
      backend: 'livekit'
    })
    await new Promise<void>((resolve) => conn.connect(resolve))
    assert.equal(mock.getSnapshot().credentials?.connectionId, 'conn-xyz')
    conn.destroy()
  })

  it('createVoiceTransport selects FluxerNewVoiceTransport for fluxer-voice and validates credentials', async () => {
    const t = createVoiceTransport({
      guildId: '1489002100000043904',
      userId: '1489002100000043901',
      transport: 'fluxer-voice'
    })
    assert.ok(t instanceof FluxerNewVoiceTransport)
    assert.equal(
      createVoiceTransport({
        guildId: '1489002100000043904',
        userId: '1489002100000043901',
        transport: 'fluxer'
      }) instanceof FluxerVoiceTransport,
      true
    )

    assert.equal(isValidFluxerVoiceEndpoint('ferret.iad.fluxer.media'), true)
    assert.equal(isValidFluxerVoiceEndpoint('https://voice.fluxer.local'), true)
    assert.equal(isValidFluxerVoiceEndpoint('wss://voice.fluxer.local'), true)
    assert.equal(isValidFluxerVoiceEndpoint(''), false)
    assert.equal(isValidFluxerVoiceEndpoint('ftp://voice.fluxer.local'), false)

    await assert.rejects(
      () =>
        t.connect({
          endpoint: 'voice.fluxer.local',
          token: 'tok-1',
          sessionId: 'sess-1',
          guildId: '1489002100000043904',
          backend: 'fluxer_voice'
        }),
      /requires connectionId/
    )
    await assert.rejects(
      () =>
        t.connect({
          endpoint: 'voice.fluxer.local',
          token: 'tok-1',
          sessionId: 'sess-1',
          guildId: '1489002100000043904',
          connectionId: 'conn-1',
          p2p: true
        }),
      /Peer-to-peer \(p2p\)/
    )
    await assert.rejects(
      () =>
        t.connect({
          endpoint: 'ftp://voice.fluxer.local',
          token: 'tok-1',
          sessionId: 'sess-1',
          guildId: '1489002100000043904',
          connectionId: 'conn-1',
          backend: 'fluxer_voice'
        }),
      /Invalid fluxer_voice endpoint/
    )
  })

  it('AdmissionManager._resolveCost rejects non-positive and non-finite custom costs', async () => {
    const { default: AdmissionManager } = await import(
      '../../managers/admissionManager.ts'
    )
    const mgr = new AdmissionManager(
      {} as never,
      {
        enabled: true,
        operationCosts: {
          PLAYER_PLAY: -10,
          PLAYER_STOP: 0,
          PLAYER_SEEK: Number.NaN,
          PLAYER_VOLUME: 2.9
        }
      } as never
    )
    const resolveCost = (
      mgr as unknown as { _resolveCost: (op: string) => number }
    )._resolveCost.bind(mgr)
    assert.equal(resolveCost('PLAYER_PLAY'), 4)
    assert.equal(resolveCost('PLAYER_STOP'), 1)
    assert.equal(resolveCost('PLAYER_SEEK'), 2)
    assert.equal(resolveCost('PLAYER_VOLUME'), 2)
  })
})
