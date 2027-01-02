import { EventEmitter } from 'node:events'
import type { Readable } from 'node:stream'
import { EndReasons } from '../constants.ts'
import { Decoder as OpusDecoder } from '../playback/opus/Opus.ts'
import { logger } from '../utils.ts'
import { FluxerNewVoiceTransport } from './fluxer/FluxerNewVoiceTransport.ts'
import {
  FluxerVoiceTransport,
  type FluxerVoiceTransportOptions
} from './fluxer/FluxerVoiceTransport.ts'
import {
  FramePacer,
  PCM_CHANNELS,
  PCM_SAMPLE_RATE,
  PcmFrameFramer
} from './fluxer/framePacer.ts'
import { MockVoiceTransport } from './mock/MockVoiceTransport.ts'
import type {
  FluxerVoiceBackend,
  VoiceAudioStream,
  VoiceConnection,
  VoiceConnectionOptions,
  VoiceConnectionState,
  VoiceCredentials,
  VoicePlayerState,
  VoiceStatistics,
  VoiceTransport,
  VoiceTransportState
} from './types.ts'

export class WaveMuxVoiceConnection
  extends EventEmitter
  implements VoiceConnection
{
  public readonly guildId: string
  public readonly userId: string
  public channelId?: string | null
  public room?: string | null
  public ping = 0
  public audioStream: VoiceAudioStream | null = null
  public playerState: VoicePlayerState = { status: 'idle' }
  public voiceServer: { token: string; endpoint: string } | null = null
  public stuckTimeout = 35000
  public readonly statistics: VoiceStatistics = {
    packetsExpected: 0,
    packetsSent: 0,
    packetsLost: 0
  }
  public readonly ssrcs = new Map<number, { stream?: Readable }>()

  public readonly transport: VoiceTransport
  private sessionId: string | null = null
  private connectionId: string | null = null
  private backend: FluxerVoiceBackend | undefined
  private p2p: boolean | undefined
  private selfMute: boolean
  private selfDeaf: boolean
  private connState: VoiceConnectionState = { status: 'disconnected' }
  private readonly framer = new PcmFrameFramer()
  private readonly pacer: FramePacer
  private streamSource: Readable | null = null
  private opusSourceStream: Readable | null = null
  private opusFallbackDecoder: OpusDecoder | null = null
  private readonly unbinders: Array<() => void> = []
  private connectEpoch = 0
  private playEpoch = 0
  private pendingPlayEmit = false
  private inputEnded = false
  private transportErrorEpoch = -1
  private sourcePausedForBackpressure = false
  private pendingConnectCallbacks: Array<() => void> = []
  private destroyed = false

  private readonly onDataHandler = (chunk: Buffer): void => {
    if (this.destroyed || !Buffer.isBuffer(chunk) || chunk.length === 0) return
    const frames = this.framer.push(chunk)
    let hasRoom = true
    for (const frame of frames) {
      if (!this.pacer.enqueue(frame)) {
        hasRoom = false
      }
    }
    if (!hasRoom && this.streamSource && !this.sourcePausedForBackpressure) {
      this.sourcePausedForBackpressure = true
      this.streamSource.pause()
    }
    this.syncStats()
  }

  private readonly onEndHandler = (): void => {
    if (this.destroyed || this.inputEnded) return
    this.inputEnded = true
    if (this.streamSource) {
      this.streamSource.off('end', this.onEndHandler)
      this.streamSource.off('close', this.onEndHandler)
    }
    const tail = this.framer.flush(true)
    if (tail) this.pacer.enqueue(tail)
    logger(
      'debug',
      'Voice',
      `Input stream ended for guild ${this.guildId} (queued=${this.pacer.queuedCount}, sent=${this.pacer.stats.framesSent}, dropped=${this.pacer.stats.framesDropped})`
    )
    this.pacer.markInputEnded()
  }

  private readonly onStreamErrorHandler = (err: Error): void => {
    if (this.destroyed) return
    logger(
      'warn',
      'Voice',
      `Audio stream error for guild ${this.guildId}: ${err.message}`
    )
    this.stop(EndReasons.LOAD_FAILED)
  }

  constructor(options: VoiceConnectionOptions, transport: VoiceTransport) {
    super()
    this.guildId = options.guildId
    this.userId = options.userId
    this.channelId = options.channelId ?? null
    this.room = options.room ?? null
    this.selfMute = Boolean(options.selfMute)
    this.selfDeaf = Boolean(options.selfDeaf)
    this.transport = transport

    this.pacer = new FramePacer({
      stuckTimeoutMs: this.stuckTimeout,
      onFrame: (pcm, sampleRate, channels) =>
        this.transport.pushPcmFrame(pcm, sampleRate, channels),
      onStuck: () => {
        if (!this.destroyed && this.playerState.status === 'playing') {
          this.emit('stuck')
        }
      },
      onError: (err) => {
        if (!this.destroyed) {
          this.emit('error', err)
        }
      },
      onDrain: () => {
        this.syncStats()
        const hadPendingPlay = this.pendingPlayEmit
        this.pendingPlayEmit = false
        this.detachStreamSource()
        this.audioStream = null
        if (
          !this.destroyed &&
          (this.playerState.status !== 'idle' || hadPendingPlay)
        ) {
          this.setPlayerState({ status: 'idle', reason: EndReasons.FINISHED })
        }
      },
      onLowWater: () => {
        if (
          this.sourcePausedForBackpressure &&
          this.streamSource &&
          !this.streamSource.destroyed &&
          !this.destroyed
        ) {
          this.sourcePausedForBackpressure = false
          this.streamSource.resume()
        }
      },
      onStats: () => {
        this.syncStats()
      }
    })

    this.unbinders.push(
      transport.onStateChange((state, err) =>
        this.handleTransportState(state, err)
      )
    )
    if (transport.onSpeakStart) {
      this.unbinders.push(
        transport.onSpeakStart((userId, streamId) => {
          const stream = transport.getSpeakStream?.(streamId) ?? undefined
          this.ssrcs.set(streamId, { stream })
          this.emit('speakStart', userId, streamId)
        })
      )
    }
    if (transport.onSpeakEnd) {
      this.unbinders.push(
        transport.onSpeakEnd((userId, streamId) => {
          this.ssrcs.delete(streamId)
          this.emit('speakEnd', userId, streamId)
        })
      )
    }
  }

  voiceStateUpdate(state: {
    session_id: string
    channel_id?: string | null
    self_mute?: boolean
    self_deaf?: boolean
  }): void {
    this.sessionId = state.session_id
    if (state.channel_id !== undefined) {
      this.channelId = state.channel_id
    }
    if (state.self_mute !== undefined) {
      this.selfMute = state.self_mute
      void this.transport.setMute(this.selfMute).catch((err: unknown) => {
        logger(
          'warn',
          'Voice',
          `Failed to apply selfMute for guild ${this.guildId}: ${err instanceof Error ? err.message : String(err)}`
        )
      })
    }
    if (state.self_deaf !== undefined) {
      this.selfDeaf = state.self_deaf
      void this.transport.setDeaf(this.selfDeaf).catch((err: unknown) => {
        logger(
          'warn',
          'Voice',
          `Failed to apply selfDeaf for guild ${this.guildId}: ${err instanceof Error ? err.message : String(err)}`
        )
      })
    }
  }

  voiceServerUpdate(update: {
    token: string
    endpoint: string
    channel_id?: string | null
    room?: string | null
    connection_id?: string | null
    backend?: FluxerVoiceBackend
    p2p?: boolean
  }): void {
    this.voiceServer = { token: update.token, endpoint: update.endpoint }
    if (update.channel_id !== undefined) {
      this.channelId = update.channel_id
    }
    if (update.room !== undefined) {
      this.room = update.room
    }
    if (update.connection_id !== undefined) {
      this.connectionId = update.connection_id
    }
    if (update.backend !== undefined) {
      this.backend = update.backend
    }
    if (update.p2p !== undefined) {
      this.p2p = update.p2p
    }
  }

  connect(callback?: () => void): void {
    if (this.destroyed) return
    if (!this.voiceServer?.endpoint || !this.voiceServer?.token) {
      return
    }

    const epoch = ++this.connectEpoch
    if (callback) {
      this.pendingConnectCallbacks.push(callback)
    }

    const creds: VoiceCredentials = {
      endpoint: this.voiceServer.endpoint,
      token: this.voiceServer.token,
      sessionId: this.sessionId || `${this.guildId}-${this.userId}`,
      guildId: this.guildId,
      channelId: this.channelId ?? null,
      room: this.room ?? null,
      connectionId: this.connectionId ?? null,
      backend: this.backend,
      p2p: this.p2p,
      selfMute: this.selfMute,
      selfDeaf: this.selfDeaf
    }

    const current = this.transport.getState()
    const promise =
      current.connected && current.room
        ? this.transport.updateCredentials(creds)
        : this.transport.connect(creds)

    void promise
      .then(() => {
        if (this.destroyed || epoch !== this.connectEpoch) {
          return
        }
        const callbacks = this.pendingConnectCallbacks.splice(0)
        for (const cb of callbacks) cb()
      })
      .catch((err: unknown) => {
        if (this.destroyed || epoch !== this.connectEpoch) return
        this.pendingConnectCallbacks.length = 0
        if (this.transportErrorEpoch === epoch) return
        this.emit('error', err instanceof Error ? err : new Error(String(err)))
      })
  }

  play(resource: unknown): VoiceAudioStream | null {
    if (this.destroyed || !resource || typeof resource !== 'object') return null

    const previousStream = this.audioStream
    const playEpoch = ++this.playEpoch
    this.inputEnded = false
    this.pendingPlayEmit = false
    this.detachStreamSource()
    this.framer.reset()
    this.pacer.stop(true)
    this.transport.clearQueue?.()
    this.sourcePausedForBackpressure = false

    const candidate = resource as VoiceAudioStream
    this.audioStream = candidate

    // Prefer direct PCM stream (zero double-transcode into LiveKit AudioSource).
    let input: Readable | null = null
    const pcmStream = candidate.pcmStream
    const encodedStream = candidate.stream ?? null
    if (pcmStream && !pcmStream.destroyed) {
      input = pcmStream
    } else if (encodedStream && !encodedStream.destroyed) {
      // Opus passthrough or legacy resource: decode Opus packets to s16le PCM.
      try {
        const decoder = new OpusDecoder({
          rate: PCM_SAMPLE_RATE,
          channels: PCM_CHANNELS
        })
        decoder.on('error', this.onStreamErrorHandler)
        encodedStream.once('error', this.onStreamErrorHandler)
        this.opusSourceStream = encodedStream
        this.opusFallbackDecoder = decoder
        encodedStream.pipe(decoder)
        input = decoder
      } catch (err) {
        this.audioStream = null
        this.emit(
          'error',
          err instanceof Error
            ? err
            : new Error(
                `Failed to decode Opus stream for LiveKit egress: ${String(err)}`
              )
        )
        return previousStream
      }
    }

    if (!input) {
      this.audioStream = null
      this.setPlayerState({ status: 'idle', reason: EndReasons.LOAD_FAILED })
      return previousStream
    }

    this.streamSource = input
    input.on('data', this.onDataHandler)
    input.once('end', this.onEndHandler)
    input.once('close', this.onEndHandler)
    input.once('error', this.onStreamErrorHandler)

    this.pendingPlayEmit = true
    this.pacer.start()
    // Emit 'playing' asynchronously with reason 'requested' to match player._onPlay()
    // expectations (TrackStartEvent, fading, paused-on-start, and waitEvent ordering).
    setImmediate(() => {
      if (this.destroyed || playEpoch !== this.playEpoch) return
      if (!this.pendingPlayEmit || this.inputEnded) return
      if (this.audioStream !== candidate) return
      this.pendingPlayEmit = false
      this.setPlayerState({ status: 'playing', reason: 'requested' })
    })
    return previousStream
  }

  cancelPlaybackTimers(): void {
    this.pacer.stop(false)
  }

  stop(reason: string = EndReasons.STOPPED): void {
    this.playEpoch++
    this.pacer.stop(true)
    this.transport.clearQueue?.()
    this.framer.reset()
    this.detachStreamSource()
    this.audioStream = null
    this.syncStats()
    const isTerminalReason =
      reason === EndReasons.STOPPED ||
      reason === EndReasons.FINISHED ||
      reason === EndReasons.LOAD_FAILED
    if (
      this.playerState.status !== 'idle' ||
      (isTerminalReason && this.playerState.reason !== reason)
    ) {
      this.setPlayerState({ status: 'idle', reason })
    }
  }

  pause(reason = 'requested'): void {
    this.pacer.pause()
    if (this.playerState.status === 'playing') {
      this.setPlayerState({ status: 'paused', reason })
    }
  }

  unpause(reason = 'requested'): void {
    if (!this.audioStream) return
    this.pacer.resume()
    if (this.playerState.status !== 'playing') {
      this.setPlayerState({ status: 'playing', reason })
    }
  }

  setReceiveEnabled(enabled: boolean): void {
    this.transport.setReceiveEnabled?.(enabled)
  }

  getSpeakStream(ssrc: number): Readable | null {
    return this.transport.getSpeakStream?.(ssrc) ?? null
  }

  async setMute(muted: boolean): Promise<void> {
    this.selfMute = muted
    await this.transport.setMute(muted)
  }

  async setDeaf(deafened: boolean): Promise<void> {
    this.selfDeaf = deafened
    await this.transport.setDeaf(deafened)
  }

  destroy(): void {
    if (this.destroyed) return
    this.destroyed = true
    this.connectEpoch++
    this.pendingConnectCallbacks.length = 0
    this.stop('destroyed')
    this.ssrcs.clear()
    for (const unbind of this.unbinders.splice(0)) {
      unbind()
    }
    void this.transport.disconnect('destroyed').catch(() => {})
    const oldState = this.connState
    this.connState = { status: 'destroyed', reason: 'destroyed' }
    this.emit('stateChange', oldState, this.connState)
  }

  private detachStreamSource(): void {
    this.sourcePausedForBackpressure = false
    if (this.streamSource) {
      this.streamSource.off('data', this.onDataHandler)
      this.streamSource.off('end', this.onEndHandler)
      this.streamSource.off('close', this.onEndHandler)
      this.streamSource.off('error', this.onStreamErrorHandler)
      this.streamSource.resume()
      this.streamSource = null
    }
    if (this.opusSourceStream) {
      this.opusSourceStream.off('error', this.onStreamErrorHandler)
      if (this.opusFallbackDecoder) {
        this.opusSourceStream.unpipe?.(this.opusFallbackDecoder)
      }
      this.opusSourceStream = null
    }
    if (this.opusFallbackDecoder) {
      try {
        this.opusFallbackDecoder.off('error', this.onStreamErrorHandler)
        this.opusFallbackDecoder.destroy()
      } catch {}
      this.opusFallbackDecoder = null
    }
  }

  private syncStats(): void {
    this.statistics.packetsExpected = this.pacer.stats.framesExpected
    this.statistics.packetsSent = this.pacer.stats.framesSent
    this.statistics.packetsLost =
      this.pacer.stats.framesDropped + this.pacer.stats.framesNulled
  }

  private handleTransportState(next: VoiceTransportState, error?: Error): void {
    if (this.destroyed) return
    this.ping = next.ping
    if (next.room) this.room = next.room

    const prev = this.connState
    this.connState = {
      status: next.status,
      reason: next.reason
    }
    const forceCircuitBreaker =
      next.status === 'disconnected' &&
      next.reason === 'reconnect_circuit_breaker' &&
      prev.reason !== next.reason
    if (prev.status !== next.status || forceCircuitBreaker) {
      this.emit('stateChange', prev, this.connState)
    }
    if (error) {
      this.transportErrorEpoch = this.connectEpoch
      this.emit('error', error)
    }
  }

  private setPlayerState(next: VoicePlayerState): void {
    const prev = this.playerState
    this.playerState = next
    if (this.destroyed) return
    if (prev.status !== next.status || prev.reason !== next.reason) {
      this.emit('playerStateChange', prev, next)
    }
  }
}

export function createVoiceTransport(
  options: VoiceConnectionOptions
): VoiceTransport {
  if (options.transport === 'mock') {
    return new MockVoiceTransport()
  }
  if (options.transport === 'fluxer-voice') {
    return new FluxerNewVoiceTransport({
      userId: options.userId,
      receiveEnabled: options.receiveEnabled
    })
  }
  const fluxerOpts: FluxerVoiceTransportOptions = {
    autoReconnect: options.autoReconnect,
    reconnectMaxAttempts: options.reconnectMaxAttempts,
    reconnectBaseDelayMs: options.reconnectBaseDelayMs,
    receiveEnabled: options.receiveEnabled,
    defaultRoomPattern: options.defaultRoomPattern
  }
  return new FluxerVoiceTransport(fluxerOpts)
}

export function createVoiceConnection(
  options: VoiceConnectionOptions,
  customTransport?: VoiceTransport
): WaveMuxVoiceConnection {
  const transport = customTransport ?? createVoiceTransport(options)
  return new WaveMuxVoiceConnection(options, transport)
}

export { FluxerNewVoiceTransport } from './fluxer/FluxerNewVoiceTransport.ts'
export { FluxerVoiceTransport } from './fluxer/FluxerVoiceTransport.ts'
export { resolveFluxerRoomName } from './fluxer/room.ts'
export { MockVoiceTransport } from './mock/MockVoiceTransport.ts'
export type {
  VoiceAudioStream,
  VoiceConnection,
  VoiceConnectionOptions,
  VoiceConnectionState,
  VoiceCredentials,
  VoicePlayerState,
  VoiceStatistics,
  VoiceTransport,
  VoiceTransportState
} from './types.ts'
