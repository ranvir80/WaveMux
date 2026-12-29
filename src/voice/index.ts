import { EventEmitter } from 'node:events'
import type { Readable } from 'node:stream'
import { Decoder as OpusDecoder } from '../playback/opus/Opus.ts'
import { logger } from '../utils.ts'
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
  private selfMute: boolean
  private selfDeaf: boolean
  private connState: VoiceConnectionState = { status: 'disconnected' }
  private readonly framer = new PcmFrameFramer()
  private readonly pacer: FramePacer
  private streamSource: Readable | null = null
  private opusFallbackDecoder: OpusDecoder | null = null
  private readonly unbinders: Array<() => void> = []
  private connectEpoch = 0
  private playEpoch = 0
  private sourcePausedForBackpressure = false
  private pendingConnectCallbacks = new Map<number, Array<() => void>>()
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
    if (this.destroyed) return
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
    this.stop('stream_error')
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
        if (!this.destroyed && this.playerState.status !== 'idle') {
          this.setPlayerState({ status: 'idle', reason: 'ended' })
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
  }): void {
    this.voiceServer = { token: update.token, endpoint: update.endpoint }
    if (update.channel_id !== undefined) {
      this.channelId = update.channel_id
    }
    if (update.room !== undefined) {
      this.room = update.room
    }
  }

  connect(callback?: () => void): void {
    if (this.destroyed) return
    if (!this.voiceServer?.endpoint || !this.voiceServer?.token) {
      return
    }

    const epoch = ++this.connectEpoch
    if (callback) {
      const list = this.pendingConnectCallbacks.get(epoch) ?? []
      list.push(callback)
      this.pendingConnectCallbacks.set(epoch, list)
    }

    const creds: VoiceCredentials = {
      endpoint: this.voiceServer.endpoint,
      token: this.voiceServer.token,
      sessionId: this.sessionId || `${this.guildId}-${this.userId}`,
      guildId: this.guildId,
      channelId: this.channelId ?? null,
      room: this.room ?? null,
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
          this.pendingConnectCallbacks.delete(epoch)
          return
        }
        const callbacks = this.pendingConnectCallbacks.get(epoch) ?? []
        this.pendingConnectCallbacks.delete(epoch)
        for (const cb of callbacks) cb()
      })
      .catch((err: unknown) => {
        this.pendingConnectCallbacks.delete(epoch)
        if (this.destroyed || epoch !== this.connectEpoch) return
        this.emit('error', err instanceof Error ? err : new Error(String(err)))
      })
  }

  play(resource: unknown): VoiceAudioStream | null {
    if (this.destroyed || !resource || typeof resource !== 'object') return null

    const playEpoch = ++this.playEpoch
    this.detachStreamSource()
    this.framer.reset()
    this.pacer.stop(true)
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
        this.opusFallbackDecoder = decoder
        encodedStream.pipe(decoder)
        input = decoder
      } catch (err) {
        this.emit(
          'error',
          err instanceof Error
            ? err
            : new Error(
                `Failed to decode Opus stream for LiveKit egress: ${String(err)}`
              )
        )
        return null
      }
    }

    if (!input) {
      this.setPlayerState({ status: 'idle', reason: 'no_stream' })
      return candidate
    }

    this.streamSource = input
    input.on('data', this.onDataHandler)
    input.once('end', this.onEndHandler)
    input.once('close', this.onEndHandler)
    input.once('error', this.onStreamErrorHandler)

    this.pacer.start()
    // Emit 'playing' asynchronously so callers attaching waitEvent('playerStateChange')
    // on the line right after play() always receive the transition.
    setImmediate(() => {
      if (this.destroyed || playEpoch !== this.playEpoch) return
      if (this.audioStream !== candidate) return
      this.setPlayerState({ status: 'playing', reason: 'started' })
    })
    return candidate
  }

  cancelPlaybackTimers(): void {
    this.pacer.stop(false)
  }

  stop(reason = 'requested'): void {
    this.playEpoch++
    this.pacer.stop(true)
    this.framer.reset()
    this.detachStreamSource()
    this.audioStream = null
    this.syncStats()
    if (this.playerState.status !== 'idle') {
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
    this.pendingConnectCallbacks.clear()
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
    if (this.opusFallbackDecoder) {
      try {
        this.opusFallbackDecoder.off('error', this.onStreamErrorHandler)
        this.audioStream?.stream?.unpipe?.(this.opusFallbackDecoder)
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
    if (prev.status !== next.status) {
      this.emit('stateChange', prev, this.connState)
    }
    if (error) {
      this.emit('error', error)
    }
  }

  private setPlayerState(next: VoicePlayerState): void {
    const prev = this.playerState
    this.playerState = next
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
