import { PassThrough, type Readable } from 'node:stream'
import { logger } from '../../utils.ts'
import {
  hashParticipantId,
  isValidVoiceEndpoint,
  type VoiceCredentials,
  type VoiceTransport,
  type VoiceTransportState
} from '../types.ts'
import {
  PCM_CHANNELS,
  PCM_SAMPLE_RATE,
  PCM_SAMPLES_PER_CHANNEL
} from './framePacer.ts'
import { resolveFluxerRoomName } from './room.ts'

type LiveKitModule = typeof import('@livekit/rtc-node')
type LiveKitRoom = InstanceType<LiveKitModule['Room']>
type LiveKitAudioSource = InstanceType<LiveKitModule['AudioSource']>
type LiveKitLocalAudioTrack = InstanceType<LiveKitModule['LocalAudioTrack']>
type LiveKitRemoteTrack = import('@livekit/rtc-node').RemoteTrack
type LiveKitRemoteParticipant = import('@livekit/rtc-node').RemoteParticipant

export interface FluxerVoiceTransportOptions {
  autoReconnect?: boolean
  reconnectMaxAttempts?: number
  reconnectBaseDelayMs?: number
  receiveEnabled?: boolean
  defaultRoomPattern?: string
  queueSizeMs?: number
  receiveHighWaterMarkBytes?: number
}

interface ReceiveEntry {
  key: string
  userId: string
  streamId: number
  passThrough: PassThrough
  abort: AbortController
}

const STATS_POLL_INTERVAL_MS = 5000
const MAX_CONSECUTIVE_CAPTURE_ERRORS = 25
const AUDIO_MAX_BITRATE = 256_000n

export function buildAudioPublishOptions(
  lk: LiveKitModule,
  maxBitrate: bigint = AUDIO_MAX_BITRATE
): InstanceType<LiveKitModule['TrackPublishOptions']> {
  // Disable DTX and RED so quiet music tails and stereo dynamics are preserved on LiveKit Opus.
  return new lk.TrackPublishOptions({
    source: lk.TrackSource.SOURCE_MICROPHONE,
    dtx: false,
    red: false,
    audioEncoding: { maxBitrate }
  })
}

const NON_RECOVERABLE_DISCONNECT_REASONS = new Set([
  'CLIENT_INITIATED',
  'DUPLICATE_IDENTITY',
  'PARTICIPANT_REMOVED',
  'ROOM_DELETED',
  'ROOM_CLOSED',
  'USER_REJECTED'
])

const JWT_RE = /eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g

function redactJwt(message: string): string {
  return message.replace(JWT_RE, '[REDACTED_JWT]')
}

function formatDisconnectReason(lk: LiveKitModule, reason: unknown): string {
  if (typeof reason === 'number') {
    const mapped = (
      lk.DisconnectReason as unknown as Record<number, string | undefined>
    )[reason]
    if (mapped) return mapped
  }
  if (typeof reason === 'string' && reason.trim()) return reason
  return 'disconnected'
}

let liveKitPromise: Promise<LiveKitModule> | null = null

async function loadLiveKit(): Promise<LiveKitModule> {
  if (!liveKitPromise) {
    liveKitPromise = import('@livekit/rtc-node')
  }
  return liveKitPromise
}

export class FluxerVoiceTransport implements VoiceTransport {
  private readonly opts: Required<FluxerVoiceTransportOptions>
  private state: VoiceTransportState = {
    status: 'disconnected',
    ping: 0,
    connected: false,
    room: null
  }
  private credentials: VoiceCredentials | null = null
  private lk: LiveKitModule | null = null
  private room: LiveKitRoom | null = null
  private audioSource: LiveKitAudioSource | null = null
  private localTrack: LiveKitLocalAudioTrack | null = null
  private localTrackSid: string | null = null

  private muted = false
  private deafened = false
  private receiveEnabled: boolean
  private disconnecting = false
  private reconnectAttempts = 0
  private reconnectTimer: NodeJS.Timeout | null = null
  private statsTimer: NodeJS.Timeout | null = null
  private connectEpoch = 0
  private consecutiveCaptureErrors = 0

  private readonly stateListeners = new Set<
    (state: VoiceTransportState, error?: Error) => void
  >()
  private readonly speakStartListeners = new Set<
    (userId: string, streamId: number) => void
  >()
  private readonly speakEndListeners = new Set<
    (userId: string, streamId: number) => void
  >()
  private readonly receiveStreams = new Map<number, ReceiveEntry>()
  private readonly trackKeyToStreamId = new Map<string, number>()

  constructor(options: FluxerVoiceTransportOptions = {}) {
    this.opts = {
      autoReconnect: options.autoReconnect ?? true,
      reconnectMaxAttempts: options.reconnectMaxAttempts ?? 5,
      reconnectBaseDelayMs: options.reconnectBaseDelayMs ?? 1000,
      receiveEnabled: options.receiveEnabled ?? false,
      defaultRoomPattern:
        options.defaultRoomPattern ?? 'guild_{guildId}_channel_{channelId}',
      queueSizeMs: options.queueSizeMs ?? 1000,
      receiveHighWaterMarkBytes: options.receiveHighWaterMarkBytes ?? 64 * 1024
    }
    this.receiveEnabled = this.opts.receiveEnabled
  }

  async connect(creds: VoiceCredentials): Promise<void> {
    return this.connectInternal(creds, false)
  }

  private async connectInternal(
    creds: VoiceCredentials,
    isReconnect: boolean
  ): Promise<void> {
    if (creds.p2p) {
      throw new Error(
        'Peer-to-peer (p2p) Fluxer voice grants are not supported by WaveMux.'
      )
    }
    if (creds.backend === 'fluxer_voice') {
      throw new Error(
        'The fluxer_voice QUIC/DAVE backend is not yet supported by WaveMux; route this guild through a LiveKit voice server.'
      )
    }
    const endpoint = creds.endpoint.trim()
    const token = creds.token.trim()
    if (!endpoint || !token) {
      throw new Error(
        'Fluxer voice credentials require non-empty endpoint and token.'
      )
    }
    if (!isValidVoiceEndpoint(endpoint)) {
      throw new Error(
        `Invalid Fluxer voice endpoint URL: "${endpoint}" (expected ws:// or wss:// with hostname).`
      )
    }

    const roomName = resolveFluxerRoomName({
      guildId: creds.guildId,
      channelId: creds.channelId,
      room: creds.room,
      pattern: this.opts.defaultRoomPattern
    })

    const epoch = ++this.connectEpoch
    this.clearReconnectTimer()
    this.disconnecting = false
    if (!isReconnect) {
      this.reconnectAttempts = 0
    }
    this.credentials = { ...creds, endpoint, token, room: roomName }
    if (creds.selfMute !== undefined) this.muted = creds.selfMute
    if (creds.selfDeaf !== undefined) this.deafened = creds.selfDeaf

    this.setState({
      status: isReconnect ? 'reconnecting' : 'connecting',
      ping: 0,
      connected: false,
      room: roomName
    })

    await this.teardownRoom()
    if (epoch !== this.connectEpoch || this.disconnecting) return

    const lk = this.lk ?? (await loadLiveKit())
    this.lk = lk

    const room = new lk.Room()
    this.room = room
    this.bindRoomEvents(room, lk, epoch)

    try {
      await room.connect(endpoint, token, {
        autoSubscribe: this.receiveEnabled && !this.deafened,
        dynacast: true
      })

      if (epoch !== this.connectEpoch || this.disconnecting) {
        await room.disconnect().catch(() => {})
        return
      }

      const source = new lk.AudioSource(
        PCM_SAMPLE_RATE,
        PCM_CHANNELS,
        this.opts.queueSizeMs
      )
      const track = lk.LocalAudioTrack.createAudioTrack('wavemux-audio', source)
      const publishOptions = buildAudioPublishOptions(lk)

      const participant = room.localParticipant
      if (!participant) {
        throw new Error('LiveKit room connected without a localParticipant.')
      }

      const publication = await participant.publishTrack(track, publishOptions)
      if (epoch !== this.connectEpoch || this.disconnecting) {
        await track.close().catch(() => {})
        await source.close().catch(() => {})
        await room.disconnect().catch(() => {})
        return
      }
      this.audioSource = source
      this.localTrack = track
      this.localTrackSid = publication.sid ?? null
      this.reconnectAttempts = 0
      this.consecutiveCaptureErrors = 0
      this.startStatsPolling(room, epoch)

      this.setState({
        status: 'connected',
        ping: 0,
        connected: true,
        room: room.name || roomName
      })

      if (this.receiveEnabled && !this.deafened) {
        this.syncExistingRemoteTracks()
      }

      logger(
        'info',
        'FluxerVoice',
        `Connected to Fluxer LiveKit room "${room.name || roomName}" for guild ${creds.guildId}`
      )
    } catch (err) {
      const rawError = err instanceof Error ? err : new Error(String(err))
      const error = new Error(redactJwt(rawError.message))
      error.name = rawError.name
      if (epoch === this.connectEpoch && !this.disconnecting) {
        await this.teardownRoom()
        this.setState(
          {
            status: 'failed',
            ping: 0,
            connected: false,
            room: roomName,
            reason: error.message
          },
          error
        )
        if (isReconnect) {
          this.scheduleReconnect(error.message)
        }
      }
      throw error
    }
  }

  async updateCredentials(creds: Partial<VoiceCredentials>): Promise<void> {
    if (!this.credentials) {
      if (creds.endpoint && creds.token && creds.sessionId && creds.guildId) {
        await this.connect(creds as VoiceCredentials)
      }
      return
    }

    let nextEndpoint = this.credentials.endpoint
    if (creds.endpoint !== undefined) {
      const candidate = creds.endpoint.trim()
      if (!isValidVoiceEndpoint(candidate)) {
        throw new Error(
          `Invalid Fluxer voice endpoint URL: "${candidate}" (expected ws:// or wss:// with hostname).`
        )
      }
      nextEndpoint = candidate
    }
    const nextToken = creds.token?.trim() || this.credentials.token
    const nextChannelId =
      creds.channelId !== undefined
        ? creds.channelId
        : this.credentials.channelId
    const nextGuildId = creds.guildId ?? this.credentials.guildId
    const nextRoom = resolveFluxerRoomName({
      guildId: nextGuildId,
      channelId: nextChannelId,
      room: creds.room !== undefined ? creds.room : this.credentials.room,
      pattern: this.opts.defaultRoomPattern
    })

    const nextConnectionId =
      creds.connectionId !== undefined
        ? creds.connectionId
        : this.credentials.connectionId
    const nextBackend =
      creds.backend !== undefined ? creds.backend : this.credentials.backend
    const nextP2p = creds.p2p !== undefined ? creds.p2p : this.credentials.p2p

    const serverChanged =
      nextEndpoint !== this.credentials.endpoint ||
      nextToken !== this.credentials.token ||
      nextRoom !== this.credentials.room ||
      nextConnectionId !== this.credentials.connectionId ||
      nextBackend !== this.credentials.backend ||
      nextP2p !== this.credentials.p2p

    this.credentials = {
      ...this.credentials,
      ...creds,
      endpoint: nextEndpoint,
      token: nextToken,
      channelId: nextChannelId,
      guildId: nextGuildId,
      room: nextRoom,
      connectionId: nextConnectionId,
      backend: nextBackend,
      p2p: nextP2p
    }

    if (creds.selfMute !== undefined) await this.setMute(creds.selfMute)
    if (creds.selfDeaf !== undefined) await this.setDeaf(creds.selfDeaf)

    if (serverChanged || !this.state.connected) {
      await this.connect(this.credentials)
    }
  }

  async pushPcmFrame(
    frame: Int16Array,
    sampleRate: number,
    channels: number
  ): Promise<boolean> {
    if (this.muted || !this.audioSource || !this.state.connected) return false
    const lk = this.lk
    if (!lk) return false

    const samplesPerChannel =
      channels > 0
        ? Math.floor(frame.length / channels)
        : PCM_SAMPLES_PER_CHANNEL
    if (samplesPerChannel <= 0) return false

    const source = this.audioSource
    const epoch = this.connectEpoch
    const audioFrame = new lk.AudioFrame(
      frame,
      sampleRate,
      channels,
      samplesPerChannel
    )
    try {
      await source.captureFrame(audioFrame)
      this.consecutiveCaptureErrors = 0
      return true
    } catch (err) {
      if (
        this.disconnecting ||
        epoch !== this.connectEpoch ||
        !this.state.connected ||
        this.audioSource !== source
      ) {
        return false
      }
      const message = err instanceof Error ? err.message : String(err)
      const isTransientInvalidState =
        message.includes('InvalidState') ||
        message.includes('failed to capture frame')
      if (isTransientInvalidState) {
        this.consecutiveCaptureErrors++
        try {
          source.clearQueue()
        } catch {}
        if (
          this.consecutiveCaptureErrors === 1 ||
          this.consecutiveCaptureErrors % 10 === 0
        ) {
          logger(
            'warn',
            'FluxerVoice',
            `Transient LiveKit captureFrame error (${this.consecutiveCaptureErrors}/${MAX_CONSECUTIVE_CAPTURE_ERRORS}): ${message}`
          )
        }
        if (this.consecutiveCaptureErrors < MAX_CONSECUTIVE_CAPTURE_ERRORS) {
          return false
        }
      }
      throw err
    }
  }

  clearQueue(): void {
    try {
      this.audioSource?.clearQueue()
    } catch {}
  }

  async setMute(muted: boolean): Promise<void> {
    this.muted = muted
    if (muted) {
      try {
        this.audioSource?.clearQueue()
      } catch {}
    }
  }

  async setDeaf(deafened: boolean): Promise<void> {
    this.deafened = deafened
    if (deafened) {
      this.clearReceiveStreams()
      return
    }
    if (this.receiveEnabled) {
      this.syncExistingRemoteTracks()
    }
  }

  setReceiveEnabled(enabled: boolean): void {
    this.receiveEnabled = enabled
    if (!enabled) {
      this.clearReceiveStreams()
      return
    }
    if (!this.deafened) {
      this.syncExistingRemoteTracks()
    }
  }

  getSpeakStream(streamId: number): Readable | null {
    return this.receiveStreams.get(streamId)?.passThrough ?? null
  }

  async disconnect(reason = 'requested'): Promise<void> {
    this.disconnecting = true
    this.connectEpoch++
    this.clearReconnectTimer()
    this.clearReceiveStreams()
    await this.teardownRoom()
    this.setState({
      status: 'disconnected',
      ping: 0,
      connected: false,
      room: null,
      reason
    })
  }

  getState(): VoiceTransportState {
    return { ...this.state }
  }

  onStateChange(
    cb: (state: VoiceTransportState, error?: Error) => void
  ): () => void {
    this.stateListeners.add(cb)
    return () => {
      this.stateListeners.delete(cb)
    }
  }

  onSpeakStart(cb: (userId: string, streamId: number) => void): () => void {
    this.speakStartListeners.add(cb)
    return () => {
      this.speakStartListeners.delete(cb)
    }
  }

  onSpeakEnd(cb: (userId: string, streamId: number) => void): () => void {
    this.speakEndListeners.add(cb)
    return () => {
      this.speakEndListeners.delete(cb)
    }
  }

  private bindRoomEvents(
    room: LiveKitRoom,
    lk: LiveKitModule,
    epoch: number
  ): void {
    room.on(lk.RoomEvent.Reconnecting, () => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      this.setState({
        ...this.state,
        status: 'reconnecting',
        connected: false,
        reason: 'livekit_reconnecting'
      })
    })

    room.on(lk.RoomEvent.Reconnected, () => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      this.reconnectAttempts = 0
      this.setState({
        ...this.state,
        status: 'connected',
        connected: true,
        reason: 'livekit_reconnected'
      })
    })

    room.on(lk.RoomEvent.Disconnected, (reason) => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      this.stopStatsPolling()
      const reasonText = formatDisconnectReason(lk, reason)
      logger(
        'warn',
        'FluxerVoice',
        `LiveKit room disconnected for guild ${this.credentials?.guildId ?? 'unknown'}: ${reasonText}`
      )
      this.setState({
        status: 'disconnected',
        ping: 0,
        connected: false,
        room: null,
        reason: reasonText
      })
      if (!NON_RECOVERABLE_DISCONNECT_REASONS.has(reasonText)) {
        this.scheduleReconnect(reasonText)
      }
    })

    room.on(lk.RoomEvent.LocalTrackRepublished, (publication) => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      if (publication.sid) {
        this.localTrackSid = publication.sid
      }
    })

    room.on(
      lk.RoomEvent.TrackSubscribed,
      (
        track: LiveKitRemoteTrack,
        publication,
        participant: LiveKitRemoteParticipant
      ) => {
        if (epoch !== this.connectEpoch || this.disconnecting) return
        if (!this.receiveEnabled || this.deafened) return
        if (track.kind !== lk.TrackKind.KIND_AUDIO) return
        const trackKey = this.buildTrackKey(
          participant.identity,
          track.sid ?? publication.sid
        )
        this.attachReceiveTrack(lk, track, participant.identity, trackKey)
      }
    )

    room.on(
      lk.RoomEvent.TrackUnsubscribed,
      (
        track: LiveKitRemoteTrack,
        publication,
        participant: LiveKitRemoteParticipant
      ) => {
        if (epoch !== this.connectEpoch || this.disconnecting) return
        const trackKey = this.buildTrackKey(
          participant.identity,
          track.sid ?? publication.sid
        )
        const streamId = this.trackKeyToStreamId.get(trackKey)
        if (streamId !== undefined) {
          this.detachReceiveTrack(streamId)
        }
      }
    )
  }

  private buildTrackKey(identity: string, trackSid?: string | null): string {
    return `${identity}:${trackSid || 'default'}`
  }

  private allocateStreamId(trackKey: string): number {
    const existing = this.trackKeyToStreamId.get(trackKey)
    if (existing !== undefined) return existing
    let candidate = hashParticipantId(trackKey)
    while (
      this.receiveStreams.has(candidate) &&
      this.receiveStreams.get(candidate)?.key !== trackKey
    ) {
      candidate = (candidate + 1) >>> 0
    }
    this.trackKeyToStreamId.set(trackKey, candidate)
    return candidate
  }

  private syncExistingRemoteTracks(): void {
    const room = this.room
    const lk = this.lk
    if (!room || !lk) return

    for (const participant of room.remoteParticipants.values()) {
      for (const publication of participant.trackPublications.values()) {
        if (publication.kind !== lk.TrackKind.KIND_AUDIO) continue
        if (!publication.subscribed) {
          publication.setSubscribed(true)
          continue
        }
        const track = publication.track as LiveKitRemoteTrack | undefined
        if (!track) continue
        const trackKey = this.buildTrackKey(
          participant.identity,
          track.sid ?? publication.sid
        )
        if (this.trackKeyToStreamId.has(trackKey)) continue
        this.attachReceiveTrack(lk, track, participant.identity, trackKey)
      }
    }
  }

  private attachReceiveTrack(
    lk: LiveKitModule,
    track: LiveKitRemoteTrack,
    identity: string,
    trackKey: string
  ): void {
    const streamId = this.allocateStreamId(trackKey)
    this.detachReceiveTrack(streamId)

    const passThrough = new PassThrough({
      highWaterMark: this.opts.receiveHighWaterMarkBytes
    })
    const abort = new AbortController()
    const entry: ReceiveEntry = {
      key: trackKey,
      userId: identity,
      streamId,
      passThrough,
      abort
    }
    this.receiveStreams.set(streamId, entry)
    this.trackKeyToStreamId.set(trackKey, streamId)

    for (const listener of this.speakStartListeners) {
      listener(identity, streamId)
    }

    const audioStream = new lk.AudioStream(track, PCM_SAMPLE_RATE, PCM_CHANNELS)
    const reader = audioStream.getReader()

    void (async () => {
      try {
        while (!abort.signal.aborted) {
          const { value, done } = await reader.read()
          if (done || abort.signal.aborted) break
          if (!value?.data?.length || passThrough.destroyed) continue

          // Copy once out of the FFI buffer so subsequent reads cannot corrupt queued chunks.
          const ownedCopy = Buffer.from(
            new Uint8Array(
              value.data.buffer,
              value.data.byteOffset,
              value.data.byteLength
            )
          )

          if (!passThrough.write(ownedCopy)) {
            await new Promise<void>((resolve) => {
              const doneWait = () => {
                passThrough.off('drain', doneWait)
                passThrough.off('close', doneWait)
                abort.signal.removeEventListener('abort', doneWait)
                resolve()
              }
              passThrough.once('drain', doneWait)
              passThrough.once('close', doneWait)
              abort.signal.addEventListener('abort', doneWait, { once: true })
            })
          }
        }
      } catch (err) {
        if (!abort.signal.aborted) {
          logger(
            'debug',
            'FluxerVoice',
            `Receive stream ended for ${identity}: ${(err as Error).message}`
          )
        }
      } finally {
        reader.releaseLock()
        await audioStream.cancel().catch(() => {})
        // Guard by entry identity so a retiring reader never tears down a replacement stream.
        if (this.receiveStreams.get(streamId) === entry) {
          this.detachReceiveTrack(streamId, entry)
        }
      }
    })()
  }

  private detachReceiveTrack(streamId: number, expected?: ReceiveEntry): void {
    const entry = this.receiveStreams.get(streamId)
    if (!entry) return
    if (expected && entry !== expected) return
    this.receiveStreams.delete(streamId)
    if (this.trackKeyToStreamId.get(entry.key) === streamId) {
      this.trackKeyToStreamId.delete(entry.key)
    }
    entry.abort.abort()
    if (!entry.passThrough.destroyed) {
      entry.passThrough.end()
    }
    for (const listener of this.speakEndListeners) {
      listener(entry.userId, streamId)
    }
  }

  private clearReceiveStreams(): void {
    for (const [streamId, entry] of [...this.receiveStreams.entries()]) {
      this.detachReceiveTrack(streamId, entry)
    }
  }

  private scheduleReconnect(reason: string): void {
    if (!this.opts.autoReconnect || !this.credentials || this.disconnecting) {
      return
    }
    if (this.reconnectAttempts >= this.opts.reconnectMaxAttempts) {
      logger(
        'error',
        'FluxerVoice',
        `Exhausted ${this.opts.reconnectMaxAttempts} reconnect attempts (last reason: ${reason}). Triggering circuit breaker.`
      )
      this.setState({
        status: 'disconnected',
        ping: 0,
        connected: false,
        room: null,
        reason: 'reconnect_circuit_breaker'
      })
      return
    }

    const attempt = ++this.reconnectAttempts
    const delayMs = this.opts.reconnectBaseDelayMs * 2 ** (attempt - 1)
    logger(
      'warn',
      'FluxerVoice',
      `Scheduling reconnect attempt ${attempt}/${this.opts.reconnectMaxAttempts} in ${delayMs}ms (reason: ${reason})`
    )
    this.clearReconnectTimer()
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null
      if (this.disconnecting || !this.credentials) return
      void this.connectInternal(this.credentials, true).catch((err: Error) => {
        logger(
          'error',
          'FluxerVoice',
          `Reconnect attempt ${attempt} failed: ${err.message}`
        )
      })
    }, delayMs)
    if (typeof this.reconnectTimer.unref === 'function') {
      this.reconnectTimer.unref()
    }
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer)
      this.reconnectTimer = null
    }
  }

  private startStatsPolling(room: LiveKitRoom, epoch: number): void {
    this.stopStatsPolling()
    this.statsTimer = setInterval(() => {
      if (
        this.disconnecting ||
        epoch !== this.connectEpoch ||
        this.room !== room
      ) {
        this.stopStatsPolling()
        return
      }
      void room
        .getRtcStats()
        .then((stats) => {
          if (
            this.disconnecting ||
            epoch !== this.connectEpoch ||
            this.room !== room ||
            !this.state.connected
          ) {
            return
          }
          const groups = [stats.publisherStats, stats.subscriberStats]
          for (const list of groups) {
            for (const entry of list) {
              if (entry.stats.case !== 'candidatePair') continue
              const pair = entry.stats.value.candidatePair
              if (!pair?.nominated) continue
              const rttSec = pair.currentRoundTripTime
              if (
                typeof rttSec === 'number' &&
                Number.isFinite(rttSec) &&
                rttSec >= 0
              ) {
                const pingMs = Math.round(rttSec * 1000)
                if (pingMs !== this.state.ping) {
                  this.setState({ ...this.state, ping: pingMs })
                }
                return
              }
            }
          }
        })
        .catch(() => {})
    }, STATS_POLL_INTERVAL_MS)
    if (typeof this.statsTimer.unref === 'function') {
      this.statsTimer.unref()
    }
  }

  private stopStatsPolling(): void {
    if (this.statsTimer) {
      clearInterval(this.statsTimer)
      this.statsTimer = null
    }
  }

  private async teardownRoom(): Promise<void> {
    this.stopStatsPolling()
    this.consecutiveCaptureErrors = 0
    const room = this.room
    const localTrack = this.localTrack
    const localTrackSid = this.localTrackSid
    const audioSource = this.audioSource

    this.room = null
    this.localTrack = null
    this.localTrackSid = null
    this.audioSource = null

    if (localTrackSid && room?.localParticipant) {
      await room.localParticipant
        .unpublishTrack(localTrackSid, false)
        .catch(() => {})
    }
    if (localTrack) {
      await localTrack.close(false).catch(() => {})
    }
    if (audioSource) {
      audioSource.clearQueue()
      await audioSource.close().catch(() => {})
    }
    if (room) {
      room.removeAllListeners()
      await room.disconnect().catch(() => {})
    }
  }

  private setState(next: VoiceTransportState, error?: Error): void {
    this.state = next
    for (const listener of this.stateListeners) {
      listener({ ...next }, error)
    }
  }
}
