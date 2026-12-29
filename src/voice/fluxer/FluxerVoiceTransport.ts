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
  private connectEpoch = 0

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
      queueSizeMs: options.queueSizeMs ?? 100,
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
      const publishOptions = new lk.TrackPublishOptions()
      publishOptions.source = lk.TrackSource.SOURCE_MICROPHONE

      const participant = room.localParticipant
      if (!participant) {
        throw new Error('LiveKit room connected without a localParticipant.')
      }

      const publication = await participant.publishTrack(track, publishOptions)
      this.audioSource = source
      this.localTrack = track
      this.localTrackSid = publication.sid ?? null
      this.reconnectAttempts = 0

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
      const error = err instanceof Error ? err : new Error(String(err))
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

    const serverChanged =
      nextEndpoint !== this.credentials.endpoint ||
      nextToken !== this.credentials.token ||
      nextRoom !== this.credentials.room

    this.credentials = {
      ...this.credentials,
      ...creds,
      endpoint: nextEndpoint,
      token: nextToken,
      channelId: nextChannelId,
      guildId: nextGuildId,
      room: nextRoom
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
  ): Promise<void> {
    if (this.muted || !this.audioSource || !this.state.connected) return
    const lk = this.lk
    if (!lk) return

    const samplesPerChannel =
      channels > 0
        ? Math.floor(frame.length / channels)
        : PCM_SAMPLES_PER_CHANNEL
    if (samplesPerChannel <= 0) return

    const audioFrame = new lk.AudioFrame(
      frame,
      sampleRate,
      channels,
      samplesPerChannel
    )
    await this.audioSource.captureFrame(audioFrame)
  }

  async setMute(muted: boolean): Promise<void> {
    this.muted = muted
    if (muted) {
      this.audioSource?.clearQueue()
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
      const reasonText = String(reason ?? 'disconnected')
      this.setState({
        status: 'disconnected',
        ping: 0,
        connected: false,
        room: null,
        reason: reasonText
      })
      this.scheduleReconnect(reasonText)
    })

    room.on(
      lk.RoomEvent.TrackSubscribed,
      (
        track: LiveKitRemoteTrack,
        publication,
        participant: LiveKitRemoteParticipant
      ) => {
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

          // Copy out of the FFI buffer so subsequent reads cannot corrupt queued chunks.
          const copied = Buffer.from(
            value.data.buffer,
            value.data.byteOffset,
            value.data.byteLength
          )
          const ownedCopy = Buffer.from(copied)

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
    if (
      !this.opts.autoReconnect ||
      !this.credentials ||
      this.disconnecting ||
      this.reconnectAttempts >= this.opts.reconnectMaxAttempts
    ) {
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

  private async teardownRoom(): Promise<void> {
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
