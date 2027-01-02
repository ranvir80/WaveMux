import { PassThrough, type Readable } from 'node:stream'
import { Encoder as OpusEncoder } from '../../playback/opus/Opus.ts'
import { logger } from '../../utils.ts'
import {
  hashParticipantId,
  isValidFluxerVoiceEndpoint,
  type VoiceCredentials,
  type VoiceTransport,
  type VoiceTransportState
} from '../types.ts'
import { PCM_CHANNELS, PCM_SAMPLE_RATE } from './framePacer.ts'

type FluxerVoiceModule = typeof import('@fluxerjs/voice')
type FluxerVoiceConn = InstanceType<FluxerVoiceModule['FluxerVoiceConnection']>
type FluxerAudioSub = { stop: () => void }

export interface FluxerNewVoiceTransportOptions {
  userId?: string
  receiveEnabled?: boolean
  receiveHighWaterMarkBytes?: number
}

interface ReceiveEntry {
  participantId: string
  userId: string
  streamId: number
  passThrough: PassThrough
  sub: FluxerAudioSub
}

const JWT_RE = /eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g
const GUILD_VOICE_CHANNEL_TYPE = 2
// 192 kbps averages ~480 B/20ms frame, well under @fluxerjs/voice's 1080 B passthrough cap so it skips 96 kbps re-encoding.
const FLUXER_VOICE_OPUS_BITRATE = 192_000

function redactJwt(message: string): string {
  return message.replace(JWT_RE, '[REDACTED_JWT]')
}

function monoToStereoS16le(samples: Int16Array): Buffer {
  const stereo = Buffer.allocUnsafe(samples.length * 4)
  for (let i = 0; i < samples.length; i++) {
    const sample = samples[i] ?? 0
    stereo.writeInt16LE(sample, i * 4)
    stereo.writeInt16LE(sample, i * 4 + 2)
  }
  return stereo
}

let fluxerVoicePromise: Promise<FluxerVoiceModule> | null = null

async function loadFluxerVoice(): Promise<FluxerVoiceModule> {
  if (!fluxerVoicePromise) {
    fluxerVoicePromise = import('@fluxerjs/voice')
  }
  return fluxerVoicePromise
}

export class FluxerNewVoiceTransport implements VoiceTransport {
  private readonly userId: string
  private readonly receiveHighWaterMarkBytes: number
  private state: VoiceTransportState = {
    status: 'disconnected',
    ping: 0,
    connected: false,
    room: null
  }
  private credentials: VoiceCredentials | null = null
  private conn: FluxerVoiceConn | null = null
  private opusEncoder: OpusEncoder | null = null
  private muted = false
  private deafened = false
  private receiveEnabled: boolean
  private disconnecting = false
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
  private readonly participantToStreamId = new Map<string, number>()

  constructor(options: FluxerNewVoiceTransportOptions = {}) {
    this.userId = options.userId ?? ''
    this.receiveEnabled = options.receiveEnabled ?? false
    this.receiveHighWaterMarkBytes =
      options.receiveHighWaterMarkBytes ?? 64 * 1024
  }

  async connect(creds: VoiceCredentials): Promise<void> {
    if (creds.p2p) {
      throw new Error(
        'Peer-to-peer (p2p) Fluxer voice grants are not supported by WaveMux.'
      )
    }
    const endpoint = creds.endpoint.trim()
    const token = creds.token.trim()
    const connectionId = creds.connectionId?.trim() ?? ''
    if (!endpoint || !token) {
      throw new Error(
        'Fluxer voice credentials require non-empty endpoint and token.'
      )
    }
    if (!connectionId) {
      throw new Error(
        'Fluxer new voice backend (fluxer_voice) requires connectionId from VOICE_SERVER_UPDATE.'
      )
    }
    if (!isValidFluxerVoiceEndpoint(endpoint)) {
      throw new Error(
        `Invalid fluxer_voice endpoint: "${endpoint}" (expected ws(s)://, http(s)://, or hostname).`
      )
    }

    const epoch = ++this.connectEpoch
    this.disconnecting = false
    this.credentials = { ...creds, endpoint, token, connectionId }
    if (creds.selfMute !== undefined) this.muted = creds.selfMute
    if (creds.selfDeaf !== undefined) this.deafened = creds.selfDeaf

    const channelId = creds.channelId?.trim() || creds.guildId
    this.setState({
      status: 'connecting',
      ping: 0,
      connected: false,
      room: channelId
    })

    this.teardownConnection()
    const mod = await loadFluxerVoice()
    if (epoch !== this.connectEpoch || this.disconnecting) return

    // shortcut: WaveMux does not hold the bot's Fluxer REST token, so isServerDown falls back to 'unknown' (reconnect proceeds).
    const clientShim = {
      emit: (_event: string, msg: unknown) => {
        logger('debug', 'FluxerNewVoice', redactJwt(String(msg)))
      },
      rest: {
        post: async () => ({ status: 'unknown' })
      }
    }
    // shortcut: stage channel type detection is not plumbed in Lavalink PATCH payloads yet.
    const channelShim = {
      id: channelId,
      guildId: creds.guildId,
      type: GUILD_VOICE_CHANNEL_TYPE
    }
    const userId = this.userId || `${creds.guildId}-bot`

    const conn = new mod.FluxerVoiceConnection(
      clientShim as never,
      channelShim as never,
      userId
    )
    this.conn = conn
    this.bindConnectionEvents(conn, epoch, channelId)

    try {
      await conn.connect({
        endpoint,
        token,
        connection_id: connectionId,
        guild_id: creds.guildId,
        channel_id: channelId,
        fluxer_voice: true
      } as never)

      if (epoch !== this.connectEpoch || this.disconnecting) {
        conn.destroy()
        return
      }

      this.setState({
        status: 'connected',
        ping: 0,
        connected: true,
        room: channelId
      })
      logger(
        'info',
        'FluxerNewVoice',
        `Connected via fluxer_voice (QUIC/DAVE) to channel ${channelId} for guild ${creds.guildId}`
      )
    } catch (err) {
      const rawError = err instanceof Error ? err : new Error(String(err))
      const error = new Error(redactJwt(rawError.message))
      error.name = rawError.name
      if (epoch === this.connectEpoch && !this.disconnecting) {
        this.teardownConnection()
        this.setState(
          {
            status: 'failed',
            ping: 0,
            connected: false,
            room: channelId,
            reason: error.message
          },
          error
        )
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

    const nextEndpoint = creds.endpoint?.trim() ?? this.credentials.endpoint
    const nextToken = creds.token?.trim() || this.credentials.token
    const nextConnectionId =
      creds.connectionId !== undefined
        ? creds.connectionId
        : this.credentials.connectionId
    const nextChannelId =
      creds.channelId !== undefined
        ? creds.channelId
        : this.credentials.channelId
    const nextGuildId = creds.guildId ?? this.credentials.guildId

    const serverChanged =
      nextEndpoint !== this.credentials.endpoint ||
      nextToken !== this.credentials.token ||
      nextConnectionId !== this.credentials.connectionId ||
      nextChannelId !== this.credentials.channelId

    this.credentials = {
      ...this.credentials,
      ...creds,
      endpoint: nextEndpoint,
      token: nextToken,
      connectionId: nextConnectionId,
      channelId: nextChannelId,
      guildId: nextGuildId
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
    if (this.muted || !this.conn || !this.state.connected) return false
    if (!this.opusEncoder || this.opusEncoder.destroyed) {
      const encoder = new OpusEncoder({
        rate: sampleRate || PCM_SAMPLE_RATE,
        channels: channels === 1 ? 1 : PCM_CHANNELS,
        application: 'audio',
        complexity: 10
      })
      encoder.setBitrate(FLUXER_VOICE_OPUS_BITRATE)
      encoder.setDTX(false)
      encoder.on('error', (err) => {
        if (this.disconnecting || this.opusEncoder !== encoder) return
        logger(
          'warn',
          'FluxerNewVoice',
          `Opus encode failed: ${redactJwt(err.message)}`
        )
      })
      this.opusEncoder = encoder
      this.conn.playOpus(encoder)
    }

    // Copy out of caller's Int16Array so subsequent frames never mutate queued bytes.
    const owned = Buffer.from(
      new Uint8Array(frame.buffer, frame.byteOffset, frame.byteLength)
    )
    this.opusEncoder.write(owned)
    return true
  }

  clearQueue(): void {
    this.stopPcmInput()
    try {
      this.conn?.stop()
    } catch {}
  }

  async setMute(muted: boolean): Promise<void> {
    this.muted = muted
    if (muted) {
      this.clearQueue()
    }
  }

  async setDeaf(deafened: boolean): Promise<void> {
    this.deafened = deafened
    if (deafened) {
      this.clearReceiveStreams()
    }
  }

  setReceiveEnabled(enabled: boolean): void {
    this.receiveEnabled = enabled
    if (!enabled) {
      this.clearReceiveStreams()
    }
  }

  getSpeakStream(streamId: number): Readable | null {
    return this.receiveStreams.get(streamId)?.passThrough ?? null
  }

  async disconnect(reason = 'requested'): Promise<void> {
    this.disconnecting = true
    this.connectEpoch++
    this.clearReceiveStreams()
    this.teardownConnection()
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

  private bindConnectionEvents(
    conn: FluxerVoiceConn,
    epoch: number,
    channelId: string
  ): void {
    conn.on('reconnecting', () => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      this.setState({
        ...this.state,
        status: 'reconnecting',
        connected: false,
        reason: 'fluxer_voice_reconnecting'
      })
    })

    conn.on('reconnected', () => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      this.setState({
        ...this.state,
        status: 'connected',
        connected: true,
        room: channelId,
        reason: 'fluxer_voice_reconnected'
      })
    })

    conn.on('disconnect', () => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      this.clearReceiveStreams()
      this.setState({
        status: 'disconnected',
        ping: 0,
        connected: false,
        room: null,
        reason: 'disconnected'
      })
    })

    conn.on('serverLeave', () => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      this.clearReceiveStreams()
      this.setState({
        status: 'disconnected',
        ping: 0,
        connected: false,
        room: null,
        reason: 'server_leave'
      })
    })

    conn.on('error', (err: Error) => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      const sanitized = new Error(redactJwt(err?.message ?? String(err)))
      sanitized.name = err?.name ?? 'Error'
      this.setState({ ...this.state }, sanitized)
    })

    conn.on('speakerStart', ({ participantId, userId }) => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      if (!this.receiveEnabled || this.deafened) return
      this.attachReceiveParticipant(conn, participantId, userId)
    })

    conn.on('speakerStop', ({ participantId }) => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      const streamId = this.participantToStreamId.get(participantId)
      if (streamId !== undefined) {
        this.detachReceiveParticipant(streamId)
      }
    })

    conn.on('audioFrame', (frame) => {
      if (epoch !== this.connectEpoch || this.disconnecting) return
      if (!this.receiveEnabled || this.deafened) return
      const streamId = this.participantToStreamId.get(frame.participantId)
      if (streamId === undefined) return
      const entry = this.receiveStreams.get(streamId)
      if (!entry || entry.passThrough.destroyed) return
      entry.passThrough.write(monoToStereoS16le(frame.samples))
    })
  }

  private attachReceiveParticipant(
    conn: FluxerVoiceConn,
    participantId: string,
    userId: string
  ): void {
    const existingId = this.participantToStreamId.get(participantId)
    if (existingId !== undefined) return

    let streamId = hashParticipantId(participantId)
    while (this.receiveStreams.has(streamId)) {
      streamId = (streamId + 1) >>> 0
    }

    const passThrough = new PassThrough({
      highWaterMark: this.receiveHighWaterMarkBytes
    })
    const sub = conn.subscribeParticipantAudio(participantId, {
      autoResubscribe: false
    })
    this.receiveStreams.set(streamId, {
      participantId,
      userId,
      streamId,
      passThrough,
      sub
    })
    this.participantToStreamId.set(participantId, streamId)
    for (const listener of this.speakStartListeners) {
      listener(userId, streamId)
    }
  }

  private detachReceiveParticipant(streamId: number): void {
    const entry = this.receiveStreams.get(streamId)
    if (!entry) return
    this.receiveStreams.delete(streamId)
    if (this.participantToStreamId.get(entry.participantId) === streamId) {
      this.participantToStreamId.delete(entry.participantId)
    }
    try {
      entry.sub.stop()
    } catch {}
    if (!entry.passThrough.destroyed) {
      entry.passThrough.end()
    }
    for (const listener of this.speakEndListeners) {
      listener(entry.userId, streamId)
    }
  }

  private clearReceiveStreams(): void {
    for (const streamId of [...this.receiveStreams.keys()]) {
      this.detachReceiveParticipant(streamId)
    }
  }

  private stopPcmInput(): void {
    const encoder = this.opusEncoder
    this.opusEncoder = null
    if (encoder && !encoder.destroyed) {
      encoder.destroy()
    }
  }

  private teardownConnection(): void {
    this.stopPcmInput()
    const conn = this.conn
    this.conn = null
    if (conn) {
      try {
        conn.destroy()
      } catch {}
    }
  }

  private setState(next: VoiceTransportState, error?: Error): void {
    this.state = next
    for (const listener of this.stateListeners) {
      listener({ ...next }, error)
    }
  }
}
