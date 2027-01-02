import type { EventEmitter } from 'node:events'
import type { Readable } from 'node:stream'

export type VoiceConnectionStatus =
  | 'connecting'
  | 'connected'
  | 'reconnecting'
  | 'disconnected'
  | 'destroyed'
  | 'failed'

export interface VoiceConnectionState {
  status: VoiceConnectionStatus
  reason?: string
  code?: number
  closeReason?: string
}

export interface VoicePlayerState {
  status: 'idle' | 'playing' | 'paused'
  reason?: string
}

export interface VoiceStatistics {
  packetsExpected: number
  packetsSent: number
  packetsLost: number
  [key: string]: number | undefined
}

export type FluxerVoiceBackend = 'livekit' | 'fluxer_voice'

export interface VoiceCredentials {
  endpoint: string
  token: string
  sessionId: string
  guildId: string
  channelId?: string | null
  room?: string | null
  connectionId?: string | null
  backend?: FluxerVoiceBackend
  p2p?: boolean
  selfMute?: boolean
  selfDeaf?: boolean
}

export interface VoiceAudioStream extends EventEmitter {
  pipes?: Readable[]
  statistics?: VoiceStatistics
  stream?: Readable | null
  pcmStream?: Readable | null
  destroyed?: boolean
  canStop?: boolean
  setVolume(volume: number): void
  setFilters(filters: unknown): void
  setFadeVolume?(volume: number): void
  fadeTo?(volume: number, durationMs: number, curve?: string): void
  tapeTo?(durationMs: number, type: 'start' | 'stop', curve?: string): void
  scratchTo?(durationMs: number, style: string): void
  checkTapeRampCompleted?(): boolean
  checkScratchEffectCompleted?(): boolean
  getEffectiveRate?(): number
  setLoudnessNormalizer?(enabled: boolean): void
  destroy(): void
  read?(): unknown
}

export interface VoiceTransportState {
  status: VoiceConnectionStatus
  ping: number
  connected: boolean
  room: string | null
  reason?: string
}

export interface VoiceTransport {
  connect(creds: VoiceCredentials): Promise<void>
  updateCredentials(creds: Partial<VoiceCredentials>): Promise<void>
  pushPcmFrame(
    frame: Int16Array,
    sampleRate: number,
    channels: number
  ): Promise<boolean | undefined>
  clearQueue?(): void
  setMute(muted: boolean): Promise<void>
  setDeaf(deafened: boolean): Promise<void>
  disconnect(reason?: string): Promise<void>
  getState(): VoiceTransportState
  onStateChange(
    cb: (state: VoiceTransportState, error?: Error) => void
  ): () => void
  setReceiveEnabled?(enabled: boolean): void
  onSpeakStart?(cb: (userId: string, streamId: number) => void): () => void
  onSpeakEnd?(cb: (userId: string, streamId: number) => void): () => void
  getSpeakStream?(streamId: number): Readable | null
}

export interface VoiceConnectionOptions {
  guildId: string
  userId: string
  channelId?: string | null
  room?: string | null
  transport?: 'fluxer' | 'fluxer-voice' | 'mock'
  autoReconnect?: boolean
  reconnectMaxAttempts?: number
  reconnectBaseDelayMs?: number
  receiveEnabled?: boolean
  defaultRoomPattern?: string
  selfMute?: boolean
  selfDeaf?: boolean
}

export interface VoiceConnection extends EventEmitter {
  guildId: string
  userId: string
  channelId?: string | null
  room?: string | null
  statistics: VoiceStatistics
  ping: number
  audioStream?: VoiceAudioStream | null
  playerState: VoicePlayerState
  voiceServer: { token: string; endpoint: string } | null
  stuckTimeout: number
  ssrcs?: Map<number, { stream?: Readable }>

  on(
    event: 'stateChange',
    listener: (
      oldState: VoiceConnectionState | null,
      newState: VoiceConnectionState
    ) => void
  ): this
  on(
    event: 'playerStateChange',
    listener: (
      oldState: VoicePlayerState | null,
      newState: VoicePlayerState
    ) => void
  ): this
  on(event: 'error', listener: (error: Error) => void): this
  on(event: 'stuck', listener: () => void): this
  on(
    event: 'speakStart',
    listener: (userId: string, ssrc: number) => void
  ): this
  on(event: 'speakEnd', listener: (userId: string, ssrc: number) => void): this
  on(event: string, listener: (...args: unknown[]) => void): this

  play(resource: unknown): VoiceAudioStream | null | undefined
  cancelPlaybackTimers?(): void
  stop(reason?: string): void
  pause(reason?: string): void
  unpause(reason?: string): void
  destroy(): void
  voiceStateUpdate(state: {
    session_id: string
    channel_id?: string | null
    self_mute?: boolean
    self_deaf?: boolean
  }): void
  voiceServerUpdate(update: {
    token: string
    endpoint: string
    channel_id?: string | null
    room?: string | null
    connection_id?: string | null
    backend?: FluxerVoiceBackend
    p2p?: boolean
  }): void
  connect(callback?: () => void, reconnection?: boolean): void
  setReceiveEnabled?(enabled: boolean): void
  getSpeakStream?(ssrc: number): Readable | null
  setMute?(muted: boolean): Promise<void>
  setDeaf?(deafened: boolean): Promise<void>
}

export function isValidVoiceEndpoint(endpoint: string): boolean {
  const trimmed = endpoint.trim()
  if (!trimmed) return false
  if (trimmed.startsWith('wss://') || trimmed.startsWith('ws://')) {
    try {
      const parsed = new URL(trimmed)
      return Boolean(parsed.hostname)
    } catch {
      return false
    }
  }
  return false
}

export function isValidFluxerVoiceEndpoint(endpoint: string): boolean {
  const trimmed = endpoint.trim()
  if (!trimmed) return false
  const candidate = /^[a-z][a-z\d+.-]*:\/\//i.test(trimmed)
    ? trimmed
    : `wss://${trimmed}`
  try {
    const parsed = new URL(candidate)
    return (
      (parsed.protocol === 'wss:' ||
        parsed.protocol === 'ws:' ||
        parsed.protocol === 'https:' ||
        parsed.protocol === 'http:') &&
      Boolean(parsed.hostname)
    )
  } catch {
    return false
  }
}

export function normalizeVoiceEndpoint(endpoint: string): string {
  const trimmed = endpoint.trim()
  if (trimmed.startsWith('wss://') || trimmed.startsWith('ws://')) {
    return trimmed
  }
  if (trimmed.startsWith('https://')) {
    return `wss://${trimmed.slice('https://'.length)}`
  }
  if (trimmed.startsWith('http://')) {
    return `ws://${trimmed.slice('http://'.length)}`
  }
  return `wss://${trimmed}`
}

export function hashParticipantId(identity: string): number {
  let hash = 2166136261
  for (let i = 0; i < identity.length; i++) {
    hash ^= identity.charCodeAt(i)
    hash = Math.imul(hash, 16777619)
  }
  return hash >>> 0
}
