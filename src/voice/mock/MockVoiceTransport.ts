import { resolveFluxerRoomName } from '../fluxer/room.ts'
import type {
  VoiceCredentials,
  VoiceTransport,
  VoiceTransportState
} from '../types.ts'

export interface MockVoiceSnapshot {
  credentials: VoiceCredentials | null
  state: VoiceTransportState
  framesReceived: number
  samplesReceived: number
  muted: boolean
  deafened: boolean
  connectCount: number
  updateCount: number
  disconnectCount: number
  lastDisconnectReason: string | null
  tokenHistory: string[]
}

export class MockVoiceTransport implements VoiceTransport {
  private state: VoiceTransportState = {
    status: 'disconnected',
    ping: 0,
    connected: false,
    room: null
  }
  private credentials: VoiceCredentials | null = null
  private listeners = new Set<
    (state: VoiceTransportState, error?: Error) => void
  >()
  private framesReceived = 0
  private samplesReceived = 0
  private muted = false
  private deafened = false
  private connectCount = 0
  private updateCount = 0
  private disconnectCount = 0
  private lastDisconnectReason: string | null = null
  private tokenHistory: string[] = []

  async connect(creds: VoiceCredentials): Promise<void> {
    this.connectCount++
    this.credentials = { ...creds }
    this.tokenHistory.push(creds.token)
    this.muted = Boolean(creds.selfMute)
    this.deafened = Boolean(creds.selfDeaf)
    const room = resolveFluxerRoomName({
      guildId: creds.guildId,
      channelId: creds.channelId,
      room: creds.room
    })
    this.setState({ status: 'connecting', ping: 0, connected: false, room })
    this.setState({ status: 'connected', ping: 12, connected: true, room })
  }

  async updateCredentials(creds: Partial<VoiceCredentials>): Promise<void> {
    this.updateCount++
    if (!this.credentials) {
      if (creds.endpoint && creds.token && creds.sessionId && creds.guildId) {
        await this.connect(creds as VoiceCredentials)
      }
      return
    }
    this.credentials = { ...this.credentials, ...creds }
    if (creds.token) this.tokenHistory.push(creds.token)
    const room = resolveFluxerRoomName({
      guildId: this.credentials.guildId,
      channelId: this.credentials.channelId,
      room: this.credentials.room
    })
    this.setState({
      status: 'connected',
      ping: this.state.ping || 12,
      connected: true,
      room,
      reason: 'credentials_updated'
    })
  }

  async pushPcmFrame(
    frame: Int16Array,
    _sampleRate: number,
    _channels: number
  ): Promise<boolean> {
    if (!this.state.connected) {
      throw new Error('MockVoiceTransport is not connected.')
    }
    this.framesReceived++
    this.samplesReceived += frame.length
    return true
  }

  async setMute(muted: boolean): Promise<void> {
    this.muted = muted
  }

  async setDeaf(deafened: boolean): Promise<void> {
    this.deafened = deafened
  }

  async disconnect(reason = 'requested'): Promise<void> {
    this.disconnectCount++
    this.lastDisconnectReason = reason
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
    this.listeners.add(cb)
    return () => {
      this.listeners.delete(cb)
    }
  }

  getSnapshot(): MockVoiceSnapshot {
    return {
      credentials: this.credentials ? { ...this.credentials } : null,
      state: this.getState(),
      framesReceived: this.framesReceived,
      samplesReceived: this.samplesReceived,
      muted: this.muted,
      deafened: this.deafened,
      connectCount: this.connectCount,
      updateCount: this.updateCount,
      disconnectCount: this.disconnectCount,
      lastDisconnectReason: this.lastDisconnectReason,
      tokenHistory: [...this.tokenHistory]
    }
  }

  private setState(next: VoiceTransportState, error?: Error): void {
    this.state = next
    for (const listener of this.listeners) {
      listener({ ...next }, error)
    }
  }
}
