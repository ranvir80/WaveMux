import { Buffer } from 'node:buffer'
import type { Readable } from 'node:stream'

import type { SessionSocket } from '../typings/index.types.ts'
import type {
  ActiveStreamEntry,
  ExtendedVoiceConnection,
  VoiceRelay,
  VoiceRelayOptions
} from '../typings/voice/voice.types.ts'
import type { VoiceConnection } from './types.ts'
import {
  buildVoiceFrame,
  parseVoiceFrameHeader,
  resolveVoiceFormat,
  VOICE_FORMATS,
  VOICE_FRAME_OPS
} from './voiceFrames.ts'

const EMPTY_BUFFER = Buffer.alloc(0)
type OpusModule = typeof import('../playback/opus/Opus.ts')
type OpusEncoderInstance = InstanceType<OpusModule['Encoder']>

let opusEncoderPromise: Promise<OpusModule['Encoder']> | null = null

const getOpusEncoder = async (): Promise<OpusModule['Encoder']> => {
  if (!opusEncoderPromise) {
    opusEncoderPromise = import('../playback/opus/Opus.ts').then(
      (opusModule) => opusModule.Encoder
    )
  }
  return opusEncoderPromise
}

/**
 * Creates a voice relay for forwarding received Fluxer LiveKit PCM audio streams.
 * Incoming transport streams are raw 48kHz stereo s16le PCM. When format is 'opus',
 * each stream gets its own isolated OpusEncoder; otherwise PCM is forwarded directly.
 */
export function createVoiceRelay({
  enabled,
  format,
  sendFrame,
  logger
}: VoiceRelayOptions): VoiceRelay | null {
  if (!enabled || typeof sendFrame !== 'function') {
    return null
  }

  const formatInfo = resolveVoiceFormat(format, logger)
  const activeStreams = new Map<string, ActiveStreamEntry>()
  const streamGenerations = new Map<string, number>()

  const nextGeneration = (key: string): number => {
    const gen = (streamGenerations.get(key) ?? 0) + 1
    streamGenerations.set(key, gen)
    return gen
  }

  const now = (): number => Date.now() >>> 0

  const safeSend = (frame: Buffer): void => {
    try {
      sendFrame(frame)
    } catch (err) {
      if (logger) {
        logger(
          'error',
          'Voice',
          `Failed to send voice frame: ${(err as Error).message}`
        )
      }
    }
  }

  const cleanupStream = (key: string): ActiveStreamEntry | null => {
    const entry = activeStreams.get(key)
    if (!entry) return null

    entry.dataStream.off('data', entry.onData)
    entry.dataStream.off('end', entry.onEnd)
    entry.dataStream.off('close', entry.onEnd)
    entry.dataStream.off('error', entry.onError)
    if (entry.stream !== entry.dataStream && 'off' in entry.stream) {
      ;(entry.stream as Readable).off('error', entry.onError)
    }

    if (entry.decoder) {
      try {
        if ('unpipe' in entry.stream) {
          ;(entry.stream as Readable).unpipe(
            entry.decoder as unknown as NodeJS.WritableStream
          )
        }
        entry.decoder.destroy()
      } catch {}
    }

    activeStreams.delete(key)
    return entry
  }

  const handleSpeakStart = async (
    guildId: string,
    userId: string,
    ssrc: number,
    connection: VoiceConnection
  ): Promise<void> => {
    const key = `${guildId}:${ssrc}`
    if (activeStreams.has(key)) return

    const stream = connection.getSpeakStream?.(ssrc)
    if (!stream) return

    const generation = nextGeneration(key)
    const conn = connection as ExtendedVoiceConnection
    const attachToken = conn._voiceRelaySpeakStart

    let encoder: OpusEncoderInstance | null = null
    let dataStream: Readable | OpusEncoderInstance = stream
    let formatCode = formatInfo.code

    if (formatInfo.name === 'opus') {
      try {
        const OpusEncoder = await getOpusEncoder()
        // Abort if speakEnd, detach(), or a re-attach ran while loading the Opus encoder.
        if (
          !conn._voiceRelayAttached ||
          conn._voiceRelaySpeakStart !== attachToken ||
          streamGenerations.get(key) !== generation ||
          activeStreams.has(key) ||
          stream.destroyed
        ) {
          return
        }
        encoder = new OpusEncoder({ rate: 48000, channels: 2 })
        stream.pipe(encoder)
        dataStream = encoder
      } catch (err) {
        if (
          !conn._voiceRelayAttached ||
          conn._voiceRelaySpeakStart !== attachToken ||
          streamGenerations.get(key) !== generation ||
          activeStreams.has(key) ||
          stream.destroyed
        ) {
          return
        }
        // Fall back to PCM for this stream only; do not mutate global format state.
        formatCode = VOICE_FORMATS.pcm_s16le
        if (logger) {
          logger(
            'warn',
            'Voice',
            `Opus encode unavailable for stream ${key} (${(err as Error).message}); sending pcm_s16le.`
          )
        }
      }
    }

    const startFrame = buildVoiceFrame(
      VOICE_FRAME_OPS.start,
      formatCode,
      guildId,
      userId,
      ssrc,
      now(),
      EMPTY_BUFFER
    )
    safeSend(startFrame)

    const onData = (chunk: Buffer): void => {
      const frame = buildVoiceFrame(
        VOICE_FRAME_OPS.data,
        formatCode,
        guildId,
        userId,
        ssrc,
        now(),
        chunk
      )
      safeSend(frame)
    }

    const onEnd = (): void => {
      handleSpeakStop(guildId, userId, ssrc)
    }

    const onError = (err: Error): void => {
      if (logger) {
        logger('warn', 'Voice', `Voice stream error: ${err?.message || err}`)
      }
      handleSpeakStop(guildId, userId, ssrc)
    }

    if (dataStream !== stream) {
      stream.once('error', onError)
    }
    dataStream.on('data', onData)
    dataStream.once('end', onEnd)
    dataStream.once('close', onEnd)
    dataStream.once('error', onError)

    activeStreams.set(key, {
      stream,
      dataStream: dataStream as unknown as Readable,
      decoder: encoder as unknown as ActiveStreamEntry['decoder'],
      formatCode,
      onData,
      onEnd,
      onError,
      userId
    })
  }

  const handleSpeakStop = (
    guildId: string,
    userId: string,
    ssrc: number
  ): void => {
    const key = `${guildId}:${ssrc}`
    nextGeneration(key)
    const entry = cleanupStream(key)
    const finalUserId = entry?.userId || userId
    const formatCode = entry?.formatCode ?? formatInfo.code
    if (!finalUserId) return

    const stopFrame = buildVoiceFrame(
      VOICE_FRAME_OPS.stop,
      formatCode,
      guildId,
      finalUserId,
      ssrc,
      now(),
      EMPTY_BUFFER
    )
    safeSend(stopFrame)
  }

  const attach = (connection: VoiceConnection, guildId: string): void => {
    const conn = connection as ExtendedVoiceConnection
    if (!conn || conn._voiceRelayAttached) return
    conn._voiceRelayAttached = true

    const speakStartHandler = (userId: string, ssrc: number) => {
      void handleSpeakStart(guildId, userId, ssrc, connection).catch(
        (err: Error) => {
          if (logger) {
            logger(
              'warn',
              'Voice',
              `Failed to initialize voice relay stream: ${err.message}`
            )
          }
        }
      )
    }
    const speakEndHandler = (userId: string, ssrc: number) => {
      handleSpeakStop(guildId, userId, ssrc)
    }

    conn._voiceRelaySpeakStart = speakStartHandler
    conn._voiceRelaySpeakEnd = speakEndHandler

    conn.on('speakStart', speakStartHandler)
    conn.on('speakEnd', speakEndHandler)
  }

  const detach = (connection: VoiceConnection): void => {
    const conn = connection as ExtendedVoiceConnection
    if (!conn._voiceRelayAttached) return
    if (conn._voiceRelaySpeakStart) {
      conn.removeListener('speakStart', conn._voiceRelaySpeakStart)
    }
    if (conn._voiceRelaySpeakEnd) {
      conn.removeListener('speakEnd', conn._voiceRelaySpeakEnd)
    }
    const prefix = `${conn.guildId}:`
    for (const key of [...streamGenerations.keys()]) {
      if (key.startsWith(prefix)) {
        streamGenerations.delete(key)
      }
    }
    for (const key of [...activeStreams.keys()]) {
      if (key.startsWith(prefix)) {
        cleanupStream(key)
      }
    }
    conn._voiceRelayAttached = false
  }

  return { attach, detach }
}

export class VoiceRouter {
  public readonly sockets: Map<string, Set<SessionSocket>> = new Map()

  registerSocket(guildId: string, socket: SessionSocket): void {
    if (!guildId || !socket) return

    let set = this.sockets.get(guildId)
    if (!set) {
      set = new Set()
      this.sockets.set(guildId, set)
    }
    set.add(socket)

    const cleanup = (): void => {
      const current = this.sockets.get(guildId)
      if (!current) return
      current.delete(socket)
      if (current.size === 0) this.sockets.delete(guildId)
    }

    socket.on('close', cleanup)
    socket.on('error', cleanup)
  }

  handleFrame(frame: Buffer): void {
    const header = parseVoiceFrameHeader(frame)
    if (!header?.guildId) return

    const targets = this.sockets.get(header.guildId)
    if (!targets || targets.size === 0) return

    for (const socket of targets) {
      try {
        socket.send(frame)
      } catch {}
    }
  }
}
