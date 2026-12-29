export interface FluxerRoomOptions {
  guildId?: string | null
  channelId?: string | null
  room?: string | null
  stageShard?: number | null
  isDm?: boolean
  pattern?: string | null
}

export const DEFAULT_FLUXER_ROOM_PATTERN = 'guild_{guildId}_channel_{channelId}'

export function resolveFluxerRoomName(options: FluxerRoomOptions): string {
  const explicit = options.room?.trim()
  if (explicit) return explicit

  const channelId = options.channelId?.trim() || options.guildId?.trim() || ''
  if (!channelId) {
    throw new Error(
      'Cannot resolve Fluxer LiveKit room: missing guildId, channelId, and room.'
    )
  }

  if (options.isDm) {
    return `dm_channel_${channelId}`
  }

  const guildId = options.guildId?.trim()
  if (!guildId) {
    return `dm_channel_${channelId}`
  }

  const base = options.pattern?.trim() || DEFAULT_FLUXER_ROOM_PATTERN
  const resolved = base
    .replaceAll('{guildId}', guildId)
    .replaceAll('{channelId}', channelId)

  if (
    typeof options.stageShard === 'number' &&
    Number.isInteger(options.stageShard) &&
    options.stageShard >= 0
  ) {
    return `${resolved}_s${options.stageShard}`
  }

  return resolved
}
