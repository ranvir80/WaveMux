import dns from 'node:dns/promises'
import net from 'node:net'

const BLOCKED_HOSTNAMES = new Set([
  'localhost',
  'localhost.localdomain',
  'metadata.google.internal',
  'metadata.goog'
])

function isPrivateIpv4(ip: string): boolean {
  const parts = ip.split('.').map((n) => Number.parseInt(n, 10))
  if (parts.length !== 4 || parts.some((n) => Number.isNaN(n))) return true
  const [a = 0, b = 0] = parts
  if (a === 0 || a === 10 || a === 127) return true
  if (a === 100 && b >= 64 && b <= 127) return true
  if (a === 169 && b === 254) return true
  if (a === 172 && b >= 16 && b <= 31) return true
  if (a === 192 && b === 168) return true
  if (a >= 224) return true
  return false
}

export function isBlockedIp(rawIp: string): boolean {
  const normalized = rawIp.trim().toLowerCase()
  const v4MappedDotted = normalized.match(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/)
  if (v4MappedDotted?.[1]) {
    return isPrivateIpv4(v4MappedDotted[1])
  }
  const v4MappedHex = normalized.match(
    /^::ffff:([0-9a-f]{1,4}):([0-9a-f]{1,4})$/
  )
  if (v4MappedHex?.[1] && v4MappedHex[2]) {
    const hi = Number.parseInt(v4MappedHex[1], 16)
    const lo = Number.parseInt(v4MappedHex[2], 16)
    const dotted = `${(hi >> 8) & 0xff}.${hi & 0xff}.${(lo >> 8) & 0xff}.${lo & 0xff}`
    return isPrivateIpv4(dotted)
  }
  const family = net.isIP(normalized)
  if (family === 4) return isPrivateIpv4(normalized)
  if (family === 6) {
    if (normalized === '::1' || normalized === '::') return true
    // Unique local (fc00::/7), link-local (fe80::/10), multicast (ff00::/8)
    if (
      normalized.startsWith('fc') ||
      normalized.startsWith('fd') ||
      normalized.startsWith('fe8') ||
      normalized.startsWith('fe9') ||
      normalized.startsWith('fea') ||
      normalized.startsWith('feb') ||
      normalized.startsWith('ff')
    ) {
      return true
    }
    return false
  }
  return true
}

export async function assertPublicHttpUrl(rawUrl: string): Promise<URL> {
  let parsed: URL
  try {
    parsed = new URL(rawUrl)
  } catch {
    throw new Error('Invalid URL')
  }

  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new Error(`Unsupported URL protocol: ${parsed.protocol}`)
  }

  const hostname = parsed.hostname
    .replace(/^\[|\]$/g, '')
    .trim()
    .toLowerCase()
  if (!hostname) {
    throw new Error('URL is missing a hostname')
  }
  if (
    BLOCKED_HOSTNAMES.has(hostname) ||
    hostname.endsWith('.localhost') ||
    hostname.endsWith('.local') ||
    hostname.endsWith('.internal')
  ) {
    throw new Error(`Blocked internal hostname: ${hostname}`)
  }

  if (net.isIP(hostname) !== 0) {
    if (isBlockedIp(hostname)) {
      throw new Error(`Blocked private or loopback IP address: ${hostname}`)
    }
    return parsed
  }

  const records = await dns.lookup(hostname, { all: true })
  if (!records.length) {
    throw new Error(`DNS lookup returned no addresses for ${hostname}`)
  }
  for (const record of records) {
    if (isBlockedIp(record.address)) {
      throw new Error(
        `Blocked private or loopback IP address resolved for ${hostname}`
      )
    }
  }
  return parsed
}
