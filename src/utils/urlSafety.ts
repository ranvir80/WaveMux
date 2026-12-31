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

function expandIpv6(ip: string): number[] | null {
  const lower = ip.trim().toLowerCase()
  const v4SuffixMatch = lower.match(/^(.*:)(\d+\.\d+\.\d+\.\d+)$/)
  let source = lower
  if (v4SuffixMatch?.[1] && v4SuffixMatch[2]) {
    const octets = v4SuffixMatch[2]
      .split('.')
      .map((n) => Number.parseInt(n, 10))
    if (
      octets.length !== 4 ||
      octets.some((n) => n < 0 || n > 255 || Number.isNaN(n))
    ) {
      return null
    }
    const [a = 0, b = 0, c = 0, d = 0] = octets
    const hi = ((a << 8) | b).toString(16)
    const lo = ((c << 8) | d).toString(16)
    source = `${v4SuffixMatch[1]}${hi}:${lo}`
  }

  const halves = source.split('::')
  if (halves.length > 2) return null
  const left = halves[0] ? halves[0].split(':') : []
  const right = halves[1] ? halves[1].split(':') : []
  if (halves.length === 1 && left.length !== 8) return null
  const missing = 8 - (left.length + right.length)
  if (missing < 0) return null
  const groups =
    halves.length === 2
      ? [...left, ...new Array<string>(missing).fill('0'), ...right]
      : left
  if (groups.length !== 8) return null
  const nums = groups.map((g) => Number.parseInt(g, 16))
  if (nums.some((n) => Number.isNaN(n) || n < 0 || n > 0xffff)) return null
  return nums
}

function isBlockedIpv4Tuple(a: number, b: number): boolean {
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
  const family = net.isIP(normalized)
  if (family === 4) return isPrivateIpv4(normalized)
  if (family === 6) {
    const groups = expandIpv6(normalized)
    if (!groups) return true
    const [g0 = 0, g1 = 0, g2 = 0, g3 = 0, g4 = 0, g5 = 0, g6 = 0, g7 = 0] =
      groups
    const prefixZero = g0 === 0 && g1 === 0 && g2 === 0 && g3 === 0 && g4 === 0
    // Unspecified (::) and loopback (::1)
    if (prefixZero && g5 === 0 && g6 === 0 && (g7 === 0 || g7 === 1))
      return true
    // IPv4-compatible (::/96) and IPv4-mapped (::ffff:0:0/96)
    if (prefixZero && (g5 === 0 || g5 === 0xffff)) {
      return isBlockedIpv4Tuple((g6 >> 8) & 0xff, g6 & 0xff)
    }
    // NAT64 well-known prefix (64:ff9b::/96) and local-use (64:ff9b:1::/48)
    if (
      g0 === 0x0064 &&
      g1 === 0xff9b &&
      g2 === 0 &&
      g3 === 0 &&
      g4 === 0 &&
      g5 === 0
    ) {
      return isBlockedIpv4Tuple((g6 >> 8) & 0xff, g6 & 0xff)
    }
    if (g0 === 0x0064 && g1 === 0xff9b && g2 === 0x0001) return true
    // 6to4 (2002::/16) — inspect embedded IPv4
    if (g0 === 0x2002) {
      return isBlockedIpv4Tuple((g1 >> 8) & 0xff, g1 & 0xff)
    }
    // Teredo (2001::/32)
    if (g0 === 0x2001 && g1 === 0) return true
    // Unique local (fc00::/7), link-local (fe80::/10), multicast (ff00::/8)
    if ((g0 & 0xfe00) === 0xfc00) return true
    if ((g0 & 0xffc0) === 0xfe80) return true
    if ((g0 & 0xff00) === 0xff00) return true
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
