import { Buffer } from 'node:buffer'
import crypto from 'node:crypto'
import { EventEmitter } from 'node:events'
import type { IncomingMessage } from 'node:http'
import type { Socket } from 'node:net'

const TLS_MAX_SEND_SIZE = 2 ** 14
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
const DEFAULT_MAX_PAYLOAD_BYTES = 16 * 1024 * 1024
const UTF8_DECODER = new TextDecoder('utf-8', { fatal: true })

function ignoreLateSocketError(): void {}

function truncateUtf8Bytes(input: string, maxBytes: number): string {
  const buf = Buffer.from(input, 'utf8')
  if (buf.length <= maxBytes) return input
  let end = maxBytes
  // Step back over UTF-8 continuation bytes (0b10xxxxxx) so we never cut a codepoint.
  while (end > 0 && ((buf[end] ?? 0) & 0xc0) === 0x80) {
    end--
  }
  return buf.subarray(0, end).toString('utf8')
}

function decodeUtf8Strict(buffer: Buffer): string | null {
  try {
    return UTF8_DECODER.decode(buffer)
  } catch {
    return null
  }
}

interface ParsedFrame {
  opcode: number
  fin: boolean
  payload: Buffer
  masked: boolean
  payloadLength: number
  consumed: number
  invalid: boolean
  tooLarge?: boolean
}

interface FrameOptions {
  len: number
  fin: boolean
  opcode: number
}

function invalidFrame(tooLarge = false): ParsedFrame {
  return {
    opcode: 0,
    fin: false,
    payload: Buffer.alloc(0),
    masked: false,
    payloadLength: 0,
    consumed: 0,
    invalid: true,
    tooLarge
  }
}

function tryParseFrame(buffer: Buffer, maxPayload: number): ParsedFrame | null {
  if (buffer.length < 2) return null

  const firstByte = buffer[0] ?? 0
  const secondByte = buffer[1] ?? 0

  const fin = (firstByte & 0x80) === 0x80
  const rsv = firstByte & 0x70
  const opcode = firstByte & 0x0f
  const masked = (secondByte & 0x80) === 0x80

  const isKnownOpcode =
    opcode === 0x0 ||
    opcode === 0x1 ||
    opcode === 0x2 ||
    opcode === 0x8 ||
    opcode === 0x9 ||
    opcode === 0xa
  const isControlFrame = opcode >= 0x8

  if (rsv !== 0 || !isKnownOpcode) return invalidFrame()
  if (isControlFrame && !fin) return invalidFrame()

  let payloadLength = secondByte & 0x7f
  let offset = 2

  if (payloadLength === 126) {
    if (buffer.length < 4) return null
    payloadLength = buffer.readUInt16BE(2)
    offset = 4
  } else if (payloadLength === 127) {
    if (buffer.length < 10) return null
    const high = buffer.readUInt32BE(2)
    const low = buffer.readUInt32BE(6)
    if (high & 0x80000000) return invalidFrame()
    payloadLength = high * 2 ** 32 + low
    offset = 10
  }

  if (isControlFrame && payloadLength > 125) return invalidFrame()
  if (payloadLength > maxPayload) return invalidFrame(true)
  if (!masked) return invalidFrame()
  if (buffer.length < offset + 4) return null

  const mask = buffer.subarray(offset, offset + 4)
  offset += 4

  if (buffer.length < offset + payloadLength) return null

  const payload = buffer.subarray(offset, offset + payloadLength)
  const unmasked = Buffer.allocUnsafe(payloadLength)
  for (let i = 0; i < payloadLength; i++) {
    unmasked[i] = (payload[i] ?? 0) ^ (mask[i & 3] ?? 0)
  }

  return {
    opcode,
    fin,
    payload: unmasked,
    masked,
    payloadLength,
    consumed: offset + payloadLength,
    invalid: false
  }
}

function hasValidUpgradeHeaders(req: IncomingMessage): string | null {
  const wsKey = req.headers['sec-websocket-key']
  if (!wsKey || Array.isArray(wsKey) || wsKey.trim().length === 0) return null

  const upgrade = req.headers.upgrade
  if (typeof upgrade !== 'string' || upgrade.toLowerCase() !== 'websocket') {
    return null
  }

  const connection = req.headers.connection
  if (
    typeof connection !== 'string' ||
    !connection
      .toLowerCase()
      .split(',')
      .some((token) => token.trim() === 'upgrade')
  ) {
    return null
  }

  const version = req.headers['sec-websocket-version']
  if (version !== '13') return null

  return wsKey.trim()
}

export interface WebSocketServerOptions {
  maxPayload?: number
  noServer?: boolean
}

export class WebsocketConnection extends EventEmitter {
  public req: IncomingMessage | null
  public socket: Socket | null
  private cachedData: Buffer[] = []
  private cachedLength = 0
  private fragmentOpcode: number | null = null
  private recvChunks: Buffer[] = []
  private recvLength = 0
  private closed = false
  private readonly maxPayload: number

  constructor(
    req: IncomingMessage,
    socket: Socket,
    head: Buffer,
    addHeaders?: Record<string, string> | null,
    maxPayload = DEFAULT_MAX_PAYLOAD_BYTES
  ) {
    super()

    this.req = req
    this.socket = socket
    this.maxPayload = maxPayload

    socket.setNoDelay()
    socket.setKeepAlive(true)

    const wsKey = hasValidUpgradeHeaders(req)
    if (!wsKey) {
      socket.on('error', ignoreLateSocketError)
      socket.end(
        'HTTP/1.1 400 Bad Request\r\nContent-Type: text/plain\r\nContent-Length: 26\r\n\r\nInvalid WebSocket upgrade.'
      )
      this.socket = null
      this.req = null
      this.closed = true
      return
    }

    if (head.length !== 0) socket.unshift(head)

    const accept = crypto
      .createHash('sha1')
      .update(wsKey + WS_GUID)
      .digest('base64')

    const headers = [
      'HTTP/1.1 101 Switching Protocols',
      'Upgrade: websocket',
      'Connection: Upgrade',
      `Sec-WebSocket-Accept: ${accept}`,
      'Sec-WebSocket-Version: 13'
    ]

    if (addHeaders) {
      for (const [key, value] of Object.entries(addHeaders)) {
        headers.push(`${key}: ${value}`)
      }
    }

    socket.write(`${headers.join('\r\n')}\r\n\r\n`)

    socket.on('data', (data: Buffer) => this.handleData(data))
    req.on('error', (err: Error) => this.handleFatalError(err))
    socket.on('error', (err: Error) => this.handleFatalError(err))
    socket.on('end', () => this.handleSocketClose(true))
    socket.on('close', () => this.handleSocketClose(false))
  }

  private getRecvBuffer(): Buffer {
    if (this.recvChunks.length === 0) return Buffer.alloc(0)
    if (this.recvChunks.length === 1) return this.recvChunks[0] as Buffer
    const merged = Buffer.concat(this.recvChunks, this.recvLength)
    this.recvChunks = [merged]
    return merged
  }

  private handleData(data: Buffer): void {
    if (!this.socket || this.closed) return
    if (data.length === 0) return

    this.recvChunks.push(data)
    this.recvLength += data.length

    if (this.recvLength > this.maxPayload * 2) {
      this.protocolError(1009, 'message too big')
      return
    }

    let recvBuffer = this.getRecvBuffer()

    while (this.socket && !this.closed) {
      const frame = tryParseFrame(recvBuffer, this.maxPayload)
      if (!frame) break

      if (frame.invalid) {
        this.protocolError(
          frame.tooLarge ? 1009 : 1002,
          frame.tooLarge ? 'message too big' : 'protocol error'
        )
        return
      }

      const remaining = recvBuffer.subarray(frame.consumed)
      this.recvLength = remaining.length
      if (remaining.length === 0) {
        this.recvChunks = []
        recvBuffer = Buffer.alloc(0)
      } else {
        // Copy out when slab is much larger than remainder to avoid pinning memory.
        const compact =
          remaining.buffer.byteLength > remaining.length * 4
            ? Buffer.from(remaining)
            : remaining
        this.recvChunks = [compact]
        recvBuffer = compact
      }

      switch (frame.opcode) {
        case 0x0: {
          if (this.fragmentOpcode === null) {
            this.protocolError(1002, 'protocol error')
            return
          }
          if (this.cachedLength + frame.payload.length > this.maxPayload) {
            this.protocolError(1009, 'message too big')
            return
          }
          this.cachedData.push(frame.payload)
          this.cachedLength += frame.payload.length
          if (frame.fin) {
            const msg = Buffer.concat(this.cachedData, this.cachedLength)
            const op = this.fragmentOpcode
            this.cachedData = []
            this.cachedLength = 0
            this.fragmentOpcode = null
            if (op === 0x1) {
              const decoded = decodeUtf8Strict(msg)
              if (decoded === null) {
                this.protocolError(1007, 'invalid utf-8')
                return
              }
              this.emit('message', decoded)
            } else {
              this.emit('message', msg)
            }
          }
          break
        }
        case 0x1:
        case 0x2: {
          if (this.fragmentOpcode !== null) {
            this.protocolError(1002, 'protocol error')
            return
          }
          if (frame.fin) {
            if (frame.opcode === 0x1) {
              const decoded = decodeUtf8Strict(frame.payload)
              if (decoded === null) {
                this.protocolError(1007, 'invalid utf-8')
                return
              }
              this.emit('message', decoded)
            } else {
              this.emit('message', frame.payload)
            }
          } else {
            this.fragmentOpcode = frame.opcode
            this.cachedData = [frame.payload]
            this.cachedLength = frame.payload.length
          }
          break
        }
        case 0x8: {
          this.handleCloseFrame(frame.payload)
          return
        }
        case 0x9: {
          this.sendFrame(frame.payload, {
            len: frame.payload.length,
            fin: true,
            opcode: 0xa
          })
          break
        }
        case 0xa: {
          this.emit('pong')
          break
        }
        default: {
          this.protocolError(1002, 'protocol error')
          return
        }
      }
    }
  }

  private handleCloseFrame(payload: Buffer): void {
    if (payload.length === 1) {
      this.protocolError(1002, 'protocol error')
      return
    }
    if (payload.length < 2) {
      this.finalizeSocket(1005, '', true)
      return
    }
    const code = payload.readUInt16BE(0)
    const reason = decodeUtf8Strict(payload.subarray(2))
    const reserved = code === 1004 || code === 1005 || code === 1006
    const invalidRange =
      (code >= 1015 && code <= 2999) || code < 1000 || code > 4999
    if (
      reserved ||
      invalidRange ||
      reason === null ||
      payload.length - 2 > 123
    ) {
      this.protocolError(1002, 'protocol error')
      return
    }
    this.finalizeSocket(code, reason, true)
  }

  private handleFatalError(err: Error): void {
    this.finalizeSocket(1006, `Error: ${err.message}`, false)
  }

  private handleSocketClose(callEnd: boolean): void {
    this.finalizeSocket(1006, null, callEnd)
  }

  private finalizeSocket(
    code: number,
    reason: string | null,
    gracefulEnd: boolean
  ): void {
    if (this.closed) return
    this.closed = true
    const activeSocket = this.socket
    this.socket = null
    this.req = null
    this.recvChunks = []
    this.recvLength = 0
    this.cachedData = []
    this.cachedLength = 0

    if (activeSocket) {
      // Keep a no-op error handler so late async socket errors never crash the process.
      activeSocket.on('error', ignoreLateSocketError)
      if (gracefulEnd) {
        activeSocket.end()
      } else {
        activeSocket.destroy()
      }
    }
    this.emit('close', code, reason)
  }

  private protocolError(code: number, reason: string): void {
    if (this.closed) return
    this.close(code, reason)
    const activeSocket = this.socket
    this.closed = true
    this.socket = null
    this.req = null
    this.recvChunks = []
    this.recvLength = 0
    this.cachedData = []
    this.cachedLength = 0

    if (activeSocket) {
      activeSocket.on('error', ignoreLateSocketError)
      activeSocket.end()
      const killTimer = setTimeout(() => {
        if (!activeSocket.destroyed) activeSocket.destroy()
      }, 250)
      if (typeof killTimer.unref === 'function') killTimer.unref()
    }
    this.emit('close', code, reason)
  }

  send(data: string | Buffer | ArrayBuffer | ArrayBufferView): boolean {
    if (!this.socket || this.closed) return false

    let payload: Buffer
    let opcode: number
    if (
      Buffer.isBuffer(data) ||
      data instanceof ArrayBuffer ||
      ArrayBuffer.isView(data)
    ) {
      payload = ArrayBuffer.isView(data)
        ? Buffer.from(
            new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
          )
        : Buffer.from(data)
      opcode = 0x2
    } else {
      payload = Buffer.from(String(data))
      opcode = 0x1
    }

    const maxPayloadPerFrame = TLS_MAX_SEND_SIZE - 4
    if (payload.length <= maxPayloadPerFrame) {
      return this.sendFrame(payload, {
        len: payload.length,
        fin: true,
        opcode
      })
    }

    const activeSocket = this.socket
    activeSocket.cork()
    try {
      for (
        let offset = 0;
        offset < payload.length;
        offset += maxPayloadPerFrame
      ) {
        const end = Math.min(offset + maxPayloadPerFrame, payload.length)
        const chunk = payload.subarray(offset, end)
        this.sendFrame(chunk, {
          len: chunk.length,
          fin: end === payload.length,
          opcode: offset === 0 ? opcode : 0x0
        })
      }
    } finally {
      if (!activeSocket.destroyed) activeSocket.uncork()
    }
    return true
  }

  destroy(): void {
    this.finalizeSocket(1006, 'destroyed', false)
  }

  makeFHeader(options: FrameOptions): Buffer {
    let headerLen = 2
    let payloadLen = options.len
    if (options.len >= 65536) {
      headerLen += 8
      payloadLen = 127
    } else if (options.len > 125) {
      headerLen += 2
      payloadLen = 126
    }

    const header = Buffer.allocUnsafe(headerLen)
    header[0] = options.fin ? options.opcode | 0x80 : options.opcode
    header[1] = payloadLen

    if (payloadLen === 126) {
      header.writeUInt16BE(options.len, 2)
    } else if (payloadLen === 127) {
      const bigLen = BigInt(options.len)
      header.writeUInt32BE(Number((bigLen >> 32n) & 0xffffffffn), 2)
      header.writeUInt32BE(Number(bigLen & 0xffffffffn), 6)
    }
    return header
  }

  sendFrame(data: Buffer, options: FrameOptions): boolean {
    if (!this.socket || this.socket.destroyed) return false
    this.socket.write(this.makeFHeader(options))
    this.socket.write(data)
    return true
  }

  close(code?: number, reason?: string): boolean {
    const closeReason = truncateUtf8Bytes(reason || 'normal close', 123)
    const reasonLen = Buffer.byteLength(closeReason, 'utf8')
    const data = Buffer.allocUnsafe(2 + reasonLen)
    data.writeUInt16BE(code || 1000)
    data.write(closeReason, 2, 'utf8')
    return this.sendFrame(data, {
      len: data.length,
      fin: true,
      opcode: 0x08
    })
  }
}

export class WaveMuxWebSocketServer extends EventEmitter {
  private readonly maxPayload: number

  constructor(options: WebSocketServerOptions = {}) {
    super()
    this.maxPayload = options.maxPayload ?? DEFAULT_MAX_PAYLOAD_BYTES
  }

  handleUpgrade(
    req: IncomingMessage,
    socket: Socket,
    head: Buffer,
    headers: Record<string, string> | null,
    callback: (ws: WebsocketConnection) => void
  ): void {
    if (!socket.readable || !socket.writable) {
      socket.on('error', ignoreLateSocketError)
      socket.destroy()
      return
    }
    const connection = new WebsocketConnection(
      req,
      socket,
      head,
      headers,
      this.maxPayload
    )
    if (!connection.socket || !socket.readable || !socket.writable) {
      return
    }
    callback(connection)
  }
}

export default WaveMuxWebSocketServer
