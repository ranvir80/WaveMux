import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import http from 'node:http'
import net from 'node:net'
import { describe, it } from 'node:test'
import { WaveMuxWebSocketServer } from './index.ts'

function encodeClientFrame(
  payload: Buffer,
  opcode: number,
  fin = true
): Buffer {
  const mask = crypto.randomBytes(4)
  let headerLen = 2
  let lenByte = payload.length
  if (payload.length >= 65536) {
    headerLen += 8
    lenByte = 127
  } else if (payload.length > 125) {
    headerLen += 2
    lenByte = 126
  }
  const header = Buffer.allocUnsafe(headerLen + 4)
  header[0] = fin ? opcode | 0x80 : opcode
  header[1] = lenByte | 0x80
  let offset = 2
  if (lenByte === 126) {
    header.writeUInt16BE(payload.length, 2)
    offset = 4
  } else if (lenByte === 127) {
    header.writeUInt32BE(0, 2)
    header.writeUInt32BE(payload.length, 6)
    offset = 10
  }
  mask.copy(header, offset)

  const masked = Buffer.allocUnsafe(payload.length)
  for (let i = 0; i < payload.length; i++) {
    masked[i] = (payload[i] ?? 0) ^ (mask[i & 3] ?? 0)
  }
  return Buffer.concat([header, masked])
}

function readServerFrame(
  buf: Buffer
): { opcode: number; payload: Buffer } | null {
  if (buf.length < 2) return null
  const opcode = (buf[0] ?? 0) & 0x0f
  const len = (buf[1] ?? 0) & 0x7f
  if (buf.length < 2 + len) return null
  return { opcode, payload: buf.subarray(2, 2 + len) }
}

async function startWsTestServer(maxPayload = 1024) {
  const wsServer = new WaveMuxWebSocketServer({ maxPayload })
  const messages: Array<string | Buffer> = []
  const closes: Array<{ code: number; reason: string | null }> = []

  const server = http.createServer()
  const activeSockets = new Set<net.Socket>()
  server.on('upgrade', (req, socket, head) => {
    const netSocket = socket as net.Socket
    activeSockets.add(netSocket)
    netSocket.once('close', () => activeSockets.delete(netSocket))
    wsServer.handleUpgrade(req, netSocket, head, null, (ws) => {
      ws.on('message', (data) => messages.push(data))
      ws.on('close', (code, reason) => closes.push({ code, reason }))
    })
  })

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const port = (server.address() as net.AddressInfo).port

  return {
    port,
    messages,
    closes,
    close: () =>
      new Promise<void>((resolve) => {
        for (const s of activeSockets) s.destroy()
        server.closeAllConnections?.()
        server.close(() => resolve())
      })
  }
}

async function openRawWs(port: number, headers: Record<string, string> = {}) {
  const key = crypto.randomBytes(16).toString('base64')
  const baseHeaders: Record<string, string> = {
    Host: `127.0.0.1:${port}`,
    Upgrade: 'websocket',
    Connection: 'Upgrade',
    'Sec-WebSocket-Key': key,
    'Sec-WebSocket-Version': '13',
    ...headers
  }
  const reqText = [
    'GET / HTTP/1.1',
    ...Object.entries(baseHeaders).map(([k, v]) => `${k}: ${v}`),
    '',
    ''
  ].join('\r\n')

  return new Promise<{ socket: net.Socket; head: string }>(
    (resolve, reject) => {
      const socket = net.connect(port, '127.0.0.1')
      let acc = ''
      const onData = (chunk: Buffer) => {
        acc += chunk.toString('latin1')
        const idx = acc.indexOf('\r\n\r\n')
        if (idx !== -1) {
          socket.off('data', onData)
          const leftover = chunk.subarray(
            Buffer.byteLength(acc.slice(0, idx + 4), 'latin1')
          )
          if (leftover.length > 0) socket.unshift(leftover)
          resolve({ socket, head: acc.slice(0, idx + 4) })
        }
      }
      socket.on('data', onData)
      socket.on('error', reject)
      socket.on('connect', () => {
        socket.write(reqText)
      })
    }
  )
}

describe('Hardened WaveMuxWebSocketServer', () => {
  it('rejects upgrade requests with invalid Sec-WebSocket-Version', async () => {
    const srv = await startWsTestServer()
    try {
      const { socket, head } = await openRawWs(srv.port, {
        'Sec-WebSocket-Version': '12'
      })
      socket.destroy()
      assert.match(head, /400 Bad Request/)
    } finally {
      await srv.close()
    }
  })

  it('reassembles fragmented UTF-8 text frames', async () => {
    const wsServer = new WaveMuxWebSocketServer({ maxPayload: 1024 })
    const server = http.createServer()
    const activeSockets = new Set<net.Socket>()
    let resolveMessage: (msg: string | Buffer) => void = () => {}
    const messagePromise = new Promise<string | Buffer>((resolve) => {
      resolveMessage = resolve
    })

    server.on('upgrade', (req, socket, head) => {
      const netSocket = socket as net.Socket
      activeSockets.add(netSocket)
      netSocket.once('close', () => activeSockets.delete(netSocket))
      wsServer.handleUpgrade(req, netSocket, head, null, (ws) => {
        ws.once('message', (data) => resolveMessage(data))
      })
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const port = (server.address() as net.AddressInfo).port
    try {
      const { socket, head } = await openRawWs(port)
      assert.match(head, /101 Switching Protocols/)
      socket.write(encodeClientFrame(Buffer.from('hello '), 0x1, false))
      socket.write(encodeClientFrame(Buffer.from('fluxer!'), 0x0, true))
      const msg = await messagePromise
      assert.equal(msg, 'hello fluxer!')
      socket.destroy()
    } finally {
      for (const s of activeSockets) s.destroy()
      server.closeAllConnections?.()
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }
  })

  it('closes with 1009 on oversized payload and 1007 on invalid UTF-8', async () => {
    const srv = await startWsTestServer(64)
    try {
      // Oversized payload
      const c1 = await openRawWs(srv.port)
      const frame1Promise = new Promise<Buffer>((resolve) =>
        c1.socket.once('data', resolve)
      )
      c1.socket.write(encodeClientFrame(Buffer.alloc(128, 0x41), 0x2, true))
      const raw1 = await frame1Promise
      const f1 = readServerFrame(raw1)
      assert.equal(f1?.opcode, 0x8)
      assert.equal(f1?.payload.readUInt16BE(0), 1009)
      c1.socket.destroy()

      // Invalid UTF-8 text frame
      const c2 = await openRawWs(srv.port)
      const frame2Promise = new Promise<Buffer>((resolve) =>
        c2.socket.once('data', resolve)
      )
      c2.socket.write(encodeClientFrame(Buffer.from([0xff, 0xfe]), 0x1, true))
      const raw2 = await frame2Promise
      const f2 = readServerFrame(raw2)
      assert.equal(f2?.opcode, 0x8)
      assert.equal(f2?.payload.readUInt16BE(0), 1007)
      c2.socket.destroy()
    } finally {
      await srv.close()
    }
  })

  it('truncates multi-byte UTF-8 close reasons cleanly without splitting codepoints', async () => {
    const wsServer = new WaveMuxWebSocketServer()
    const server = http.createServer()
    let sentClose: Buffer | null = null
    server.on('upgrade', (req, socket, head) => {
      wsServer.handleUpgrade(req, socket as net.Socket, head, null, (ws) => {
        setTimeout(() => ws.close(1000, 'é'.repeat(80)), 10)
      })
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const port = (server.address() as net.AddressInfo).port
    try {
      const { socket } = await openRawWs(port)
      sentClose = await new Promise<Buffer>((resolve) =>
        socket.once('data', resolve)
      )
      socket.destroy()
      const frame = readServerFrame(sentClose)
      assert.equal(frame?.opcode, 0x8)
      const reasonBytes = frame?.payload.subarray(2) ?? Buffer.alloc(0)
      assert.ok(reasonBytes.length <= 123)
      // Must decode cleanly with strict UTF-8 decoder (no lone continuation byte).
      const decoded = new TextDecoder('utf-8', { fatal: true }).decode(
        reasonBytes
      )
      assert.equal(decoded.length, reasonBytes.length / 2)
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }
  })
})
