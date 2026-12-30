export const PCM_SAMPLE_RATE = 48000
export const PCM_CHANNELS = 2
export const PCM_FRAME_DURATION_MS = 20
export const PCM_SAMPLES_PER_CHANNEL =
  (PCM_SAMPLE_RATE * PCM_FRAME_DURATION_MS) / 1000 // 960
export const PCM_INT16_SAMPLES_PER_FRAME =
  PCM_SAMPLES_PER_CHANNEL * PCM_CHANNELS // 1920
export const PCM_BYTES_PER_FRAME = PCM_INT16_SAMPLES_PER_FRAME * 2 // 3840
const EMPTY_BUFFER = Buffer.alloc(0)

export interface PacedFrameStats {
  framesSent: number
  framesDropped: number
  framesNulled: number
  framesExpected: number
}

export interface FramePacerOptions {
  frameDurationMs?: number
  maxBufferedFrames?: number
  maxInFlight?: number
  onFrame: (
    pcm: Int16Array,
    sampleRate: number,
    channels: number
  ) => Promise<boolean | undefined>
  onStuck?: () => void
  onError?: (err: Error) => void
  onDrain?: () => void
  onLowWater?: () => void
  onStats?: (stats: PacedFrameStats) => void
  lowWaterFrames?: number
  stuckTimeoutMs?: number
}

/**
 * Slices arbitrary s16le PCM byte chunks into aligned 20ms Int16Array frames.
 * Always uses subarray views (never slice) per @livekit/rtc-node buffer guidance.
 */
export class PcmFrameFramer {
  private pending: Buffer = EMPTY_BUFFER
  private readonly frameBytes: number

  constructor(frameBytes = PCM_BYTES_PER_FRAME) {
    this.frameBytes = frameBytes
  }

  push(chunk: Buffer): Int16Array[] {
    if (chunk.length === 0) return []

    const data =
      this.pending.length === 0 ? chunk : Buffer.concat([this.pending, chunk])

    const frames: Int16Array[] = []
    let offset = 0
    while (offset + this.frameBytes <= data.length) {
      const view = data.subarray(offset, offset + this.frameBytes)
      // Copy raw bytes into a freshly aligned Int16Array buffer so odd byteOffsets never throw RangeError.
      const aligned = new Int16Array(this.frameBytes / 2)
      view.copy(Buffer.from(aligned.buffer))
      frames.push(aligned)
      offset += this.frameBytes
    }

    this.pending =
      offset < data.length ? Buffer.from(data.subarray(offset)) : EMPTY_BUFFER
    return frames
  }

  flush(padWithSilence = false): Int16Array | null {
    if (this.pending.length === 0) return null
    if (!padWithSilence && this.pending.length < this.frameBytes) {
      this.pending = EMPTY_BUFFER
      return null
    }
    const aligned = new Int16Array(this.frameBytes / 2)
    const copyLen = Math.min(this.pending.length, this.frameBytes)
    const src = this.pending.subarray(0, copyLen)
    src.copy(Buffer.from(aligned.buffer), 0, 0, copyLen)
    this.pending = EMPTY_BUFFER
    return aligned
  }

  reset(): void {
    this.pending = EMPTY_BUFFER
  }
}

/**
 * High-resolution 20ms frame pacer with bounded queue backpressure.
 */
export class FramePacer {
  private readonly frameDurationNs: bigint
  private readonly maxBufferedFrames: number
  private readonly maxInFlight: number
  private readonly onFrame: FramePacerOptions['onFrame']
  private readonly onStuck?: () => void
  private readonly onError?: (err: Error) => void
  private readonly onDrain?: () => void
  private readonly onLowWater?: () => void
  private readonly onStats?: (stats: PacedFrameStats) => void
  private readonly lowWaterFrames: number
  private readonly stuckTimeoutMs: number

  private queue: Array<Int16Array | undefined> = []
  private queueHead = 0
  private timer: NodeJS.Timeout | null = null
  private nextTickNs = 0n
  private paused = false
  private running = false
  private draining = false
  private inFlightCount = 0
  private generation = 0
  private lastDataAt = 0
  private stuckEmitted = false

  public readonly stats: PacedFrameStats = {
    framesSent: 0,
    framesDropped: 0,
    framesNulled: 0,
    framesExpected: 0
  }

  constructor(options: FramePacerOptions) {
    this.frameDurationNs = BigInt(
      Math.round((options.frameDurationMs ?? PCM_FRAME_DURATION_MS) * 1_000_000)
    )
    this.maxBufferedFrames = options.maxBufferedFrames ?? 50
    this.maxInFlight = options.maxInFlight ?? 2
    this.onFrame = options.onFrame
    this.onStuck = options.onStuck
    this.onError = options.onError
    this.onDrain = options.onDrain
    this.onLowWater = options.onLowWater
    this.onStats = options.onStats
    this.lowWaterFrames =
      options.lowWaterFrames ??
      Math.max(1, Math.floor(this.maxBufferedFrames / 2))
    this.stuckTimeoutMs = options.stuckTimeoutMs ?? 35000
  }

  get queuedCount(): number {
    return this.queue.length - this.queueHead
  }

  get isRunning(): boolean {
    return this.running
  }

  get isPaused(): boolean {
    return this.paused
  }

  enqueue(frame: Int16Array): boolean {
    this.lastDataAt = Date.now()
    this.stuckEmitted = false
    this.draining = false
    // Hard safety cap prevents unbounded RAM if a caller ignores false backpressure signals.
    const hardCap = this.maxBufferedFrames * 4
    if (this.queuedCount >= hardCap) {
      this.dequeue()
      this.stats.framesDropped++
      this.onStats?.(this.stats)
    }
    this.queue.push(frame)
    return this.queuedCount < this.maxBufferedFrames
  }

  private dequeue(): Int16Array | undefined {
    if (this.queueHead >= this.queue.length) return undefined
    const frame = this.queue[this.queueHead]
    this.queue[this.queueHead] = undefined
    this.queueHead++
    if (this.queueHead === this.queue.length) {
      this.queue.length = 0
      this.queueHead = 0
    } else if (
      this.queueHead >= 64 &&
      this.queueHead * 2 >= this.queue.length
    ) {
      this.queue.splice(0, this.queueHead)
      this.queueHead = 0
    }
    return frame
  }

  markInputEnded(): void {
    this.draining = true
    this.checkDrained()
  }

  start(): void {
    this.draining = false
    this.paused = false
    if (this.running) return
    this.running = true
    this.lastDataAt = Date.now()
    this.stuckEmitted = false
    this.nextTickNs = process.hrtime.bigint() + this.frameDurationNs
    this.scheduleNext()
  }

  pause(): void {
    this.paused = true
  }

  resume(): void {
    if (!this.paused && this.running) return
    this.paused = false
    this.lastDataAt = Date.now()
    this.stuckEmitted = false
    this.nextTickNs = process.hrtime.bigint() + this.frameDurationNs
    if (!this.running) {
      this.running = true
      this.scheduleNext()
    }
  }

  stop(clearQueue = true): void {
    this.running = false
    this.draining = false
    if (clearQueue) {
      this.generation++
      this.inFlightCount = 0
    }
    if (this.timer) {
      clearTimeout(this.timer)
      this.timer = null
    }
    if (clearQueue) {
      this.queue.length = 0
      this.queueHead = 0
    }
  }

  resetStats(): void {
    this.stats.framesSent = 0
    this.stats.framesDropped = 0
    this.stats.framesNulled = 0
    this.stats.framesExpected = 0
    this.onStats?.(this.stats)
  }

  private checkDrained(): void {
    if (this.draining && this.queuedCount === 0 && this.inFlightCount === 0) {
      this.draining = false
      this.stop(false)
      this.onDrain?.()
    }
  }

  private scheduleNext(): void {
    if (!this.running) return
    const nowNs = process.hrtime.bigint()
    const delayNs = this.nextTickNs - nowNs
    const delayMs = delayNs > 0n ? Number(delayNs) / 1_000_000 : 0

    this.timer = setTimeout(() => {
      this.timer = null
      this.tick()
    }, delayMs)
    if (typeof this.timer.unref === 'function') {
      this.timer.unref()
    }
  }

  private tick(): void {
    if (!this.running) return

    this.nextTickNs += this.frameDurationNs
    const nowNs = process.hrtime.bigint()
    // Avoid bursting multiple 0ms catch-up frames after a brief stall; that overflows LiveKit AudioSource.
    if (nowNs - this.nextTickNs > this.frameDurationNs) {
      this.nextTickNs = nowNs + this.frameDurationNs
    }

    if (!this.paused) {
      if (this.queuedCount > 0) {
        // Keep head frame queued during transient captureFrame stalls; enqueue() hardCap bounds memory.
        if (this.inFlightCount < this.maxInFlight) {
          const frame = this.dequeue()
          if (this.queuedCount <= this.lowWaterFrames) {
            this.onLowWater?.()
          }
          if (frame) {
            const gen = this.generation
            this.stats.framesExpected++
            this.inFlightCount++
            this.onFrame(frame, PCM_SAMPLE_RATE, PCM_CHANNELS)
              .then((sent) => {
                if (gen !== this.generation) return
                if (sent === false) {
                  this.stats.framesNulled++
                } else {
                  this.stats.framesSent++
                }
                this.onStats?.(this.stats)
              })
              .catch((err: unknown) => {
                if (gen !== this.generation) return
                this.stats.framesDropped++
                this.onStats?.(this.stats)
                this.onError?.(
                  err instanceof Error ? err : new Error(String(err))
                )
              })
              .finally(() => {
                if (gen !== this.generation) return
                this.inFlightCount--
                this.checkDrained()
              })
          }
        }
      } else if (this.draining) {
        this.checkDrained()
      } else {
        this.stats.framesExpected++
        this.stats.framesNulled++
        this.onStats?.(this.stats)
        if (
          this.onStuck &&
          !this.stuckEmitted &&
          this.stuckTimeoutMs > 0 &&
          Date.now() - this.lastDataAt >= this.stuckTimeoutMs
        ) {
          this.stuckEmitted = true
          this.onStuck()
        }
      }
    }

    this.scheduleNext()
  }
}
