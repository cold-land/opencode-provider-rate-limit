export interface Clock {
  now(): number
}

export const systemClock: Clock = {
  now: () => Date.now(),
}

export class RequestAbortedError extends Error {
  constructor(message = "The rate-limit wait was aborted") {
    super(message)
    this.name = "AbortError"
  }
}

export function abortReason(signal: AbortSignal, message?: string): Error {
  if (signal.reason instanceof Error) return signal.reason
  const error = new RequestAbortedError(message)
  if (signal.reason !== undefined) (error as Error & { cause?: unknown }).cause = signal.reason
  return error
}

export interface WindowReservation {
  readonly version: number
  isValid(): boolean
  commit(): boolean
  release(): void
}

interface WindowWaiter {
  readonly resolve: (reservation: WindowReservation) => void
  readonly reject: (error: Error) => void
  readonly cleanup: () => void
  settled: boolean
}

export class SlidingWindowLimiter {
  private readonly entries: number[] = []
  private readonly waiters: WindowWaiter[] = []
  private timer: ReturnType<typeof setTimeout> | undefined
  private limit: number
  private version = 0
  private closed = false

  constructor(
    private readonly options: {
      limit: number
      windowMs: number
      clock?: Clock
    },
  ) {
    this.limit = options.limit
  }

  get pending(): number {
    return this.waiters.length
  }

  get used(): number {
    return this.entries.length
  }

  get currentVersion(): number {
    return this.version
  }

  setLimit(limit: number): void {
    if (!Number.isInteger(limit) || limit < 1) throw new Error("The request limit must be a positive integer")
    if (this.limit === limit) return
    this.limit = limit
    this.version++
    this.pump()
  }

  acquire(signal?: AbortSignal): Promise<WindowReservation> {
    if (this.closed) return Promise.reject(new Error("The rate limiter is closed"))
    if (signal?.aborted) return Promise.reject(abortReason(signal))

    return new Promise<WindowReservation>((resolve, reject) => {
      let waiter: WindowWaiter
      const onAbort = () => {
        if (waiter.settled) return
        const index = this.waiters.indexOf(waiter)
        if (index !== -1) this.waiters.splice(index, 1)
        waiter.settled = true
        waiter.cleanup()
        reject(abortReason(signal!))
      }

      waiter = {
        settled: false,
        cleanup: () => signal?.removeEventListener("abort", onAbort),
        resolve: (reservation) => {
          if (waiter.settled) return
          waiter.settled = true
          waiter.cleanup()
          resolve(reservation)
        },
        reject: (error) => {
          if (waiter.settled) return
          waiter.settled = true
          waiter.cleanup()
          reject(error)
        },
      }

      this.waiters.push(waiter)
      signal?.addEventListener("abort", onAbort, { once: true })
      if (signal?.aborted) onAbort()
      else this.pump()
    })
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    if (this.timer) clearTimeout(this.timer)
    this.timer = undefined
    const error = new Error("The rate limiter was closed")
    while (this.waiters.length) this.waiters.shift()?.reject(error)
  }

  private prune(now: number): void {
    const cutoff = now - this.options.windowMs
    while (this.entries.length > 0 && this.entries[0]! <= cutoff) this.entries.shift()
  }

  private pump(): void {
    if (this.closed) return
    const now = (this.options.clock ?? systemClock).now()
    this.prune(now)

    while (this.waiters.length > 0 && this.entries.length < this.limit) {
      const waiter = this.waiters.shift()
      if (!waiter) break
      const entry = now
      this.entries.push(entry)
      let released = false
      let committed = false
      const clock = this.options.clock ?? systemClock
      let expiresAt = now + this.options.windowMs
      waiter.resolve({
        version: this.version,
        isValid: () => !released && clock.now() < expiresAt,
        commit: () => {
          if (released || committed) return false
          const committedAt = clock.now()
          if (committedAt >= expiresAt) return false
          const index = this.entries.indexOf(entry)
          if (index === -1) return false
          committed = true
          this.entries.splice(index, 1)
          expiresAt = committedAt + this.options.windowMs
          this.entries.push(committedAt)
          if (this.timer) clearTimeout(this.timer)
          this.timer = undefined
          this.pump()
          return true
        },
        release: () => {
          if (released) return
          released = true
          const index = this.entries.indexOf(entry)
          if (index !== -1) this.entries.splice(index, 1)
          this.pump()
        },
      })
    }

    if (this.waiters.length === 0 || this.timer) return

    const oldest = this.entries[0]
    if (oldest === undefined) return
    const delay = Math.max(1, oldest + this.options.windowMs - now)
    this.timer = setTimeout(() => {
      this.timer = undefined
      this.pump()
    }, delay)
  }
}

export interface ConcurrencyLease {
  release(): void
}

interface ConcurrencyWaiter {
  readonly grant: () => void
  readonly reject: (error: Error) => void
  readonly cleanup: () => void
  settled: boolean
}

export class ConcurrencyLimiter {
  private readonly waiters: ConcurrencyWaiter[] = []
  private active = 0
  private limit: number
  private closed = false

  constructor(limit: number) {
    this.limit = limit
  }

  get activeCount(): number {
    return this.active
  }

  get pending(): number {
    return this.waiters.length
  }

  get isOverLimit(): boolean {
    return this.active > this.limit
  }

  setLimit(limit: number): void {
    if (!Number.isInteger(limit) || limit < 1) throw new Error("The concurrency limit must be a positive integer")
    this.limit = limit
    this.pump()
  }

  acquire(signal?: AbortSignal): Promise<ConcurrencyLease> {
    if (this.closed) return Promise.reject(new Error("The concurrency limiter is closed"))
    if (signal?.aborted) return Promise.reject(abortReason(signal))

    return new Promise<ConcurrencyLease>((resolve, reject) => {
      let waiter: ConcurrencyWaiter
      const onAbort = () => {
        if (waiter.settled) return
        const index = this.waiters.indexOf(waiter)
        if (index !== -1) this.waiters.splice(index, 1)
        waiter.settled = true
        waiter.cleanup()
        reject(abortReason(signal!))
      }

      waiter = {
        settled: false,
        cleanup: () => signal?.removeEventListener("abort", onAbort),
        grant: () => {
          if (waiter.settled) return
          waiter.settled = true
          waiter.cleanup()
          this.active++
          let released = false
          resolve({
            release: () => {
              if (released) return
              released = true
              if (!this.closed && this.active > 0) this.active--
              this.pump()
            },
          })
        },
        reject: (error) => {
          if (waiter.settled) return
          waiter.settled = true
          waiter.cleanup()
          reject(error)
        },
      }

      this.waiters.push(waiter)
      signal?.addEventListener("abort", onAbort, { once: true })
      if (signal?.aborted) onAbort()
      else this.pump()
    })
  }

  reserve(): ConcurrencyLease {
    if (this.closed) throw new Error("The concurrency limiter was closed")
    this.active++
    let released = false
    return {
      release: () => {
        if (released) return
        released = true
        if (!this.closed && this.active > 0) this.active--
        this.pump()
      },
    }
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    const error = new Error("The concurrency limiter was closed")
    while (this.waiters.length) this.waiters.shift()?.reject(error)
    this.active = 0
  }

  private pump(): void {
    if (this.closed) return
    while (this.active < this.limit && this.waiters.length > 0) this.waiters.shift()?.grant()
  }
}
