import { describe, expect, test } from "bun:test"
import { ConcurrencyLimiter, SlidingWindowLimiter } from "../src/limiter.ts"

describe("SlidingWindowLimiter", () => {
  test("limits a rolling window and then permits another request", async () => {
    const limiter = new SlidingWindowLimiter({ limit: 2, windowMs: 25 })

    await limiter.acquire()
    await limiter.acquire()
    expect(limiter.used).toBe(2)

    let admitted = false
    const pending = limiter.acquire().then(() => {
      admitted = true
    })

    await Bun.sleep(5)
    expect(admitted).toBe(false)

    await Bun.sleep(30)
    await pending
    expect(admitted).toBe(true)
    limiter.close()
  })

  test("returns an unused reservation without consuming window capacity", async () => {
    const limiter = new SlidingWindowLimiter({ limit: 1, windowMs: 1_000 })

    const reservation = await limiter.acquire()
    expect(limiter.used).toBe(1)

    reservation.release()
    expect(limiter.used).toBe(0)

    const next = await limiter.acquire()
    expect(next).toBeDefined()
    limiter.close()
  })

  test("keeps waiters in FIFO order", async () => {
    const limiter = new SlidingWindowLimiter({ limit: 1, windowMs: 20 })
    const order: number[] = []

    await limiter.acquire()
    const second = limiter.acquire().then(() => order.push(2))
    const third = limiter.acquire().then(() => order.push(3))

    await Bun.sleep(30)
    await second
    await Bun.sleep(30)
    await third

    expect(order).toEqual([2, 3])
    limiter.close()
  })

  test("removes an aborted waiter", async () => {
    const limiter = new SlidingWindowLimiter({ limit: 1, windowMs: 1_000 })
    await limiter.acquire()

    const controller = new AbortController()
    const pending = limiter.acquire(controller.signal)
    controller.abort(new Error("cancelled"))

    await expect(pending).rejects.toThrow("cancelled")
    expect(limiter.pending).toBe(0)
    limiter.close()
  })
})

describe("ConcurrencyLimiter", () => {
  test("releases a slot when the active lease is released", async () => {
    const limiter = new ConcurrencyLimiter(1)
    const first = await limiter.acquire()
    expect(limiter.activeCount).toBe(1)

    let admitted = false
    const second = limiter.acquire().then((lease) => {
      admitted = true
      return lease
    })

    await Bun.sleep(5)
    expect(admitted).toBe(false)

    first.release()
    const lease = await second
    expect(admitted).toBe(true)
    expect(limiter.activeCount).toBe(1)

    lease.release()
    expect(limiter.activeCount).toBe(0)
    limiter.close()
  })

  test("lease release is idempotent", async () => {
    const limiter = new ConcurrencyLimiter(1)
    const lease = await limiter.acquire()
    lease.release()
    lease.release()
    expect(limiter.activeCount).toBe(0)
    limiter.close()
  })

  test("reserves an immediate physical slot without bypassing the limit for later waiters", async () => {
    const limiter = new ConcurrencyLimiter(1)
    const reserved = limiter.reserve()
    expect(limiter.activeCount).toBe(1)

    let admitted = false
    const pending = limiter.acquire().then((lease) => {
      admitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(admitted).toBe(false)

    reserved.release()
    const lease = await pending
    expect(admitted).toBe(true)
    lease.release()
    limiter.close()
  })

  test("removes an aborted waiter", async () => {
    const limiter = new ConcurrencyLimiter(1)
    await limiter.acquire()

    const controller = new AbortController()
    const pending = limiter.acquire(controller.signal)
    controller.abort(new Error("cancelled"))

    await expect(pending).rejects.toThrow("cancelled")
    expect(limiter.pending).toBe(0)
    limiter.close()
  })
})
