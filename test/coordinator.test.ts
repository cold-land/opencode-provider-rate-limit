import { describe, expect, test } from "bun:test"
import { RateLimitCoordinator, REQUEST_ID_HEADER, type RequestKind } from "../src/coordinator.ts"

let requestSequence = 0

function request(path: string, requestID?: string): Request {
  const headers = new Headers()
  if (requestID) headers.set(REQUEST_ID_HEADER, requestID)
  return new Request(`https://example.test${path}`, { headers })
}

async function acquire(
  coordinator: RateLimitCoordinator,
  path: string,
  options: {
    sessionKey?: string
    ownerSessionID?: string
    kind?: RequestKind
    registrationID?: string
    requestID?: string
    startedAt?: number
    signal?: AbortSignal
    modelID?: string
    agentID?: string
  } = {},
) {
  const requestID = options.requestID ?? `test-${++requestSequence}`
  return coordinator.acquire({
    request: request(path, requestID),
    requestID,
    registration: { id: options.registrationID ?? "test", active: true },
    sessionKey: options.sessionKey ?? "session-a",
    ownerSessionID: options.ownerSessionID ?? "session-a",
    kind: options.kind ?? "primary",
    startedAt: options.startedAt,
    signal: options.signal,
    modelID: options.modelID,
    agentID: options.agentID,
  })
}

describe("RateLimitCoordinator", () => {
  test("enforces 38 RPM globally and 2 requests per root session", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 38, maxConcurrent: 2 },
      { windowMs: 60_000 },
    )

    for (let index = 0; index < 38; index++) {
      await acquire(coordinator, `/${index}`, {
        sessionKey: `session-${index}`,
        ownerSessionID: `session-${index}`,
      })
    }

    let rpmAdmitted = false
    const rpmPending = acquire(coordinator, "/rpm-over-limit", {
      sessionKey: "rpm-session",
      ownerSessionID: "rpm-session",
    }).then((lease) => {
      rpmAdmitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(rpmAdmitted).toBe(false)

    const concurrent = new RateLimitCoordinator(
      { requestsPerMinute: 100, maxConcurrent: 2 },
      { windowMs: 60_000 },
    )
    await acquire(concurrent, "/session-1", { sessionKey: "same-root" })
    await acquire(concurrent, "/session-2", { sessionKey: "same-root" })

    let concurrencyAdmitted = false
    const concurrencyPending = acquire(concurrent, "/session-3", { sessionKey: "same-root" }).then((lease) => {
      concurrencyAdmitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(concurrencyAdmitted).toBe(false)

    const rpmOutcome = rpmPending.then(
      () => undefined,
      (error) => error,
    )
    const concurrencyOutcome = concurrencyPending.then(
      () => undefined,
      (error) => error,
    )

    concurrent.close()
    coordinator.close()
    expect(await rpmOutcome).toBeInstanceOf(Error)
    expect(await concurrencyOutcome).toBeInstanceOf(Error)
  })

  test("shares RPM across session keys", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 1, maxConcurrent: 2 },
      { windowMs: 25 },
    )

    await acquire(coordinator, "/1", { sessionKey: "session-a", ownerSessionID: "session-a" })

    let admitted = false
    const pending = acquire(coordinator, "/2", {
      sessionKey: "session-b",
      ownerSessionID: "session-b",
    }).then((lease) => {
      admitted = true
      return lease
    })

    await Bun.sleep(5)
    expect(admitted).toBe(false)

    await Bun.sleep(30)
    const lease = await pending
    expect(admitted).toBe(true)
    lease.release()
    coordinator.close()
  })

  test("keeps concurrency independent for different session keys", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )

    await acquire(coordinator, "/1", { sessionKey: "session-a", ownerSessionID: "session-a" })
    const other = await acquire(coordinator, "/2", {
      sessionKey: "session-b",
      ownerSessionID: "session-b",
    })

    expect(other).toBeDefined()
    coordinator.close()
  })

  test("releases a session slot after the response body completes", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const first = request("/stream", "complete")
    await coordinator.acquire({
      request: first,
      requestID: "complete",
      registration: { id: "test", active: true },
      sessionKey: "session-a",
      ownerSessionID: "session-a",
      kind: "primary",
    })

    let admitted = false
    const pending = acquire(coordinator, "/next").then((lease) => {
      admitted = true
      return lease
    })

    await Bun.sleep(5)
    expect(admitted).toBe(false)

    const response = coordinator.attachResponse(
      first,
      new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode("ok"))
            controller.close()
          },
        }),
      ),
      "session-a",
      "primary",
    )
    await response.text()

    const lease = await pending
    expect(admitted).toBe(true)
    lease.release()
    coordinator.close()
  })

  test("releases a session slot after the response body fails", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const first = request("/stream", "failed")
    await coordinator.acquire({
      request: first,
      requestID: "failed",
      registration: { id: "test", active: true },
      sessionKey: "session-a",
      ownerSessionID: "session-a",
      kind: "primary",
    })

    const response = coordinator.attachResponse(
      first,
      new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            controller.error(new Error("stream failed"))
          },
        }),
      ),
      "session-a",
      "primary",
    )
    await expect(response.text()).rejects.toThrow("stream failed")

    const lease = await acquire(coordinator, "/next")
    expect(lease).toBeDefined()
    coordinator.close()
  })

  test("releases a session slot after the response body is cancelled", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const first = request("/stream", "cancelled")
    await coordinator.acquire({
      request: first,
      requestID: "cancelled",
      registration: { id: "test", active: true },
      sessionKey: "session-a",
      ownerSessionID: "session-a",
      kind: "primary",
    })

    const response = coordinator.attachResponse(
      first,
      new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode("ok"))
          },
        }),
      ),
      "session-a",
      "primary",
    )
    await response.body?.cancel("test")

    const lease = await acquire(coordinator, "/next")
    expect(lease).toBeDefined()
    coordinator.close()
  })

  test("correlates a replaced request by its stable request ID", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const first = request("/stream", "replacement-id")
    await coordinator.acquire({
      request: first,
      requestID: "replacement-id",
      registration: { id: "test", active: true },
      sessionKey: "session-a",
      ownerSessionID: "session-a",
      kind: "primary",
    })

    const replacement = new Request(first)
    const response = coordinator.attachResponse(
      replacement,
      new Response("ok"),
      "session-a",
      "primary",
    )
    await response.text()

    const lease = await acquire(coordinator, "/next")
    expect(lease).toBeDefined()
    coordinator.close()
  })

  test("falls back to exact request identity when its header no longer resolves", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const first = request("/stream", "tracked-id")
    await coordinator.acquire({
      request: first,
      requestID: "tracked-id",
      registration: { id: "test", active: true },
      sessionKey: "session-a",
      ownerSessionID: "session-a",
      kind: "primary",
    })
    first.headers.set(REQUEST_ID_HEADER, "unrelated-id")

    const response = coordinator.attachResponse(
      first,
      new Response("ok"),
      "session-a",
      "primary",
    )
    await response.text()

    const lease = await acquire(coordinator, "/next")
    expect(lease).toBeDefined()
    coordinator.close()
  })

  test("uses exact request identity when a rewritten ID collides", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 2 },
      { windowMs: 1_000 },
    )
    const first = request("/first", "first-id")
    const second = request("/second", "second-id")
    await coordinator.acquire({
      request: first,
      requestID: "first-id",
      registration: { id: "test", active: true },
      sessionKey: "same-root",
      ownerSessionID: "session-a",
      kind: "primary",
    })
    await coordinator.acquire({
      request: second,
      requestID: "second-id",
      registration: { id: "test", active: true },
      sessionKey: "same-root",
      ownerSessionID: "session-b",
      kind: "primary",
    })

    first.headers.set(REQUEST_ID_HEADER, "second-id")
    const firstResponse = coordinator.attachResponse(
      first,
      new Response("ok"),
      "session-a",
      "primary",
    )
    await firstResponse.text()
    expect(coordinator.hasRequest(first)).toBe(false)
    expect(coordinator.hasRequest(second)).toBe(true)

    const secondResponse = coordinator.attachResponse(
      second,
      new Response("ok"),
      "session-b",
      "primary",
    )
    await secondResponse.text()
    expect(coordinator.hasRequest(second)).toBe(false)
    coordinator.close()
  })

  test("does not attach a stale request ID to another healthy request", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    await acquire(coordinator, "/healthy", { requestID: "healthy" })

    const stale = request("/stale", "already-released")
    const response = coordinator.attachResponse(stale, new Response("ok"), "session-a", "primary")
    await response.text()

    let admitted = false
    const pending = acquire(coordinator, "/next").then((lease) => {
      admitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(admitted).toBe(false)

    const outcome = pending.then(
      () => undefined,
      (error) => error,
    )
    coordinator.close()
    expect(await outcome).toBeInstanceOf(Error)
  })

  test("does not guess when a later plugin removes the request ID", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const first = request("/stream", "removed-id")
    await coordinator.acquire({
      request: first,
      requestID: "removed-id",
      registration: { id: "test", active: true },
      sessionKey: "session-a",
      ownerSessionID: "session-a",
      kind: "primary",
    })

    const replacement = new Request(first.url)
    const response = coordinator.attachResponse(
      replacement,
      new Response("ok"),
      "session-a",
      "primary",
    )
    await response.text()

    let admitted = false
    const pending = acquire(coordinator, "/next").then((lease) => {
      admitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(admitted).toBe(false)

    const outcome = pending.then(
      () => undefined,
      (error) => error,
    )
    coordinator.close()
    expect(await outcome).toBeInstanceOf(Error)
  })

  test("cancels a queued primary acquisition for an interrupted session", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const active = await acquire(coordinator, "/active")

    const pending = acquire(coordinator, "/queued", { kind: "primary" })
    coordinator.cancelPending("session-a", undefined, ["primary"])

    await expect(pending).rejects.toThrow()
    active.release()
    coordinator.close()
  })

  test("cancels a pending request whose timestamp equals the event timestamp", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const active = await acquire(coordinator, "/active", { sessionKey: "held-root" })
    const pending = acquire(coordinator, "/queued", {
      sessionKey: "queued-root",
      ownerSessionID: "queued-session",
      startedAt: 1_000,
    })

    coordinator.cancelPending("queued-session", undefined, ["primary"], 1_000)
    await expect(pending).rejects.toThrow()
    active.release()
    coordinator.close()
  })

  test("does not cancel a queued auxiliary request when the primary is interrupted", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const active = await acquire(coordinator, "/active", { kind: "primary" })

    const pending = acquire(coordinator, "/queued", { kind: "title" })
    coordinator.cancelPending("session-a", undefined, ["primary"])
    await Bun.sleep(5)

    active.release()
    const lease = await pending
    expect(lease).toBeDefined()
    lease.release()
    coordinator.close()
  })

  test("cancels queued requests owned by a disposed plugin registration", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const active = await acquire(coordinator, "/active", { registrationID: "active" })
    const pending = acquire(coordinator, "/queued", { registrationID: "disposed" })

    coordinator.cancelRegistration("disposed")
    await expect(pending).rejects.toThrow()
    active.release()
    coordinator.close()
  })

  test("rejects a new acquisition from an already disposed registration", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )

    await expect(
      coordinator.acquire({
        request: request("/disposed"),
        requestID: "disposed-before-acquire",
        registration: { id: "disposed", active: false },
        sessionKey: "session-a",
        ownerSessionID: "session-a",
        kind: "primary",
      }),
    ).rejects.toThrow("disposed")
    coordinator.close()
  })

  test("reserves a request ID while admission is pending", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const active = await acquire(coordinator, "/active")
    const pendingRequest = request("/pending", "reserved-id")
    const pending = coordinator.acquire({
      request: pendingRequest,
      requestID: "reserved-id",
      registration: { id: "test", active: true },
      sessionKey: "session-b",
      ownerSessionID: "session-b",
      kind: "primary",
    })

    await Bun.sleep(5)
    expect(coordinator.hasRequestID("reserved-id")).toBe(true)
    expect(coordinator.hasRequest(pendingRequest)).toBe(true)
    await expect(
      coordinator.acquire({
        request: request("/duplicate", "reserved-id"),
        requestID: "reserved-id",
        registration: { id: "test", active: true },
        sessionKey: "session-c",
        ownerSessionID: "session-c",
        kind: "primary",
      }),
    ).rejects.toThrow("Duplicate")

    active.release()
    const lease = await pending
    lease.release()
    coordinator.close()
  })

  test("releases an unambiguous failed transport attempt", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    await acquire(coordinator, "/failed", {
      modelID: "model-a",
      agentID: "agent-a",
    })

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(true)

    const lease = await acquire(coordinator, "/retry")
    expect(lease).toBeDefined()
    lease.release()
    coordinator.close()
  })

  test("does not let a repeated inferred failure event release a healthy request", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 2 },
      { windowMs: 1_000 },
    )
    await acquire(coordinator, "/failed", {
      modelID: "model-a",
      agentID: "agent-a",
    })

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(true)

    const healthy = await acquire(coordinator, "/healthy", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(true)
    expect(coordinator.hasRequest(healthy.request)).toBe(true)

    healthy.release()
    coordinator.close()
  })

  test("does not infer a failed attempt after an untracked request bypassed the rule", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    await acquire(coordinator, "/healthy", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    coordinator.noteUntrackedRequest({
      request: request("/untracked"),
      ownerSessionID: "session-a",
      agentID: "agent-a",
      modelID: "model-a",
    })

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(false)
    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(false)

    let admitted = false
    const pending = acquire(coordinator, "/next").then((lease) => {
      admitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(admitted).toBe(false)

    const outcome = pending.then(
      () => undefined,
      (error) => error,
    )
    coordinator.close()
    expect(await outcome).toBeInstanceOf(Error)
  })

  test("does not infer a pre-header failure when a matching response is still active", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 2 },
      { windowMs: 1_000 },
    )
    const preHeader = await acquire(coordinator, "/pre-header", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    const postHeader = await acquire(coordinator, "/post-header", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    coordinator.attachResponse(
      postHeader.request,
      new Response(
        new ReadableStream<Uint8Array>({
          start() {},
        }),
      ),
      "session-a",
      "primary",
    )

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(false)
    expect(coordinator.hasRequest(preHeader.request)).toBe(true)
    expect(coordinator.hasRequest(postHeader.request)).toBe(true)

    preHeader.release()
    postHeader.release()
    coordinator.close()
  })

  test("does not release a healthy pre-header lease for a known post-header failure", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 2 },
      { windowMs: 1_000 },
    )
    const healthy = await acquire(coordinator, "/healthy", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    const failed = await acquire(coordinator, "/failed-body", {
      modelID: "model-a",
      agentID: "agent-a",
    })

    const response = coordinator.attachResponse(
      failed.request,
      new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            controller.error(new Error("stream failed"))
          },
        }),
      ),
      "session-a",
      "primary",
    )
    await expect(response.text()).rejects.toThrow("stream failed")
    expect(coordinator.hasRequest(failed.request)).toBe(false)

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(true)
    expect(coordinator.hasRequest(healthy.request)).toBe(true)

    healthy.release()
    coordinator.close()
  })

  test("does not release a healthy pre-header lease when an untracked response body fails", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 2 },
      { windowMs: 1_000 },
    )
    const healthy = await acquire(coordinator, "/healthy", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    const bypassed = request("/bypassed")
    coordinator.noteUntrackedRequest({
      request: bypassed,
      ownerSessionID: "session-a",
      agentID: "agent-a",
      modelID: "model-a",
    })

    const response = coordinator.attachUntrackedResponse(
      bypassed,
      new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            controller.error(new Error("stream failed"))
          },
        }),
      ),
      "session-a",
    )
    await expect(response.text()).rejects.toThrow("stream failed")

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(true)
    expect(coordinator.hasRequest(healthy.request)).toBe(true)

    healthy.release()
    coordinator.close()
  })

  test("keeps a timed-out response body's failure identity", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      {
        windowMs: 1_000,
        unacknowledgedLeaseTimeoutMs: 20,
        untrackedRequestTimeoutMs: 20,
      },
    )
    const timedOut = await acquire(coordinator, "/timed-out", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    let failBody: (() => void) | undefined
    const response = coordinator.attachResponse(
      timedOut.request,
      new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            failBody = () => controller.error(new Error("stream failed"))
          },
        }),
      ),
      "session-a",
      "primary",
    )

    await Bun.sleep(60)
    expect(coordinator.hasRequest(timedOut.request)).toBe(false)
    // Expire and prune the fallback ambiguity marker so this assertion tests
    // the later body-failure tombstone rather than that broader guard.
    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(false)

    const healthy = await acquire(coordinator, "/healthy", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    failBody?.()
    await expect(response.text()).rejects.toThrow("stream failed")

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(true)
    expect(coordinator.hasRequest(healthy.request)).toBe(true)
    // Repeated retry events for the same failed body must not consume the
    // credential and expose a healthy candidate on the next event.
    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(true)
    expect(coordinator.hasRequest(healthy.request)).toBe(true)

    healthy.release()
    coordinator.close()
  })

  test("does not release a healthy pre-header lease for a cancelled response body", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 2 },
      { windowMs: 1_000 },
    )
    const healthy = await acquire(coordinator, "/healthy", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    const cancelled = await acquire(coordinator, "/cancelled-body", {
      modelID: "model-a",
      agentID: "agent-a",
    })

    const response = coordinator.attachResponse(
      cancelled.request,
      new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode("ok"))
          },
        }),
      ),
      "session-a",
      "primary",
    )
    await response.body?.cancel("test")
    expect(coordinator.hasRequest(cancelled.request)).toBe(false)

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(true)
    expect(coordinator.hasRequest(healthy.request)).toBe(true)

    healthy.release()
    coordinator.close()
  })

  test("removes bypass ambiguity after the bypass response is observed", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const healthy = await acquire(coordinator, "/healthy", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    const bypassed = request("/bypassed")
    coordinator.noteUntrackedRequest({
      request: bypassed,
      ownerSessionID: "session-a",
      agentID: "agent-a",
      modelID: "model-a",
    })
    coordinator.completeUntrackedRequest(bypassed)

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(true)
    expect(coordinator.hasRequest(healthy.request)).toBe(false)
    coordinator.close()
  })

  test("bounds setup and reload ambiguity instead of keeping it permanently", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000, untrackedRequestTimeoutMs: 20 },
    )
    const healthy = await acquire(coordinator, "/healthy", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    coordinator.noteUntrackedWindow("test-scope")

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(false)
    expect(coordinator.hasRequest(healthy.request)).toBe(true)

    await Bun.sleep(50)
    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(true)
    expect(coordinator.hasRequest(healthy.request)).toBe(false)
    coordinator.close()
  })

  test("does not guess which lease failed when a retry is ambiguous", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 2 },
      { windowMs: 1_000 },
    )
    await acquire(coordinator, "/first", {
      modelID: "model-a",
      agentID: "agent-a",
    })
    await acquire(coordinator, "/second", {
      modelID: "model-a",
      agentID: "agent-a",
    })

    expect(
      coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(false)

    let admitted = false
    const pending = acquire(coordinator, "/next").then((lease) => {
      admitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(admitted).toBe(false)

    const outcome = pending.then(
      () => undefined,
      (error) => error,
    )
    coordinator.close()
    expect(await outcome).toBeInstanceOf(Error)
  })

  test("transfers an admitted request to a replacement registration", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const lease = await acquire(coordinator, "/active", { registrationID: "old" })
    coordinator.transferRegistration("old", "new")
    expect(lease.registrationID).toBe("new")
    lease.release()
    coordinator.close()
  })

  test("transfers a root-session lookup that is still pending", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    let resolveRoot: ((root: string) => void) | undefined
    const root = new Promise<string>((resolve) => {
      resolveRoot = resolve
    })
    const pending = coordinator.acquire({
      request: request("/lookup", "lookup-id"),
      requestID: "lookup-id",
      registration: { id: "old", active: true },
      sessionKey: async () => root,
      ownerSessionID: "session-a",
      kind: "primary",
    })

    await Bun.sleep(5)
    coordinator.transferRegistration("old", "new")
    resolveRoot?.("root-a")
    const lease = await pending
    expect(lease.registrationID).toBe("new")
    lease.release()
    coordinator.close()
  })

  test("aborts a pending root-session lookup when its registration is cancelled", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    let lookupSignal: AbortSignal | undefined
    const pending = coordinator.acquire({
      request: request("/lookup", "lookup-abort"),
      requestID: "lookup-abort",
      registration: { id: "old", active: true },
      sessionKey: async (signal) => {
        lookupSignal = signal
        return await new Promise<string>((_, reject) => {
          signal.addEventListener("abort", () => reject(signal.reason), { once: true })
        })
      },
      ownerSessionID: "session-a",
      kind: "primary",
    })

    await Bun.sleep(5)
    coordinator.cancelRegistration("old")
    await expect(pending).rejects.toThrow()
    expect(lookupSignal?.aborted).toBe(true)
    coordinator.close()
  })

  test("removes an idle root limiter after an aborted wait", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 1, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    const active = await acquire(coordinator, "/active", { sessionKey: "held-root" })
    const controller = new AbortController()
    const pending = acquire(coordinator, "/queued", {
      sessionKey: "aborted-root",
      ownerSessionID: "aborted-session",
      signal: controller.signal,
    })

    await Bun.sleep(5)
    controller.abort(new Error("cancelled"))
    await expect(pending).rejects.toThrow("cancelled")

    const sessions = (coordinator as unknown as { sessions: Map<string, unknown> }).sessions
    expect(sessions.has("aborted-root")).toBe(false)
    active.release()
    coordinator.close()
  })

  test("eventually releases a lease that never receives response headers", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000, unacknowledgedLeaseTimeoutMs: 20 },
    )
    await acquire(coordinator, "/stalled")

    await Bun.sleep(50)
    const lease = await acquire(coordinator, "/next")
    expect(lease).toBeDefined()
    coordinator.close()
  })

  test("eventually releases an acknowledged response body that stops making progress", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000, unacknowledgedLeaseTimeoutMs: 20 },
    )
    const first = request("/stalled-body", "stalled-body")
    await coordinator.acquire({
      request: first,
      requestID: "stalled-body",
      registration: { id: "test", active: true },
      sessionKey: "session-a",
      ownerSessionID: "session-a",
      kind: "primary",
    })
    coordinator.attachResponse(
      first,
      new Response(
        new ReadableStream<Uint8Array>({
          start() {},
        }),
      ),
      "session-a",
      "primary",
    )

    await Bun.sleep(50)
    const lease = await acquire(coordinator, "/next")
    expect(lease).toBeDefined()
    lease.release()
    coordinator.close()
  })

  test("shares provider-scope concurrency across different root sessions", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000, concurrencyScope: "provider" },
    )

    const active = await acquire(coordinator, "/root-a", { sessionKey: "root-a" })
    let admitted = false
    const pending = acquire(coordinator, "/root-b", { sessionKey: "root-b" }).then((lease) => {
      admitted = true
      return lease
    })

    await Bun.sleep(5)
    expect(admitted).toBe(false)

    active.release()
    const lease = await pending
    expect(admitted).toBe(true)
    lease.release()
    coordinator.close()
  })

  test("treats zero limits as unlimited dimensions", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 0, maxConcurrent: 0 },
      { windowMs: 1_000 },
    )

    const first = await acquire(coordinator, "/first")
    const second = await acquire(coordinator, "/second")
    expect(first.bypassed).toBe(false)
    expect(second.bypassed).toBe(false)
    first.release()
    second.release()
    coordinator.close()
  })

  test("applies a stricter concurrency limit committed during an RPM wait", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 1, maxConcurrent: 0 },
      { windowMs: 25 },
    )
    const firstLease = await acquire(coordinator, "/rpm-first", { sessionKey: "dynamic-root" })

    let secondAdmitted = false
    const second = acquire(coordinator, "/rpm-second", { sessionKey: "dynamic-root" }).then((lease) => {
      secondAdmitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(secondAdmitted).toBe(false)

    coordinator.setLimits({ requestsPerMinute: 1, maxConcurrent: 1 })
    await Bun.sleep(40)
    firstLease.release()
    const secondLease = await second
    expect(secondAdmitted).toBe(true)

    coordinator.setLimits({ requestsPerMinute: 100, maxConcurrent: 1 })
    let thirdAdmitted = false
    const third = acquire(coordinator, "/concurrency-third", { sessionKey: "dynamic-root" }).then((lease) => {
      thirdAdmitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(thirdAdmitted).toBe(false)

    secondLease.release()
    const thirdLease = await third
    expect(thirdAdmitted).toBe(true)
    thirdLease.release()
    coordinator.close()
  })

  test("does not admit an RPM waiter above a concurrency limit tightened during its wait", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 1, maxConcurrent: 2 },
      { windowMs: 25 },
    )
    const first = await acquire(coordinator, "/concurrency-first", {
      sessionKey: "dynamic-root",
    })
    let secondAdmitted = false
    const second = acquire(coordinator, "/concurrency-second", {
      sessionKey: "dynamic-root",
    }).then((lease) => {
      secondAdmitted = true
      return lease
    })

    await Bun.sleep(5)
    expect(secondAdmitted).toBe(false)

    coordinator.setLimits({ requestsPerMinute: 1, maxConcurrent: 1 })
    await Bun.sleep(60)
    expect(secondAdmitted).toBe(false)

    first.release()
    const secondLease = await second
    expect(secondAdmitted).toBe(true)
    secondLease.release()
    coordinator.close()
  })

  test("rechecks an RPM limit committed at the final admission boundary", async () => {
    let coordinator: RateLimitCoordinator
    let armLimitChange = false
    let limitChanged = false
    coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 2, maxConcurrent: 0 },
      {
        windowMs: 80,
        beforeFinalAdmission: () => {
          if (!armLimitChange || limitChanged) return
          limitChanged = true
          coordinator.setLimits({ requestsPerMinute: 1, maxConcurrent: 0 })
        },
      },
    )
    const firstLease = await acquire(coordinator, "/rpm-first", { sessionKey: "dynamic-root" })

    armLimitChange = true
    let secondAdmitted = false
    const second = acquire(coordinator, "/rpm-second", { sessionKey: "dynamic-root" }).then((lease) => {
      secondAdmitted = true
      return lease
    })
    await Bun.sleep(10)
    expect(limitChanged).toBe(true)
    expect(secondAdmitted).toBe(false)

    firstLease.release()
    const secondLease = await second
    expect(secondAdmitted).toBe(true)
    secondLease.release()
    coordinator.close()
  })

  test("rechecks a concurrency limit committed at the final admission boundary", async () => {
    let coordinator: RateLimitCoordinator
    let armLimitChange = false
    let limitChanged = false
    coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 1, maxConcurrent: 0 },
      {
        windowMs: 25,
        beforeFinalAdmission: () => {
          if (!armLimitChange || limitChanged) return
          limitChanged = true
          coordinator.setLimits({ requestsPerMinute: 1, maxConcurrent: 1 })
        },
      },
    )
    const firstLease = await acquire(coordinator, "/rpm-first", { sessionKey: "dynamic-root" })

    armLimitChange = true
    let secondAdmitted = false
    const second = acquire(coordinator, "/rpm-second", { sessionKey: "dynamic-root" }).then((lease) => {
      secondAdmitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(secondAdmitted).toBe(false)

    firstLease.release()
    const secondLease = await second
    expect(limitChanged).toBe(true)
    expect(coordinator.currentLimits.maxConcurrent).toBe(1)

    // Remove the RPM delay so this assertion isolates concurrency. If the
    // second request bypassed the newly committed limit, it would have no
    // physical slot and this third request would be admitted immediately.
    coordinator.setLimits({ requestsPerMinute: 100, maxConcurrent: 1 })
    let thirdAdmitted = false
    const third = acquire(coordinator, "/concurrency-third", { sessionKey: "dynamic-root" }).then(
      (lease) => {
        thirdAdmitted = true
        return lease
      },
    )
    await Bun.sleep(5)
    expect(thirdAdmitted).toBe(false)

    secondLease.release()
    const thirdLease = await third
    expect(thirdAdmitted).toBe(true)
    thirdLease.release()
    coordinator.close()
  })

  test("keeps RPM and concurrency dimensions independent", async () => {
    const rpmOnly = new RateLimitCoordinator(
      { requestsPerMinute: 1, maxConcurrent: 0 },
      { windowMs: 1_000 },
    )
    await acquire(rpmOnly, "/rpm-first", { sessionKey: "rpm-root" })
    let rpmAdmitted = false
    const rpmPending = acquire(rpmOnly, "/rpm-second", { sessionKey: "rpm-root" }).then((lease) => {
      rpmAdmitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(rpmAdmitted).toBe(false)
    rpmOnly.close()
    await expect(rpmPending).rejects.toThrow()

    const concurrencyOnly = new RateLimitCoordinator(
      { requestsPerMinute: 0, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )
    await acquire(concurrencyOnly, "/concurrency-first", { sessionKey: "concurrency-root" })
    let concurrencyAdmitted = false
    const concurrencyPending = acquire(
      concurrencyOnly,
      "/concurrency-second",
      { sessionKey: "concurrency-root" },
    ).then((lease) => {
      concurrencyAdmitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(concurrencyAdmitted).toBe(false)
    concurrencyOnly.close()
    await expect(concurrencyPending).rejects.toThrow()
  })

  test("lets RPM-queued work continue when its rule is disabled", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 1, maxConcurrent: 10 },
      { windowMs: 1_000 },
    )

    const active = await acquire(coordinator, "/active", { sessionKey: "root-a" })
    let admitted = false
    const pending = acquire(coordinator, "/rpm-queued", { sessionKey: "root-b" }).then((lease) => {
      admitted = true
      return lease
    })

    await Bun.sleep(5)
    expect(admitted).toBe(false)

    coordinator.setEnabled(false)
    const bypassed = await pending
    expect(admitted).toBe(true)
    expect(bypassed.bypassed).toBe(true)

    bypassed.release()
    active.release()
    coordinator.close()
  })

  test("lets queued work continue when its rule is disabled", async () => {
    const coordinator = new RateLimitCoordinator(
      { requestsPerMinute: 10, maxConcurrent: 1 },
      { windowMs: 1_000 },
    )

    const active = await acquire(coordinator, "/active", { sessionKey: "same-root" })
    let admitted = false
    const pending = acquire(coordinator, "/queued", { sessionKey: "same-root" }).then((lease) => {
      admitted = true
      return lease
    })

    await Bun.sleep(5)
    expect(admitted).toBe(false)

    coordinator.setEnabled(false)
    const bypassed = await pending
    expect(admitted).toBe(true)
    expect(bypassed.bypassed).toBe(true)

    coordinator.setEnabled(true)
    let nextAdmitted = false
    const next = acquire(coordinator, "/next", { sessionKey: "same-root" }).then((lease) => {
      nextAdmitted = true
      return lease
    })
    await Bun.sleep(5)
    expect(nextAdmitted).toBe(false)

    bypassed.release()
    active.release()
    const admittedLease = await next
    expect(nextAdmitted).toBe(true)
    admittedLease.release()
    coordinator.close()
  })
})
