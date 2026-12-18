import { describe, expect, test } from "bun:test"
import { registerSharedCoordinator } from "../src/shared.ts"
import type { ConcurrencyScope } from "../src/options.ts"

function register(
  providerID: string,
  scopeKey: string,
  options: {
    requestsPerMinute?: number
    maxConcurrent?: number
    includeSubagents?: boolean
    concurrencyScope?: ConcurrencyScope
    enabled?: boolean
    graceMs?: number
  } = {},
) {
  return registerSharedCoordinator(
    {
      providerID,
      scopeKey,
      limits: {
        requestsPerMinute: options.requestsPerMinute ?? 10,
        maxConcurrent: options.maxConcurrent ?? 2,
      },
      includeSubagents: options.includeSubagents ?? true,
      concurrencyScope: options.concurrencyScope ?? "root-session",
      enabled: options.enabled ?? true,
    },
    options.graceMs ?? 20,
  )
}

describe("shared coordinator registry", () => {
  test("shares one coordinator between plugin instances in the same process", async () => {
    const providerID = "shared-test-provider"
    const first = register(providerID, "location-a", {
      requestsPerMinute: 1,
      maxConcurrent: 1,
    })
    const second = register(providerID, "location-a", {
      requestsPerMinute: 2,
      maxConcurrent: 2,
    })

    first.commit()
    second.commit()
    expect(second.coordinator).toBe(first.coordinator)
    expect(second.id).not.toBe(first.id)
    expect(first.active).toBe(true)
    expect(second.active).toBe(true)

    const active = await first.coordinator.acquire({
      request: new Request("https://example.test/1"),
      requestID: "shared-active",
      registration: first,
      sessionKey: "session-a",
      ownerSessionID: "session-a",
      kind: "primary",
    })

    let admitted = false
    const pending = second.coordinator
      .acquire({
        request: new Request("https://example.test/2"),
        requestID: "shared-pending",
        registration: second,
        sessionKey: "session-b",
        ownerSessionID: "session-b",
        kind: "primary",
      })
      .then((lease) => {
        admitted = true
        return lease
      })

    await Bun.sleep(5)
    expect(admitted).toBe(false)

    first.dispose()
    second.dispose()
    const outcome = pending.then(
      () => undefined,
      (error) => error,
    )
    await Bun.sleep(40)
    expect(await outcome).toBeInstanceOf(Error)
    expect(first.active).toBe(false)
    expect(second.active).toBe(false)
    active.release()
  })

  test("keeps the coordinator, RPM window, and queued work across a plugin reload", async () => {
    const providerID = "shared-reload-provider"
    const first = register(providerID, "location-a", {
      requestsPerMinute: 1,
      maxConcurrent: 1,
    })
    first.commit()
    const lease = await first.coordinator.acquire({
      request: new Request("https://example.test/1"),
      requestID: "reload-active",
      registration: first,
      sessionKey: "session-a",
      ownerSessionID: "session-a",
      kind: "primary",
      modelID: "model-a",
      agentID: "agent-a",
    })

    let settled = false
    const pending = first.coordinator
      .acquire({
        request: new Request("https://example.test/2"),
        requestID: "reload-pending",
        registration: first,
        sessionKey: "session-b",
        ownerSessionID: "session-b",
        kind: "primary",
      })
      .finally(() => {
        settled = true
      })

    await Bun.sleep(5)
    expect(settled).toBe(false)

    first.dispose()
    const replacement = register(providerID, "location-a", {
      requestsPerMinute: 1,
      maxConcurrent: 1,
    })
    expect(
      replacement.coordinator.releaseFailedAttempt({
        ownerSessionID: "session-a",
        agentID: "agent-a",
        modelID: "model-a",
      }),
    ).toBe(false)

    replacement.commit()
    expect(replacement.coordinator).toBe(first.coordinator)
    expect(lease.registrationID).toBe(replacement.id)
    await Bun.sleep(40)
    expect(settled).toBe(false)

    const outcome = pending.then(
      () => undefined,
      (error) => error,
    )
    replacement.dispose()
    await Bun.sleep(40)
    expect(await outcome).toBeInstanceOf(Error)
    lease.release()
  })

  test("transfers a pending root-session lookup to a same-location replacement", async () => {
    const providerID = "shared-lookup-transfer-provider"
    const first = register(providerID, "location-a", { maxConcurrent: 1 })
    first.commit()

    let resolveRoot: ((root: string) => void) | undefined
    const root = new Promise<string>((resolve) => {
      resolveRoot = resolve
    })
    const pending = first.coordinator.acquire({
      request: new Request("https://example.test/lookup"),
      requestID: "lookup-transfer",
      registration: first,
      sessionKey: async () => root,
      ownerSessionID: "session-a",
      kind: "primary",
    })

    await Bun.sleep(5)
    first.dispose()
    const replacement = register(providerID, "location-a", { maxConcurrent: 1 })
    replacement.commit()
    resolveRoot?.("root-a")

    const lease = await pending
    expect(lease.registrationID).toBe(replacement.id)
    lease.release()
    replacement.dispose()
  })

  test("keeps retired work available when a replacement setup fails", async () => {
    const providerID = "shared-failed-replacement-provider"
    const first = register(providerID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 1,
      graceMs: 1_000,
    })
    first.commit()

    let resolveRoot: ((root: string) => void) | undefined
    const root = new Promise<string>((resolve) => {
      resolveRoot = resolve
    })
    let settled = false
    const pending = first.coordinator
      .acquire({
        request: new Request("https://example.test/lookup"),
        requestID: "failed-replacement-lookup",
        registration: first,
        sessionKey: async () => root,
        ownerSessionID: "session-a",
        kind: "primary",
      })
      .finally(() => {
        settled = true
      })

    await Bun.sleep(5)
    first.dispose()
    const failed = register(providerID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 1,
      graceMs: 1_000,
    })
    failed.dispose()
    await Bun.sleep(5)
    expect(settled).toBe(false)

    const fallback = register(providerID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 1,
    })
    fallback.commit()
    resolveRoot?.("root-a")
    const lease = await pending
    expect(lease.registrationID).toBe(fallback.id)
    lease.release()
    fallback.dispose()
  })

  test("does not transfer queued work to a replacement in another location", async () => {
    const providerID = "shared-location-provider"
    const first = register(providerID, "location-a", {
      requestsPerMinute: 1,
      maxConcurrent: 1,
    })
    first.commit()
    const lease = await first.coordinator.acquire({
      request: new Request("https://example.test/1"),
      requestID: "location-active",
      registration: first,
      sessionKey: "session-a",
      ownerSessionID: "session-a",
      kind: "primary",
    })

    let settled = false
    const pending = first.coordinator
      .acquire({
        request: new Request("https://example.test/2"),
        requestID: "location-pending",
        registration: first,
        sessionKey: "session-b",
        ownerSessionID: "session-b",
        kind: "primary",
      })
      .finally(() => {
        settled = true
      })

    const outcome = pending.then(
      () => undefined,
      (error) => error,
    )
    await Bun.sleep(5)
    first.dispose()
    const replacement = register(providerID, "location-b", {
      requestsPerMinute: 1,
      maxConcurrent: 1,
    })
    replacement.commit()

    await Bun.sleep(40)
    expect(settled).toBe(true)
    expect(await outcome).toBeInstanceOf(Error)
    replacement.dispose()
    lease.release()
  })

  test("keeps the strictest committed limits after a registration is disposed", async () => {
    const providerID = "shared-strict-limit-provider"
    const looser = register(providerID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 2,
    })
    const stricter = register(providerID, "location-a", {
      requestsPerMinute: 5,
      maxConcurrent: 1,
    })
    looser.commit()
    stricter.commit()
    stricter.dispose()

    const first = await looser.coordinator.acquire({
      request: new Request("https://example.test/1"),
      requestID: "strict-first",
      registration: looser,
      sessionKey: "same-root",
      ownerSessionID: "same-root",
      kind: "primary",
    })
    let admitted = false
    const pending = looser.coordinator
      .acquire({
        request: new Request("https://example.test/2"),
        requestID: "strict-second",
        registration: looser,
        sessionKey: "same-root",
        ownerSessionID: "same-root",
        kind: "primary",
      })
      .then((lease) => {
        admitted = true
        return lease
      })

    await Bun.sleep(5)
    expect(admitted).toBe(false)
    first.release()
    const second = await pending
    expect(second).toBeDefined()
    second.release()
    looser.dispose()
  })

  test("flags conflicting provider limits and keeps the strictest values", () => {
    const stricterProviderID = "shared-stricter-conflict-provider"
    const stricter = register(stricterProviderID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 2,
    })
    stricter.commit()
    const stricterReplacement = register(stricterProviderID, "location-b", {
      requestsPerMinute: 5,
      maxConcurrent: 1,
    })
    stricterReplacement.commit()
    expect(stricterReplacement.limitConflict).toBe(true)
    expect(stricterReplacement.coordinator.currentLimits).toEqual({
      requestsPerMinute: 5,
      maxConcurrent: 1,
    })

    const looserProviderID = "shared-looser-conflict-provider"
    const looser = register(looserProviderID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 2,
    })
    looser.commit()
    const looserReplacement = register(looserProviderID, "location-b", {
      requestsPerMinute: 20,
      maxConcurrent: 3,
    })
    looserReplacement.commit()
    expect(looserReplacement.limitConflict).toBe(true)
    expect(looserReplacement.coordinator.currentLimits).toEqual({
      requestsPerMinute: 10,
      maxConcurrent: 2,
    })

    stricterReplacement.dispose()
    looserReplacement.dispose()
    stricter.dispose()
    looser.dispose()
  })

  test("rolls back provider settings when a registration setup fails", () => {
    const providerID = "shared-rollback-provider"
    const failed = register(providerID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 2,
    })
    failed.dispose()
    expect(failed.coordinator.isEnabled).toBe(false)

    const replacement = register(providerID, "location-a", {
      requestsPerMinute: 20,
      maxConcurrent: 3,
      includeSubagents: false,
    })
    expect(replacement.active).toBe(true)
    expect(replacement.includeSubagents).toBe(false)
    replacement.commit()
    expect(replacement.coordinator.isEnabled).toBe(true)
    replacement.dispose()
  })

  test("keeps grouping and scope consistent without failing a later registration", () => {
    const providerID = "shared-grouping-provider"
    const first = register(providerID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 2,
      includeSubagents: true,
      concurrencyScope: "root-session",
    })

    first.commit()
    const second = register(providerID, "location-b", {
      requestsPerMinute: 10,
      maxConcurrent: 2,
      includeSubagents: false,
      concurrencyScope: "provider",
    })
    expect(second.active).toBe(true)
    expect(second.includeSubagents).toBe(true)
    expect(second.groupingAdjusted).toBe(true)
    expect(second.concurrencyScope).toBe("root-session")
    expect(second.scopeAdjusted).toBe(true)

    second.commit()
    expect(second.includeSubagents).toBe(true)
    expect(second.groupingAdjusted).toBe(true)
    expect(second.concurrencyScope).toBe("root-session")
    expect(second.scopeAdjusted).toBe(true)

    second.dispose()
    first.dispose()
  })

  test("keeps provider coordinators isolated", () => {
    const first = register("shared-isolated-a", "location-a")
    const second = register("shared-isolated-b", "location-a")
    expect(first.coordinator).not.toBe(second.coordinator)
    first.dispose()
    second.dispose()
  })

  test("disabling a provider rule lets its queued work continue", async () => {
    const providerID = "shared-disabled-provider"
    const first = register(providerID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 1,
      graceMs: 1_000,
    })
    first.commit()

    const active = await first.coordinator.acquire({
      request: new Request("https://example.test/1"),
      requestID: "disabled-active",
      registration: first,
      sessionKey: "same-root",
      ownerSessionID: "same-root",
      kind: "primary",
    })
    let admitted = false
    const pending = first.coordinator
      .acquire({
        request: new Request("https://example.test/2"),
        requestID: "disabled-pending",
        registration: first,
        sessionKey: "same-root",
        ownerSessionID: "same-root",
        kind: "primary",
      })
      .then((lease) => {
        admitted = true
        return lease
      })

    await Bun.sleep(5)
    expect(admitted).toBe(false)

    first.dispose()
    const disabled = register(providerID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 1,
      enabled: false,
      graceMs: 1_000,
    })
    disabled.commit()
    expect(disabled.enabled).toBe(false)

    const lease = await pending
    expect(admitted).toBe(true)
    expect(lease.bypassed).toBe(true)
    lease.release()
    active.release()
    disabled.dispose()
  })

  test("keeps a provider enabled when another location explicitly enables it", () => {
    const providerID = "shared-enabled-conflict-provider"
    const disabled = register(providerID, "location-a", {
      enabled: false,
    })
    disabled.commit()

    const enabled = register(providerID, "location-b", {
      enabled: true,
    })
    enabled.commit()
    expect(enabled.enabled).toBe(true)
    expect(enabled.enabledConflict).toBe(true)
    expect(enabled.coordinator).toBe(disabled.coordinator)

    disabled.dispose()
    enabled.dispose()
  })

  test("flags enabled conflicts in either direction", () => {
    const enabledFirstID = "shared-enabled-first-provider"
    const enabledFirst = register(enabledFirstID, "location-a", {
      enabled: true,
    })
    enabledFirst.commit()
    const disabledSecond = register(enabledFirstID, "location-b", {
      enabled: false,
    })
    disabledSecond.commit()
    expect(disabledSecond.enabledConflict).toBe(true)
    expect(disabledSecond.enabled).toBe(true)

    disabledSecond.dispose()
    enabledFirst.dispose()

    const disabledFirstID = "shared-disabled-first-provider"
    const disabledFirst = register(disabledFirstID, "location-a", {
      enabled: false,
    })
    disabledFirst.commit()
    const enabledSecond = register(disabledFirstID, "location-b", {
      enabled: true,
    })
    enabledSecond.commit()
    expect(enabledSecond.enabledConflict).toBe(true)
    expect(enabledSecond.enabled).toBe(true)

    enabledSecond.dispose()
    disabledFirst.dispose()
  })

  test("does not report a same-location reload as an enabled conflict", () => {
    const providerID = "shared-same-location-switch-provider"
    const first = register(providerID, "location-a", {
      enabled: true,
    })
    first.commit()
    first.dispose()

    const replacement = register(providerID, "location-a", {
      enabled: false,
    })
    replacement.commit()
    expect(replacement.enabledConflict).toBe(false)
    expect(replacement.enabled).toBe(false)
    replacement.dispose()
  })

  test("applies a same-location disable switch when the replacement commits first", () => {
    const providerID = "shared-same-location-switch-order-provider"
    const first = register(providerID, "location-a", {
      enabled: true,
    })
    first.commit()

    const replacement = register(providerID, "location-a", {
      enabled: false,
    })
    replacement.commit()
    expect(replacement.enabled).toBe(false)

    // A retired predecessor from the same location must not re-enable the
    // provider after the replacement already took over that location.
    first.dispose()
    expect(replacement.enabled).toBe(false)
    expect(replacement.coordinator.isEnabled).toBe(false)

    replacement.dispose()
  })

  test("keeps a provider enabled when another location explicitly enables it", () => {
    const providerID = "shared-cross-location-enable-provider"
    const disabled = register(providerID, "location-a", {
      enabled: false,
    })
    disabled.commit()

    const enabled = register(providerID, "location-b", {
      enabled: true,
    })
    enabled.commit()
    expect(enabled.enabled).toBe(true)

    disabled.dispose()
    expect(enabled.enabled).toBe(true)
    expect(enabled.coordinator.isEnabled).toBe(true)

    enabled.dispose()
  })

  test("does not let an uncommitted registration change live limits or the switch", () => {
    const providerID = "shared-uncommitted-policy-provider"
    const committed = register(providerID, "location-a", {
      requestsPerMinute: 10,
      maxConcurrent: 2,
      enabled: true,
    })
    committed.commit()

    const stricter = register(providerID, "location-b", {
      requestsPerMinute: 1,
      maxConcurrent: 1,
      enabled: true,
    })
    expect(stricter.coordinator.currentLimits).toEqual({
      requestsPerMinute: 10,
      maxConcurrent: 2,
    })
    expect(stricter.coordinator.isEnabled).toBe(true)
    expect(stricter.limitConflict).toBe(false)

    stricter.commit()
    expect(stricter.coordinator.currentLimits).toEqual({
      requestsPerMinute: 1,
      maxConcurrent: 1,
    })
    expect(stricter.limitConflict).toBe(true)

    const disabled = register(providerID, "location-c", {
      requestsPerMinute: 0,
      maxConcurrent: 0,
      enabled: false,
    })
    expect(disabled.coordinator.isEnabled).toBe(true)
    disabled.commit()
    expect(disabled.coordinator.isEnabled).toBe(true)
    expect(disabled.enabledConflict).toBe(true)

    disabled.dispose()
    stricter.dispose()
    committed.dispose()
  })

  test("does not let a failed setup establish grouping, scope, or limits", () => {
    const providerID = "shared-failed-policy-provider"
    const failed = register(providerID, "location-a", {
      requestsPerMinute: 1,
      maxConcurrent: 1,
      includeSubagents: false,
      concurrencyScope: "provider",
    })
    expect(failed.coordinator.currentLimits).toEqual({
      requestsPerMinute: 0,
      maxConcurrent: 0,
    })
    expect(failed.coordinator.isEnabled).toBe(false)
    failed.dispose()

    const replacement = register(providerID, "location-b", {
      requestsPerMinute: 10,
      maxConcurrent: 2,
      includeSubagents: true,
      concurrencyScope: "root-session",
    })
    expect(replacement.includeSubagents).toBe(true)
    expect(replacement.concurrencyScope).toBe("root-session")
    replacement.commit()
    expect(replacement.coordinator.scope).toBe("root-session")
    expect(replacement.coordinator.currentLimits).toEqual({
      requestsPerMinute: 10,
      maxConcurrent: 2,
    })
    replacement.dispose()
  })

  test("reconciles concurrently prepared registrations at the commit boundary", () => {
    const providerID = "shared-concurrent-commit-provider"
    const first = register(providerID, "location-a", {
      includeSubagents: true,
      concurrencyScope: "root-session",
    })
    const second = register(providerID, "location-b", {
      includeSubagents: false,
      concurrencyScope: "provider",
    })

    first.commit()
    expect(second.includeSubagents).toBe(true)
    expect(second.groupingAdjusted).toBe(true)
    expect(second.concurrencyScope).toBe("root-session")
    expect(second.scopeAdjusted).toBe(true)

    second.commit()
    expect(second.includeSubagents).toBe(true)
    expect(second.groupingAdjusted).toBe(true)
    expect(second.concurrencyScope).toBe("root-session")
    expect(second.scopeAdjusted).toBe(true)

    second.dispose()
    first.dispose()
  })
})
