import { describe, expect, test } from "bun:test"
import { SessionKeyResolver } from "../src/index.ts"
import { ADMISSION_ERROR_MARKER } from "../src/coordinator.ts"

describe("SessionKeyResolver", () => {
  test("groups descendants with their root session", async () => {
    const sessions: Record<string, { id: string; parentID?: string }> = {
      root: { id: "root" },
      child: { id: "child", parentID: "root" },
      grandchild: { id: "grandchild", parentID: "child" },
    }
    const resolver = new SessionKeyResolver(
      {
        session: {
          get: async ({ sessionID }: { sessionID: string }) => sessions[sessionID]!,
        },
      } as never,
      true,
    )

    expect(await resolver.resolve("grandchild")).toBe("root")
    expect(await resolver.resolve("child")).toBe("root")
  })

  test("retries a temporary parent lookup instead of splitting the root group", async () => {
    let childCalls = 0
    const resolver = new SessionKeyResolver(
      {
        session: {
          get: async ({ sessionID }: { sessionID: string }) => {
            if (sessionID === "child" && childCalls++ < 2) {
              throw new Error("temporary failure")
            }
            return sessionID === "child"
              ? { id: "child", parentID: "root" }
              : { id: "root" }
          },
        },
      } as never,
      true,
    )

    expect(await resolver.resolve("child")).toBe("root")
    expect(childCalls).toBeGreaterThanOrEqual(3)
  })

  test("stops retrying when admission is aborted", async () => {
    const controller = new AbortController()
    const resolver = new SessionKeyResolver(
      {
        session: {
          get: async () => {
            throw new Error("temporary failure")
          },
        },
      } as never,
      true,
    )

    const pending = resolver.resolve("child", controller.signal)
    await Bun.sleep(5)
    controller.abort(new Error("cancelled"))
    await expect(pending).rejects.toThrow("cancelled")
  })

  test("rejects a parent cycle as a terminal admission error", async () => {
    const resolver = new SessionKeyResolver(
      {
        session: {
          get: async ({ sessionID }: { sessionID: string }) => ({
            id: sessionID,
            parentID: sessionID,
          }),
        },
      } as never,
      true,
    )

    await expect(resolver.resolve("child")).rejects.toThrow(ADMISSION_ERROR_MARKER)
  })

  test("reconciles its grouping mode and clears stale mappings", async () => {
    const resolver = new SessionKeyResolver(
      {
        session: {
          get: async ({ sessionID }: { sessionID: string }) =>
            sessionID === "child" ? { id: "child", parentID: "root" } : { id: sessionID },
        },
      } as never,
      true,
    )

    expect(await resolver.resolve("child")).toBe("root")
    resolver.setIncludeSubagents(false)
    expect(await resolver.resolve("child")).toBe("child")
    resolver.setIncludeSubagents(true)
    expect(await resolver.resolve("child")).toBe("root")
  })

  test("clears cached mappings when a live grouping callback is reconciled", async () => {
    let includeSubagents = true
    const resolver = new SessionKeyResolver(
      {
        session: {
          get: async ({ sessionID }: { sessionID: string }) =>
            sessionID === "child" ? { id: "child", parentID: "root" } : { id: sessionID },
        },
      } as never,
      () => includeSubagents,
    )

    expect(await resolver.resolve("child")).toBe("root")
    includeSubagents = false
    resolver.setIncludeSubagents(false)
    expect(await resolver.resolve("child")).toBe("child")
  })

  test("reads the process-wide grouping mode dynamically", async () => {
    let includeSubagents = false
    const resolver = new SessionKeyResolver(
      {
        session: {
          get: async ({ sessionID }: { sessionID: string }) =>
            sessionID === "child" ? { id: "child", parentID: "root" } : { id: sessionID },
        },
      } as never,
      () => includeSubagents,
    )

    expect(await resolver.resolve("child")).toBe("child")
    includeSubagents = true
    expect(await resolver.resolve("child")).toBe("root")
  })

  test("rechecks the grouping mode after an asynchronous parent lookup", async () => {
    let includeSubagents = true
    let releaseLookup: (() => void) | undefined
    const lookup = new Promise<void>((resolve) => {
      releaseLookup = resolve
    })
    const resolver = new SessionKeyResolver(
      {
        session: {
          get: async ({ sessionID }: { sessionID: string }) => {
            await lookup
            return sessionID === "child" ? { id: "child", parentID: "root" } : { id: sessionID }
          },
        },
      } as never,
      () => includeSubagents,
    )

    const pending = resolver.resolve("child")
    await Bun.sleep(0)
    includeSubagents = false
    releaseLookup?.()
    expect(await pending).toBe("child")
  })

  test("can forget a deleted session mapping", async () => {
    let calls = 0
    const resolver = new SessionKeyResolver(
      {
        session: {
          get: async ({ sessionID }: { sessionID: string }) => {
            calls++
            return { id: sessionID }
          },
        },
      } as never,
      true,
    )

    expect(await resolver.resolve("root")).toBe("root")
    expect(await resolver.resolve("root")).toBe("root")
    expect(calls).toBe(1)

    resolver.forget("root")
    expect(await resolver.resolve("root")).toBe("root")
    expect(calls).toBe(2)
  })
})
