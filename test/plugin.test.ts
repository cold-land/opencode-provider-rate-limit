import { afterAll, beforeAll, describe, expect, test } from "bun:test"
import { existsSync, mkdirSync, writeFileSync } from "node:fs"
import { mkdtemp, rm } from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import plugin, { markRequest } from "../src/index.ts"
import { ADMISSION_ERROR_MARKER, REQUEST_ID_HEADER } from "../src/coordinator.ts"
import { CONFIG_FILENAME, LOG_FILENAME } from "../src/constants.ts"

type TestEvent = {
  type: string
  created?: number
  data: { sessionID: string }
}

type HookEntry = {
  callback: (event: unknown) => unknown
  scope?: { providerID?: string }
}

function createEventStream() {
  const queue: TestEvent[] = []
  let waiter:
    | ((result: IteratorResult<TestEvent>) => void)
    | undefined

  const subscribe = ({ signal }: { signal?: AbortSignal }) => ({
    [Symbol.asyncIterator]() {
      return {
        next(): Promise<IteratorResult<TestEvent>> {
          const event = queue.shift()
          if (event) return Promise.resolve({ done: false, value: event })
          return new Promise((resolve) => {
            waiter = resolve
            signal?.addEventListener(
              "abort",
              () => resolve({ done: true, value: undefined }),
              { once: true },
            )
          })
        },
      }
    },
  })

  const emit = (event: TestEvent) => {
    const complete = { ...event, created: event.created ?? Date.now() }
    if (waiter) {
      const resolve = waiter
      waiter = undefined
      resolve({ done: false, value: complete })
      return
    }
    queue.push(complete)
  }

  return { subscribe, emit }
}

function hookKey(name: string, providerID: string): string {
  return `${name}:${providerID}`
}

function nvidiaRule(overrides: Record<string, unknown> = {}) {
  return {
    providerID: "nvidia",
    enabled: 1,
    requestsPerMinute: 38,
    maxConcurrent: 8,
    concurrencyScope: "root-session",
    includeSubagents: true,
    ...overrides,
  }
}

let configDir: string
let previousConfigDir: string | undefined

beforeAll(async () => {
  configDir = await mkdtemp(path.join(os.tmpdir(), "prl-plugin-test-"))
  previousConfigDir = process.env.OPENCODE_CONFIG_DIR
  process.env.OPENCODE_CONFIG_DIR = configDir
})

afterAll(async () => {
  if (previousConfigDir === undefined) delete process.env.OPENCODE_CONFIG_DIR
  else process.env.OPENCODE_CONFIG_DIR = previousConfigDir
  await rm(configDir, { recursive: true, force: true })
})

type ContextOptions = {
  rules?: unknown[]
  queueTimeoutMs?: number
}

function writeTestConfig(options: ContextOptions): void {
  mkdirSync(configDir, { recursive: true })
  writeFileSync(
    path.join(configDir, CONFIG_FILENAME),
    JSON.stringify(
      {
        queueTimeoutMs: options.queueTimeoutMs ?? 240_000,
        rules: options.rules ?? [nvidiaRule()],
      },
      null,
      2,
    ),
    "utf8",
  )
}

function createContext(
  options: ContextOptions = {},
  failHook?: string,
  legacyOptions: Record<string, unknown> = {},
  skipConfigFile = false,
) {
  if (!skipConfigFile) writeTestConfig(options)
  const hooks = new Map<string, HookEntry>()
  const events = createEventStream()
  const rules = options.rules ?? [nvidiaRule()]
  const providers = Array.isArray(rules)
    ? rules.map((rule) => {
        const providerID =
          typeof rule === "object" && rule !== null && "providerID" in rule
            ? String(rule.providerID)
            : ""
        return { id: providerID, settings: { transport: "http" } }
      })
    : []
  const ctx = {
    options: legacyOptions,
    location: {
      project: { id: "plugin-test-project" },
      directory: "C:\\plugin-test-project",
    },
    session: {
      hook: async (
        name: string,
        callback: (event: unknown) => unknown,
        scope?: { providerID?: string },
      ) => {
        if (name === failHook) throw new Error(`failed to register ${name}`)
        hooks.set(hookKey(name, scope?.providerID ?? ""), { callback, scope })
        return { dispose: async () => {} }
      },
      get: async ({ sessionID }: { sessionID: string }) => ({ id: sessionID }),
    },
    event: {
      subscribe: events.subscribe,
    },
    provider: {
      list: async () => ({ data: providers }),
    },
  }
  return { ctx, hooks, events }
}

describe("plugin entrypoint", () => {
  test("registers provider-scoped V2 session hooks for every rule", async () => {
    const { ctx, hooks } = createContext({
      rules: [
        nvidiaRule(),
        {
          providerID: "zai",
          enabled: 1,
          requestsPerMinute: 0,
          maxConcurrent: 1,
          concurrencyScope: "provider",
          includeSubagents: true,
        },
      ],
    })

    const cleanup = await plugin.setup(ctx as never)
    for (const providerID of ["nvidia", "zai"]) {
      expect(hooks.has(hookKey("http.request", providerID))).toBe(true)
      expect(hooks.has(hookKey("http.response", providerID))).toBe(true)
      expect(hooks.has(hookKey("retry", providerID))).toBe(true)
      expect(hooks.get(hookKey("http.request", providerID))?.scope).toEqual({ providerID })
    }

    await cleanup?.()
  })

  test("does not replace the process-wide fetch implementation", async () => {
    const originalFetch = globalThis.fetch
    const { ctx } = createContext()

    const cleanup = await plugin.setup(ctx as never)
    expect(globalThis.fetch).toBe(originalFetch)

    await cleanup?.()
  })

  test("keeps the usable rules when another rule has a problem", async () => {
    const { ctx, hooks } = createContext({
      rules: [nvidiaRule(), nvidiaRule({ enabled: 0 })],
    })
    const warnings: string[] = []
    const originalWarn = console.warn
    console.warn = (...args: Parameters<typeof console.warn>) => {
      warnings.push(args.map(String).join(" "))
    }

    let cleanup: unknown
    try {
      cleanup = await plugin.setup(ctx as never)
    } finally {
      console.warn = originalWarn
    }

    expect(
      warnings.some((warning) => warning.includes('duplicate providerID "nvidia"')),
    ).toBe(true)
    expect(
      warnings.some((warning) => warning.includes("could not use the configuration file")),
    ).toBe(false)
    expect(hooks.has(hookKey("http.request", "nvidia"))).toBe(true)

    if (typeof cleanup === "function") await cleanup()
  })

  test("falls back to the built-in configuration when the file cannot be parsed", async () => {
    await Bun.write(path.join(configDir, CONFIG_FILENAME), "{ not json")
    const { ctx, hooks } = createContext({ rules: [nvidiaRule()] }, undefined, {}, true)
    const warnings: string[] = []
    const originalWarn = console.warn
    console.warn = (...args: Parameters<typeof console.warn>) => {
      warnings.push(args.map(String).join(" "))
    }

    let cleanup: unknown
    try {
      cleanup = await plugin.setup(ctx as never)
    } finally {
      console.warn = originalWarn
    }

    expect(
      warnings.some((warning) => warning.includes("could not use the configuration file")),
    ).toBe(true)
    expect(
      warnings.some((warning) => warning.includes("using the built-in default configuration")),
    ).toBe(true)
    expect(hooks.has(hookKey("http.request", "nvidia"))).toBe(true)

    if (typeof cleanup === "function") await cleanup()
  })

  test("creates the configuration file when it does not exist yet", async () => {
    const directory = path.join(configDir, "auto-created")
    const previous = process.env.OPENCODE_CONFIG_DIR
    process.env.OPENCODE_CONFIG_DIR = directory
    try {
      const { ctx } = createContext({ rules: [nvidiaRule()] }, undefined, {}, true)
      const cleanup = await plugin.setup(ctx as never)

      expect(existsSync(path.join(directory, CONFIG_FILENAME))).toBe(true)
      const written = JSON.parse(
        await Bun.file(path.join(directory, CONFIG_FILENAME)).text(),
      ) as { rules: { providerID: string }[] }
      expect(written.rules.map((rule) => rule.providerID)).toEqual(["nvidia"])

      await cleanup?.()
    } finally {
      process.env.OPENCODE_CONFIG_DIR = previous
    }
  })

  test("ignores the deprecated options field and points at the configuration file", async () => {
    const { ctx, hooks } = createContext(
      { rules: [nvidiaRule({ providerID: "file-provider" })] },
      undefined,
      { rules: [nvidiaRule({ providerID: "legacy-provider" })] },
    )
    const warnings: string[] = []
    const originalWarn = console.warn
    console.warn = (...args: Parameters<typeof console.warn>) => {
      warnings.push(args.map(String).join(" "))
    }

    let cleanup: unknown
    try {
      cleanup = await plugin.setup(ctx as never)
    } finally {
      console.warn = originalWarn
    }

    expect(
      warnings.some((warning) => warning.includes('the "options" field in opencode.json is ignored')),
    ).toBe(true)
    expect(hooks.has(hookKey("http.request", "file-provider"))).toBe(true)
    expect(hooks.has(hookKey("http.request", "legacy-provider"))).toBe(false)

    if (typeof cleanup === "function") await cleanup()
  })

  test("reports the configuration file it used", async () => {
    const { ctx } = createContext({ rules: [nvidiaRule()] })
    const infos: string[] = []
    const originalInfo = console.info
    console.info = (...args: Parameters<typeof console.info>) => {
      infos.push(args.map(String).join(" "))
    }

    let cleanup: unknown
    try {
      cleanup = await plugin.setup(ctx as never)
    } finally {
      console.info = originalInfo
    }

    expect(
      infos.some((info) =>
        info.includes(`config: ${path.join(configDir, CONFIG_FILENAME)} (1 rule)`),
      ),
    ).toBe(true)

    if (typeof cleanup === "function") await cleanup()
  })

  test("writes its startup summary to the log file next to the configuration", async () => {
    const { ctx } = createContext({
      rules: [nvidiaRule({ providerID: "log-file-provider" })],
    })
    const cleanup = await plugin.setup(ctx as never)
    await cleanup?.()

    const logPath = path.join(configDir, LOG_FILENAME)
    const text = await Bun.file(logPath).text()

    expect(text).toContain("config: ")
    expect(text).toContain("1 rule")
    expect(text).toContain("active: provider=log-file-provider")
    expect(text).toContain("rpm=38")
  })

  test("writes a warning to the log file when the options field is used", async () => {
    const { ctx } = createContext(
      { rules: [nvidiaRule()] },
      undefined,
      { rules: [nvidiaRule()] },
    )
    const cleanup = await plugin.setup(ctx as never)
    await cleanup?.()

    const text = await Bun.file(path.join(configDir, LOG_FILENAME)).text()
    expect(text).toContain('WARN [opencode.provider-rate-limit] the "options" field')
    expect(text).toContain("is ignored")
  })

  test("rolls back its shared registrations when hook setup fails", async () => {
    const providerID = "plugin-setup-failure"
    const { ctx } = createContext(
      { rules: [nvidiaRule({ providerID })] },
      "http.response",
    )
    await expect(plugin.setup(ctx as never)).rejects.toThrow("failed to register http.response")
  })

  test("adds a stable request ID without changing the request body", async () => {
    const original = new Request("https://example.test/chat", {
      method: "POST",
      body: "payload",
      headers: { "content-type": "text/plain" },
    })
    const marked = markRequest(original)

    expect(marked.request.method).toBe("POST")
    expect(marked.request.headers.get("content-type")).toBe("text/plain")
    expect(marked.request.headers.get(REQUEST_ID_HEADER)).toBe(marked.requestID)
    expect(await marked.request.text()).toBe("payload")
  })

  test("lets requests pass through when their provider rule is disabled", async () => {
    const { ctx, hooks } = createContext({
      rules: [
        {
          providerID: "plugin-disabled-pass-through",
          enabled: 0,
          requestsPerMinute: 0,
          maxConcurrent: 1,
          concurrencyScope: "provider",
          includeSubagents: true,
        },
      ],
    })
    const cleanup = await plugin.setup(ctx as never)

    const event = {
      sessionID: "disabled-session",
      kind: "primary",
      request: new Request("https://example.test/chat"),
    }
    await hooks.get(hookKey("http.request", "plugin-disabled-pass-through"))?.callback(event)
    expect(event.request.headers.get(REQUEST_ID_HEADER)).toBeNull()

    await cleanup?.()
  })

  test("warns when provider locations request different enabled states", async () => {
    const providerID = "plugin-enabled-conflict"
    const rule = {
      providerID,
      enabled: 1,
      requestsPerMinute: 0,
      maxConcurrent: 1,
      concurrencyScope: "provider",
      includeSubagents: true,
    }

    const warnings: string[] = []
    const originalWarn = console.warn
    console.warn = (...args: Parameters<typeof console.warn>) => {
      warnings.push(args.map(String).join(" "))
    }

    let disabledCleanup: unknown
    let enabledCleanup: unknown
    try {
      // The configuration file changes between the two loads, so the two
      // locations disagree about the enabled state.
      const disabledContext = createContext({ rules: [{ ...rule, enabled: 0 }] })
      disabledContext.ctx.location.directory = "C:\\plugin-enabled-conflict-a"
      disabledCleanup = await plugin.setup(disabledContext.ctx as never)

      const enabledContext = createContext({ rules: [rule] })
      enabledContext.ctx.location.directory = "C:\\plugin-enabled-conflict-b"
      enabledCleanup = await plugin.setup(enabledContext.ctx as never)
    } finally {
      console.warn = originalWarn
      if (typeof disabledCleanup === "function") await disabledCleanup()
      if (typeof enabledCleanup === "function") await enabledCleanup()
    }

    expect(warnings.some((warning) => warning.includes("provider enabled conflict"))).toBe(true)
  })

  test("warns when provider locations request different grouping or scope", async () => {
    const providerID = "plugin-grouping-scope-conflict"

    const warnings: string[] = []
    const originalWarn = console.warn
    console.warn = (...args: Parameters<typeof console.warn>) => {
      warnings.push(args.map(String).join(" "))
    }

    let firstCleanup: unknown
    let secondCleanup: unknown
    try {
      const firstContext = createContext({
        rules: [
          nvidiaRule({
            providerID,
            includeSubagents: true,
            concurrencyScope: "root-session",
          }),
        ],
      })
      firstContext.ctx.location.directory = "C:\\plugin-grouping-scope-a"
      firstCleanup = await plugin.setup(firstContext.ctx as never)

      const secondContext = createContext({
        rules: [
          nvidiaRule({
            providerID,
            includeSubagents: false,
            concurrencyScope: "provider",
          }),
        ],
      })
      secondContext.ctx.location.directory = "C:\\plugin-grouping-scope-b"
      secondCleanup = await plugin.setup(secondContext.ctx as never)
    } finally {
      console.warn = originalWarn
      if (typeof firstCleanup === "function") await firstCleanup()
      if (typeof secondCleanup === "function") await secondCleanup()
    }

    expect(
      warnings.some(
        (warning) =>
          warning.includes("using process-wide includeSubagents=true") &&
          warning.includes("requested value false"),
      ),
    ).toBe(true)
    expect(
      warnings.some(
        (warning) =>
          warning.includes("using process-wide concurrencyScope=root-session") &&
          warning.includes("requested value provider"),
      ),
    ).toBe(true)
  })

  test("lets queued work continue when a config reload disables its provider rule", async () => {
    const providerID = "nvidia-reload-disable"
    const firstContext = createContext({
      rules: [nvidiaRule({ providerID, maxConcurrent: 1 })],
    })
    const firstCleanup = await plugin.setup(firstContext.ctx as never)
    const firstEvent = {
      sessionID: "reload-root",
      kind: "primary",
      request: new Request("https://example.test/chat/1"),
    }
    await firstContext.hooks.get(hookKey("http.request", providerID))?.callback(firstEvent)

    let queuedSettled = false
    const queuedEvent = {
      sessionID: "reload-root",
      kind: "primary",
      request: new Request("https://example.test/chat/2"),
    }
    const queued = (
      firstContext.hooks.get(hookKey("http.request", providerID))?.callback(queuedEvent) as Promise<unknown>
    ).then((value) => {
      queuedSettled = true
      return value
    })
    await Bun.sleep(5)
    expect(queuedSettled).toBe(false)

    await firstCleanup?.()
    const secondContext = createContext({
      rules: [nvidiaRule({ providerID, enabled: 0, maxConcurrent: 1 })],
    })
    const secondCleanup = await plugin.setup(secondContext.ctx as never)

    await queued
    expect(queuedSettled).toBe(true)

    const firstResponse = {
      sessionID: "reload-root",
      kind: "primary",
      request: firstEvent.request,
      response: new Response("ok"),
    }
    await secondContext.hooks.get(hookKey("http.response", providerID))?.callback(firstResponse)
    await firstResponse.response.text()

    const queuedResponse = {
      sessionID: "reload-root",
      kind: "primary",
      request: queuedEvent.request,
      response: new Response("ok"),
    }
    await secondContext.hooks.get(hookKey("http.response", providerID))?.callback(queuedResponse)
    await queuedResponse.response.text()
    await secondCleanup?.()
  })

  test("applies a disabled rule when the replacement plugin loads before the old one is disposed", async () => {
    const providerID = "nvidia-reload-disable-commit-first"
    const firstContext = createContext({
      rules: [nvidiaRule({ providerID, maxConcurrent: 1 })],
    })
    const firstCleanup = await plugin.setup(firstContext.ctx as never)
    const firstEvent = {
      sessionID: "reload-commit-first",
      kind: "primary",
      request: new Request("https://example.test/chat/1"),
    }
    await firstContext.hooks.get(hookKey("http.request", providerID))?.callback(firstEvent)

    // The replacement becomes ready before the predecessor is torn down.
    const secondContext = createContext({
      rules: [nvidiaRule({ providerID, enabled: 0, maxConcurrent: 1 })],
    })
    const secondCleanup = await plugin.setup(secondContext.ctx as never)

    const secondEvent = {
      sessionID: "reload-commit-first",
      kind: "primary",
      request: new Request("https://example.test/chat/2"),
    }
    let secondSettled = false
    const second = (
      secondContext.hooks.get(hookKey("http.request", providerID))?.callback(secondEvent) as Promise<unknown>
    ).then(() => {
      secondSettled = true
    })
    await Bun.sleep(20)
    expect(secondSettled).toBe(true)

    // Disposing the predecessor afterwards must not re-enable the rule.
    await firstCleanup?.()
    const thirdEvent = {
      sessionID: "reload-commit-first",
      kind: "primary",
      request: new Request("https://example.test/chat/3"),
    }
    let thirdSettled = false
    const third = (
      secondContext.hooks.get(hookKey("http.request", providerID))?.callback(thirdEvent) as Promise<unknown>
    ).then(() => {
      thirdSettled = true
    })
    await Bun.sleep(20)
    expect(thirdSettled).toBe(true)

    await second
    await third

    const firstResponse = {
      sessionID: "reload-commit-first",
      kind: "primary",
      request: firstEvent.request,
      response: new Response("ok"),
    }
    await secondContext.hooks.get(hookKey("http.response", providerID))?.callback(firstResponse)
    await firstResponse.response.text()

    await secondCleanup?.()
  })

  test("cancels an in-flight primary queue wait when its execution is interrupted", async () => {
    const providerID = "plugin-interrupted"
    const { ctx, hooks, events } = createContext({
      rules: [nvidiaRule({ providerID })],
    })
    let releaseLookup: (() => void) | undefined
    const lookup = new Promise<void>((resolve) => {
      releaseLookup = resolve
    })
    ctx.session.get = async ({ sessionID }: { sessionID: string }) => {
      await lookup
      return { id: sessionID }
    }

    const cleanup = await plugin.setup(ctx as never)
    const pending = hooks.get(hookKey("http.request", providerID))?.callback({
      sessionID: "session-interrupted",
      kind: "primary",
      request: new Request("https://example.test/chat"),
    }) as Promise<unknown>

    await Bun.sleep(2)
    events.emit({ type: "session.execution.interrupted", data: { sessionID: "session-interrupted" } })
    await expect(pending).rejects.toThrow("interrupted")
    releaseLookup?.()

    await cleanup?.()
  })

  test("does not let a stale interruption block the next execution", async () => {
    const providerID = "plugin-stale-interruption"
    const { ctx, hooks, events } = createContext({
      rules: [nvidiaRule({ providerID })],
    })
    const cleanup = await plugin.setup(ctx as never)

    events.emit({ type: "session.execution.interrupted", data: { sessionID: "session-next" } })
    await Bun.sleep(0)
    events.emit({ type: "session.execution.started", data: { sessionID: "session-next" } })
    await Bun.sleep(0)

    const request = new Request("https://example.test/chat")
    const event = {
      sessionID: "session-next",
      kind: "primary",
      request,
    }
    await hooks.get(hookKey("http.request", providerID))?.callback(event)
    expect(event.request.headers.get(REQUEST_ID_HEADER)).toBeTruthy()

    const responseEvent = {
      sessionID: "session-next",
      kind: "primary",
      request: event.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(responseEvent)
    await responseEvent.response.text()

    await cleanup?.()
  })

  test("bounds a root-session lookup even after the plugin scope is closed", async () => {
    const providerID = "plugin-expired"
    const { ctx, hooks } = createContext({
      queueTimeoutMs: 20,
      rules: [nvidiaRule({ providerID })],
    })
    let releaseLookup: (() => void) | undefined
    const lookup = new Promise<void>((resolve) => {
      releaseLookup = resolve
    })
    ctx.session.get = async ({ sessionID }: { sessionID: string }) => {
      await lookup
      return { id: sessionID }
    }

    const cleanup = await plugin.setup(ctx as never)
    const pending = hooks.get(hookKey("http.request", providerID))?.callback({
      sessionID: "session-expired",
      kind: "primary",
      request: new Request("https://example.test/chat"),
    }) as Promise<unknown>

    await cleanup?.()
    const error = await pending.then(
      () => undefined,
      (reason) => reason,
    )
    expect(error).toBeInstanceOf(Error)
    expect((error as Error).message).toContain("queue wait exceeded")
    releaseLookup?.()
  })

  test("counts a child agent and its root session in the same root-session pool", async () => {
    const providerID = "plugin-root-grouping"
    const { ctx, hooks } = createContext({
      rules: [nvidiaRule({ providerID, maxConcurrent: 2 })],
    })
    ctx.session.get = async ({ sessionID }: { sessionID: string }) =>
      sessionID === "child"
        ? { id: "child", parentID: "root" }
        : { id: sessionID }

    const cleanup = await plugin.setup(ctx as never)
    const rootEvent = {
      sessionID: "root",
      kind: "primary",
      request: new Request("https://example.test/chat/root"),
    }
    const childEvent = {
      sessionID: "child",
      kind: "primary",
      request: new Request("https://example.test/chat/child"),
    }
    await hooks.get(hookKey("http.request", providerID))?.callback(rootEvent)
    await hooks.get(hookKey("http.request", providerID))?.callback(childEvent)

    let thirdSettled = false
    const thirdEvent = {
      sessionID: "child",
      kind: "primary",
      request: new Request("https://example.test/chat/child-2"),
    }
    const third = (
      hooks.get(hookKey("http.request", providerID))?.callback(thirdEvent) as Promise<unknown>
    ).then((value) => {
      thirdSettled = true
      return value
    })
    await Bun.sleep(5)
    expect(thirdSettled).toBe(false)

    const responseEvent = {
      sessionID: "root",
      kind: "primary",
      request: rootEvent.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(responseEvent)
    await responseEvent.response.text()
    await third

    const childResponseEvent = {
      sessionID: "child",
      kind: "primary",
      request: childEvent.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(childResponseEvent)
    await childResponseEvent.response.text()

    const thirdResponseEvent = {
      sessionID: "child",
      kind: "primary",
      request: thirdEvent.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(thirdResponseEvent)
    await thirdResponseEvent.response.text()
    await cleanup?.()
  })

  test("shares provider-scope concurrency across different root sessions", async () => {
    const providerID = "plugin-provider-scope"
    const { ctx, hooks } = createContext({
      rules: [
        {
          providerID,
          enabled: 1,
          requestsPerMinute: 0,
          maxConcurrent: 1,
          concurrencyScope: "provider",
          includeSubagents: true,
        },
      ],
    })
    const cleanup = await plugin.setup(ctx as never)

    const firstEvent = {
      sessionID: "root-a",
      kind: "primary",
      request: new Request("https://example.test/chat/1"),
    }
    await hooks.get(hookKey("http.request", providerID))?.callback(firstEvent)

    let secondSettled = false
    const secondEvent = {
      sessionID: "root-b",
      kind: "primary",
      request: new Request("https://example.test/chat/2"),
    }
    const second = (
      hooks.get(hookKey("http.request", providerID))?.callback(secondEvent) as Promise<unknown>
    ).then((value) => {
      secondSettled = true
      return value
    })
    await Bun.sleep(5)
    expect(secondSettled).toBe(false)

    const responseEvent = {
      sessionID: "root-a",
      kind: "primary",
      request: firstEvent.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(responseEvent)
    await responseEvent.response.text()
    await second

    const secondResponseEvent = {
      sessionID: "root-b",
      kind: "primary",
      request: secondEvent.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(secondResponseEvent)
    await secondResponseEvent.response.text()
    await cleanup?.()
  })

  test("keeps provider rules and concurrency pools isolated", async () => {
    const firstProviderID = "plugin-isolated-a"
    const secondProviderID = "plugin-isolated-b"
    const { ctx, hooks } = createContext({
      rules: [
        {
          providerID: firstProviderID,
          enabled: 1,
          requestsPerMinute: 1,
          maxConcurrent: 1,
          concurrencyScope: "provider",
          includeSubagents: true,
        },
        {
          providerID: secondProviderID,
          enabled: 1,
          requestsPerMinute: 1,
          maxConcurrent: 1,
          concurrencyScope: "provider",
          includeSubagents: true,
        },
      ],
    })
    const cleanup = await plugin.setup(ctx as never)

    const firstEvent = {
      sessionID: "isolated-a",
      kind: "primary",
      request: new Request("https://example.test/chat/a"),
    }
    const secondEvent = {
      sessionID: "isolated-b",
      kind: "primary",
      request: new Request("https://example.test/chat/b"),
    }
    await Promise.all([
      hooks.get(hookKey("http.request", firstProviderID))?.callback(firstEvent),
      hooks.get(hookKey("http.request", secondProviderID))?.callback(secondEvent),
    ])

    expect(firstEvent.request.headers.get(REQUEST_ID_HEADER)).toBeTruthy()
    expect(secondEvent.request.headers.get(REQUEST_ID_HEADER)).toBeTruthy()

    const firstResponse = {
      sessionID: "isolated-a",
      kind: "primary",
      request: firstEvent.request,
      response: new Response("ok"),
    }
    const secondResponse = {
      sessionID: "isolated-b",
      kind: "primary",
      request: secondEvent.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", firstProviderID))?.callback(firstResponse)
    await hooks.get(hookKey("http.response", secondProviderID))?.callback(secondResponse)
    await firstResponse.response.text()
    await secondResponse.response.text()
    await cleanup?.()
  })

  test("releases an unambiguous failed transport attempt before retrying", async () => {
    const providerID = "plugin-transport-retry"
    const { ctx, hooks, events } = createContext({
      rules: [nvidiaRule({ providerID, maxConcurrent: 1 })],
    })
    const cleanup = await plugin.setup(ctx as never)
    const model = { id: "model-a", providerID }
    events.emit({
      type: "session.execution.started",
      data: { sessionID: "session-transport-retry" },
    })
    await Bun.sleep(0)

    const firstEvent = {
      sessionID: "session-transport-retry",
      agent: "agent-a",
      model,
      kind: "primary",
      request: new Request("https://example.test/chat/1"),
    }
    await hooks.get(hookKey("http.request", providerID))?.callback(firstEvent)

    await hooks.get(hookKey("retry", providerID))?.callback({
      sessionID: "session-transport-retry",
      agent: "agent-a",
      model,
      error: { type: "provider.transport", message: "connection reset" },
      attempt: 2,
      decision: { retry: true, delay: 0 },
    })

    const secondEvent = {
      sessionID: "session-transport-retry",
      agent: "agent-a",
      model,
      kind: "primary",
      request: new Request("https://example.test/chat/2"),
    }
    await hooks.get(hookKey("http.request", providerID))?.callback(secondEvent)

    const responseEvent = {
      sessionID: "session-transport-retry",
      agent: "agent-a",
      model,
      kind: "primary",
      request: secondEvent.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(responseEvent)
    await responseEvent.response.text()
    await cleanup?.()
  })

  test("does not infer a failed attempt for a session that started before observation", async () => {
    const providerID = "plugin-unobserved-transport-retry"
    const { ctx, hooks, events } = createContext({
      rules: [nvidiaRule({ providerID, maxConcurrent: 1 })],
    })
    const cleanup = await plugin.setup(ctx as never)
    const model = { id: "model-a", providerID }

    const firstRequest = new Request("https://example.test/chat/1")
    await hooks.get(hookKey("http.request", providerID))?.callback({
      sessionID: "session-unobserved",
      agent: "agent-a",
      model,
      kind: "primary",
      request: firstRequest,
    })
    await hooks.get(hookKey("retry", providerID))?.callback({
      sessionID: "session-unobserved",
      agent: "agent-a",
      model,
      error: { type: "provider.transport", message: "connection reset" },
      attempt: 2,
      decision: { retry: true, delay: 0 },
    })

    let secondSettled = false
    const second = (
      hooks.get(hookKey("http.request", providerID))?.callback({
        sessionID: "session-unobserved",
        agent: "agent-a",
        model,
        kind: "primary",
        request: new Request("https://example.test/chat/2"),
      }) as Promise<unknown>
    ).then((value) => {
      secondSettled = true
      return value
    })
    await Bun.sleep(5)
    expect(secondSettled).toBe(false)

    const outcome = second.then(
      () => undefined,
      (error) => error,
    )
    events.emit({
      type: "session.execution.failed",
      data: { sessionID: "session-unobserved" },
    })
    await Bun.sleep(5)
    expect(await outcome).toBeInstanceOf(Error)
    const firstResponse = {
      sessionID: "session-unobserved",
      agent: "agent-a",
      model,
      kind: "primary",
      request: firstRequest,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(firstResponse)
    await firstResponse.response.text()
    await cleanup?.()
  })

  test("does not infer a failed HTTP attempt for a websocket provider", async () => {
    const providerID = "plugin-websocket-transport-retry"
    const { ctx, hooks, events } = createContext({
      rules: [nvidiaRule({ providerID, maxConcurrent: 1 })],
    })
    ctx.provider.list = async () => ({
      data: [{ id: providerID, settings: { transport: "websocket" } }],
    })
    const cleanup = await plugin.setup(ctx as never)
    const model = { id: "model-a", providerID }
    events.emit({
      type: "session.execution.started",
      data: { sessionID: "session-websocket-retry" },
    })
    await Bun.sleep(0)

    const firstRequest = new Request("https://example.test/chat/1")
    await hooks.get(hookKey("http.request", providerID))?.callback({
      sessionID: "session-websocket-retry",
      agent: "agent-a",
      model,
      kind: "primary",
      request: firstRequest,
    })
    await hooks.get(hookKey("retry", providerID))?.callback({
      sessionID: "session-websocket-retry",
      agent: "agent-a",
      model,
      error: { type: "provider.transport", message: "connection reset" },
      attempt: 2,
      decision: { retry: true, delay: 0 },
    })

    let secondSettled = false
    const second = (
      hooks.get(hookKey("http.request", providerID))?.callback({
        sessionID: "session-websocket-retry",
        agent: "agent-a",
        model,
        kind: "primary",
        request: new Request("https://example.test/chat/2"),
      }) as Promise<unknown>
    ).then((value) => {
      secondSettled = true
      return value
    })
    await Bun.sleep(5)
    expect(secondSettled).toBe(false)

    const outcome = second.then(
      () => undefined,
      (error) => error,
    )
    events.emit({
      type: "session.execution.failed",
      data: { sessionID: "session-websocket-retry" },
    })
    await Bun.sleep(5)
    expect(await outcome).toBeInstanceOf(Error)
    const firstResponse = {
      sessionID: "session-websocket-retry",
      agent: "agent-a",
      model,
      kind: "primary",
      request: firstRequest,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(firstResponse)
    await firstResponse.response.text()
    await cleanup?.()
  })

  test("does not release a healthy lease from an ambiguous transport retry", async () => {
    const providerID = "plugin-ambiguous-transport-retry"
    const { ctx, hooks, events } = createContext({
      rules: [nvidiaRule({ providerID, maxConcurrent: 2 })],
    })
    const cleanup = await plugin.setup(ctx as never)
    const model = { id: "model-a", providerID }
    events.emit({
      type: "session.execution.started",
      data: { sessionID: "session-transport-retry" },
    })
    await Bun.sleep(0)

    const activeRequests = [
      new Request("https://example.test/chat/1"),
      new Request("https://example.test/chat/2"),
    ]
    for (const request of activeRequests) {
      await hooks.get(hookKey("http.request", providerID))?.callback({
        sessionID: "session-transport-retry",
        agent: "agent-a",
        model,
        kind: "primary",
        request,
      })
    }

    await hooks.get(hookKey("retry", providerID))?.callback({
      sessionID: "session-transport-retry",
      agent: "agent-a",
      model,
      error: { type: "provider.transport", message: "connection reset" },
      attempt: 2,
      decision: { retry: true, delay: 0 },
    })

    let thirdSettled = false
    const third = (
      hooks.get(hookKey("http.request", providerID))?.callback({
        sessionID: "session-transport-retry",
        agent: "agent-a",
        model,
        kind: "primary",
        request: new Request("https://example.test/chat/3"),
      }) as Promise<unknown>
    ).then((value) => {
      thirdSettled = true
      return value
    })
    await Bun.sleep(5)
    expect(thirdSettled).toBe(false)

    const thirdOutcome = third.then(
      () => undefined,
      (error) => error,
    )
    events.emit({ type: "session.execution.failed", data: { sessionID: "session-transport-retry" } })
    await Bun.sleep(5)
    expect(await thirdOutcome).toBeInstanceOf(Error)

    for (const request of activeRequests) {
      const responseEvent = {
        sessionID: "session-transport-retry",
        agent: "agent-a",
        model,
        kind: "primary",
        request,
        response: new Response("ok"),
      }
      await hooks.get(hookKey("http.response", providerID))?.callback(responseEvent)
      await responseEvent.response.text()
    }
    await cleanup?.()
  })

  test("does not release a healthy request when a response body fails", async () => {
    const providerID = "plugin-response-body-failure"
    const { ctx, hooks, events } = createContext({
      rules: [nvidiaRule({ providerID, maxConcurrent: 2 })],
    })
    const cleanup = await plugin.setup(ctx as never)
    const model = { id: "model-a", providerID }
    events.emit({
      type: "session.execution.started",
      data: { sessionID: "session-response-body-failure" },
    })
    await Bun.sleep(0)

    const healthyEvent = {
      sessionID: "session-response-body-failure",
      agent: "agent-a",
      model,
      kind: "primary",
      request: new Request("https://example.test/chat/healthy"),
    }
    await hooks.get(hookKey("http.request", providerID))?.callback(healthyEvent)

    const failedEvent = {
      sessionID: "session-response-body-failure",
      agent: "agent-a",
      model,
      kind: "primary",
      request: new Request("https://example.test/chat/failed"),
    }
    await hooks.get(hookKey("http.request", providerID))?.callback(failedEvent)
    const failedResponseEvent = {
      sessionID: "session-response-body-failure",
      agent: "agent-a",
      model,
      kind: "primary",
      request: failedEvent.request,
      response: new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            controller.error(new Error("stream failed"))
          },
        }),
      ),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(failedResponseEvent)
    await expect(failedResponseEvent.response.text()).rejects.toThrow("stream failed")

    await hooks.get(hookKey("retry", providerID))?.callback({
      sessionID: "session-response-body-failure",
      agent: "agent-a",
      model,
      error: { type: "provider.transport", message: "stream failed" },
      attempt: 2,
      decision: { retry: true, delay: 0 },
    })

    const thirdEvent = {
      sessionID: "session-response-body-failure",
      agent: "agent-a",
      model,
      kind: "primary",
      request: new Request("https://example.test/chat/third"),
    }
    await hooks.get(hookKey("http.request", providerID))?.callback(thirdEvent)

    let fourthSettled = false
    const fourthEvent = {
      sessionID: "session-response-body-failure",
      agent: "agent-a",
      model,
      kind: "primary",
      request: new Request("https://example.test/chat/fourth"),
    }
    const fourth = (
      hooks.get(hookKey("http.request", providerID))?.callback(fourthEvent) as Promise<unknown>
    ).then((value) => {
      fourthSettled = true
      return value
    })
    await Bun.sleep(5)
    expect(fourthSettled).toBe(false)

    const healthyResponseEvent = {
      sessionID: "session-response-body-failure",
      agent: "agent-a",
      model,
      kind: "primary",
      request: healthyEvent.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(healthyResponseEvent)
    await healthyResponseEvent.response.text()
    await fourth

    const thirdResponseEvent = {
      sessionID: "session-response-body-failure",
      agent: "agent-a",
      model,
      kind: "primary",
      request: thirdEvent.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(thirdResponseEvent)
    await thirdResponseEvent.response.text()
    await cleanup?.()
  })

  test("rejects a queue wait that exceeds the bounded admission timeout", async () => {
    const providerID = "plugin-queue-timeout"
    const { ctx, hooks, events } = createContext({
      queueTimeoutMs: 20,
      rules: [nvidiaRule({ providerID, maxConcurrent: 1 })],
    })
    const cleanup = await plugin.setup(ctx as never)
    events.emit({
      type: "session.execution.started",
      data: { sessionID: "session-timeout" },
    })
    await Bun.sleep(0)

    const firstEvent = {
      sessionID: "session-timeout",
      kind: "primary",
      request: new Request("https://example.test/chat/1"),
    }
    await hooks.get(hookKey("http.request", providerID))?.callback(firstEvent)

    const error = await (
      hooks.get(hookKey("http.request", providerID))?.callback({
        sessionID: "session-timeout",
        kind: "primary",
        request: new Request("https://example.test/chat/2"),
      }) as Promise<unknown>
    ).then(
      () => undefined,
      (reason) => reason,
    )
    expect(error).toBeInstanceOf(Error)
    expect((error as Error).message).toContain("queue wait exceeded")
    expect((error as Error).message).toContain(ADMISSION_ERROR_MARKER)

    const retryEvent = {
      sessionID: "session-timeout",
      agent: "agent-a",
      model: { id: "model-a", providerID },
      error: { type: "provider.timeout", message: (error as Error).message },
      attempt: 2,
      decision: { retry: true, delay: 0 },
    }
    await hooks.get(hookKey("retry", providerID))?.callback(retryEvent)
    expect(retryEvent.decision.retry).toBe(false)

    // A queue-admission failure is not proof that the one healthy active
    // lease failed. The defensive retry path must not release that lease.
    let thirdSettled = false
    const third = (
      hooks.get(hookKey("http.request", providerID))?.callback({
        sessionID: "session-timeout",
        agent: "agent-a",
        model: { id: "model-a", providerID },
        kind: "primary",
        request: new Request("https://example.test/chat/3"),
      }) as Promise<unknown>
    ).then((value) => {
      thirdSettled = true
      return value
    })
    await Bun.sleep(5)
    expect(thirdSettled).toBe(false)

    const outcome = third.then(
      () => undefined,
      (reason) => reason,
    )
    events.emit({
      type: "session.execution.failed",
      data: { sessionID: "session-timeout" },
    })
    await Bun.sleep(5)
    expect(await outcome).toBeInstanceOf(Error)

    const firstResponse = {
      sessionID: "session-timeout",
      kind: "primary",
      request: firstEvent.request,
      response: new Response("ok"),
    }
    await hooks.get(hookKey("http.response", providerID))?.callback(firstResponse)
    await firstResponse.response.text()
    await cleanup?.()
  })
})
