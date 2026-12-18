import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test"
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import plugin from "../src/index.ts"
import { CONFIG_FILENAME, LOG_FILENAME } from "../src/constants.ts"

// These tests drive the plugin exactly the way OpenCode does: through the V2
// session hooks, with real HTTP requests against a local OpenAI-compatible
// server. They cover the behaviour that unit tests can only approximate --
// queueing, concurrency slots, lease release and provider isolation.

const DELAY_MS = 500

type HookEntry = { callback: (event: unknown) => unknown }

type Rule = {
  providerID: string
  enabled?: 0 | 1
  requestsPerMinute?: number
  maxConcurrent?: number
  concurrencyScope?: "provider" | "root-session"
}

type RequestResult = {
  providerID: string
  admittedAt: number
  queuedMs: number
  status: number
}

let server: ReturnType<typeof Bun.serve>
let baseURL: string
const tempDirs: string[] = []
const previousConfigDirs: Array<string | undefined> = []

beforeAll(() => {
  server = Bun.serve({
    port: 0,
    async fetch(request) {
      const url = new URL(request.url)
      await request.text()

      if (url.pathname.includes("/force-429")) {
        return new Response(JSON.stringify({ error: { message: "rate limit exceeded" } }), {
          status: 429,
          headers: { "content-type": "application/json" },
        })
      }

      const encoder = new TextEncoder()
      const body = new ReadableStream<Uint8Array>({
        async start(controller) {
          const steps = Math.max(1, Math.floor(DELAY_MS / 100))
          for (let step = 0; step < steps; step++) {
            await Bun.sleep(DELAY_MS / steps)
            controller.enqueue(encoder.encode(`data: ${JSON.stringify({ ok: true })}\n\n`))
          }
          controller.enqueue(encoder.encode("data: [DONE]\n\n"))
          controller.close()
        },
      })
      return new Response(body, { headers: { "content-type": "text/event-stream" } })
    },
  })
  baseURL = `http://127.0.0.1:${server.port}`
})

afterAll(() => {
  server?.stop(true)
})

afterEach(async () => {
  while (previousConfigDirs.length > 0) {
    const previous = previousConfigDirs.pop()
    if (previous === undefined) delete process.env.OPENCODE_CONFIG_DIR
    else process.env.OPENCODE_CONFIG_DIR = previous
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()
    if (dir) await rm(dir, { recursive: true, force: true })
  }
})

async function createScenario(rules: Rule[]) {
  const configDir = await mkdtemp(path.join(os.tmpdir(), "prl-e2e-"))
  tempDirs.push(configDir)

  const previousConfigDir = process.env.OPENCODE_CONFIG_DIR
  previousConfigDirs.push(previousConfigDir)
  process.env.OPENCODE_CONFIG_DIR = configDir

  await writeFile(
    path.join(configDir, CONFIG_FILENAME),
    JSON.stringify(
      {
        queueTimeoutMs: 180_000,
        rules: rules.map((rule) => ({
          providerID: rule.providerID,
          enabled: rule.enabled ?? 1,
          requestsPerMinute: rule.requestsPerMinute ?? 0,
          maxConcurrent: rule.maxConcurrent ?? 0,
          concurrencyScope: rule.concurrencyScope ?? "provider",
          includeSubagents: true,
        })),
      },
      null,
      2,
    ),
    "utf8",
  )

  const hooks = new Map<string, HookEntry>()
  const ctx = {
    options: {},
    location: {
      project: { id: `prl-e2e-${rules.map((rule) => rule.providerID).join("-")}` },
      directory: "C:\\prl-e2e",
    },
    session: {
      hook: async (
        name: string,
        callback: (event: unknown) => unknown,
        scope?: { providerID?: string },
      ) => {
        hooks.set(`${name}:${scope?.providerID ?? ""}`, { callback })
        return { dispose: async () => {} }
      },
      get: async ({ sessionID }: { sessionID: string }) => ({ id: sessionID }),
    },
    event: {
      subscribe: ({ signal }: { signal?: AbortSignal }) => ({
        [Symbol.asyncIterator]() {
          return {
            next: () =>
              new Promise<IteratorResult<never>>((resolve) => {
                signal?.addEventListener(
                  "abort",
                  () => resolve({ done: true, value: undefined as never }),
                  { once: true },
                )
              }),
          }
        },
      }),
    },
    provider: {
      list: async () => ({
        data: rules.map((rule) => ({ id: rule.providerID, settings: { transport: "http" } })),
      }),
    },
  }

  const cleanup = await plugin.setup(ctx as never)
  return {
    configDir,
    cleanup,
    hook: (name: string, providerID: string) => {
      const entry = hooks.get(`${name}:${providerID}`)
      if (!entry) throw new Error(`the plugin did not register ${name} for ${providerID}`)
      return entry.callback
    },
  }
}

async function send(
  scenario: Awaited<ReturnType<typeof createScenario>>,
  providerID: string,
  urlPath = "/v1/chat/completions",
): Promise<RequestResult> {
  const request = new Request(`${baseURL}${urlPath}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ model: "mock-model", messages: [{ role: "user", content: "hi" }] }),
  })

  const event: Record<string, unknown> = {
    request,
    sessionID: `ses_${providerID}`,
    agent: "build",
    model: { id: "mock-model" },
    kind: "primary",
  }

  const admittedAt = Date.now()
  await scenario.hook("http.request", providerID)(event)
  const queuedMs = Date.now() - admittedAt

  const response = await fetch(event.request as Request)
  const responseEvent: Record<string, unknown> = {
    request: event.request,
    response,
    sessionID: `ses_${providerID}`,
    kind: "primary",
  }
  await scenario.hook("http.response", providerID)(responseEvent)
  await (responseEvent.response as Response).text()

  return { providerID, admittedAt, queuedMs, status: response.status }
}

async function readLog(configDir: string): Promise<string> {
  try {
    return await readFile(path.join(configDir, LOG_FILENAME), "utf8")
  } catch {
    return ""
  }
}

describe("end to end over real HTTP", () => {
  test("serializes concurrent requests when the provider allows one at a time", async () => {
    const scenario = await createScenario([
      {
        providerID: "e2e-serial",
        enabled: 1,
        requestsPerMinute: 0,
        maxConcurrent: 1,
        concurrencyScope: "provider",
      },
    ])

    const started = Date.now()
    const results = await Promise.all([
      send(scenario, "e2e-serial"),
      send(scenario, "e2e-serial"),
      send(scenario, "e2e-serial"),
    ])
    const wall = Date.now() - started

    expect(results.map((result) => result.status)).toEqual([200, 200, 200])
    // Each request waits for the one before it to release its slot.
    const queued = results.map((result) => result.queuedMs).sort((a, b) => a - b)
    expect(queued[0]).toBeLessThan(DELAY_MS)
    expect(queued[1]).toBeGreaterThanOrEqual(DELAY_MS * 0.7)
    expect(queued[2]).toBeGreaterThanOrEqual(DELAY_MS * 1.7)
    expect(wall).toBeGreaterThanOrEqual(DELAY_MS * 1.7)

    const log = await readLog(scenario.configDir)
    expect(log).toContain("request waited")
    expect(log).toContain("provider=e2e-serial")

    await scenario.cleanup?.()
  })

  test("keeps the concurrency pools of different providers apart", async () => {
    const scenario = await createScenario([
      {
        providerID: "e2e-alpha",
        enabled: 1,
        requestsPerMinute: 0,
        maxConcurrent: 1,
        concurrencyScope: "provider",
      },
      {
        providerID: "e2e-beta",
        enabled: 1,
        requestsPerMinute: 0,
        maxConcurrent: 1,
        concurrencyScope: "provider",
      },
    ])

    const started = Date.now()
    const results = await Promise.all([
      send(scenario, "e2e-alpha"),
      send(scenario, "e2e-beta"),
      send(scenario, "e2e-alpha"),
      send(scenario, "e2e-beta"),
    ])
    const wall = Date.now() - started

    const first = (providerID: string) =>
      results.filter((result) => result.providerID === providerID).sort((a, b) => a.queuedMs - b.queuedMs)

    // The first request of each provider starts at the same time.
    const alpha = first("e2e-alpha")
    const beta = first("e2e-beta")
    expect(Math.abs(alpha[0]!.admittedAt - beta[0]!.admittedAt)).toBeLessThan(DELAY_MS * 0.5)

    // The second request of each provider still waits for its own provider.
    expect(alpha[1]!.queuedMs).toBeGreaterThanOrEqual(DELAY_MS * 0.7)
    expect(beta[1]!.queuedMs).toBeGreaterThanOrEqual(DELAY_MS * 0.7)

    // A shared pool would need four slots; isolated pools need two.
    expect(wall).toBeLessThan(DELAY_MS * 3.5)

    await scenario.cleanup?.()
  })

  test("records an HTTP 429 returned by the provider", async () => {
    const scenario = await createScenario([
      {
        providerID: "e2e-429",
        enabled: 1,
        requestsPerMinute: 0,
        maxConcurrent: 0,
        concurrencyScope: "provider",
      },
    ])

    const result = await send(scenario, "e2e-429", "/v1/force-429")
    expect(result.status).toBe(429)

    const log = await readLog(scenario.configDir)
    expect(log).toContain("provider returned HTTP 429")
    expect(log).toContain("provider=e2e-429")

    await scenario.cleanup?.()
  })

  test("lets requests through untouched when the rule is disabled", async () => {
    const scenario = await createScenario([
      {
        providerID: "e2e-disabled",
        enabled: 0,
        requestsPerMinute: 1,
        maxConcurrent: 1,
        concurrencyScope: "provider",
      },
    ])

    const started = Date.now()
    const results = await Promise.all([
      send(scenario, "e2e-disabled"),
      send(scenario, "e2e-disabled"),
      send(scenario, "e2e-disabled"),
    ])
    const wall = Date.now() - started

    // No queueing at all, even though the limits would have serialized them.
    for (const result of results) {
      expect(result.queuedMs).toBeLessThan(DELAY_MS * 0.5)
      expect(result.status).toBe(200)
    }
    expect(wall).toBeLessThan(DELAY_MS * 2)

    const log = await readLog(scenario.configDir)
    expect(log).toContain("enabled=0")
    expect(log).not.toContain("request waited")

    await scenario.cleanup?.()
  })
})
