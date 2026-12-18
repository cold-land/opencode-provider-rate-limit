import path from "node:path"
import type { Context, Plugin as PromisePlugin } from "@opencode/plugin/promise/plugin"
import {
  ADMISSION_ERROR_MARKER,
  RateLimitAdmissionError,
  REQUEST_ID_HEADER,
  isRuleDisabledError,
  type RateLimitCoordinator,
  type RequestKind,
} from "./coordinator.ts"
import { loadConfig, type LoadedConfig } from "./config.ts"
import { abortReason } from "./limiter.ts"
import { createLogger, type PluginLogger } from "./log.ts"
import { registerSharedCoordinator, type SharedRegistration } from "./shared.ts"
import {
  LOG_FILENAME,
  MAX_SESSION_CACHE_ENTRIES,
  MAX_SESSION_LOOKUP_RETRY_MS,
  SESSION_LOOKUP_RETRY_MS,
} from "./constants.ts"

const PLUGIN_ID = "opencode.provider-rate-limit"

type ProviderTransport = "http" | "websocket" | "unknown"

async function loadProviderTransports(
  ctx: Pick<Context, "provider">,
  providerIDs: readonly string[],
): Promise<Map<string, ProviderTransport>> {
  const transports = new Map<string, ProviderTransport>(
    providerIDs.map((providerID) => [providerID, "unknown"]),
  )
  try {
    for (const provider of (await ctx.provider.list()).data) {
      if (!transports.has(provider.id)) continue
      transports.set(
        provider.id,
        provider.settings?.transport === "websocket" ? "websocket" : "http",
      )
    }
  } catch {
  }
  return transports
}

type SessionID = Parameters<Context["session"]["get"]>[0]["sessionID"]

const interruptedError = (): Error => new RateLimitAdmissionError("The session was interrupted")
const sessionFailedError = (): Error => new RateLimitAdmissionError("The session execution failed")
const sessionFinishedError = (): Error =>
  new RateLimitAdmissionError("The session execution is no longer running")

/** The error used when a request is cancelled before it reaches the provider. */
const requestAbortReason = (signal: AbortSignal): Error =>
  abortReason(signal, "The request was aborted")

function throwIfAborted(signal: AbortSignal): void {
  if (signal.aborted) throw requestAbortReason(signal)
}

export class QueueTimeoutError extends RateLimitAdmissionError {
  constructor(timeoutMs: number) {
    super(`The provider rate-limit queue wait exceeded ${timeoutMs}ms`)
    this.name = "RateLimitQueueTimeoutError"
  }
}

async function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal) throwIfAborted(signal)
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort)
      resolve()
    }, ms)
    const onAbort = () => {
      clearTimeout(timer)
      signal?.removeEventListener("abort", onAbort)
      reject(requestAbortReason(signal!))
    }
    signal?.addEventListener("abort", onAbort, { once: true })
  })
}

async function withAbort<T>(promise: PromiseLike<T>, signal: AbortSignal): Promise<T> {
  throwIfAborted(signal)
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => {
      signal.removeEventListener("abort", onAbort)
      reject(requestAbortReason(signal))
    }
    signal.addEventListener("abort", onAbort, { once: true })
    Promise.resolve(promise).then(
      (value) => {
        signal.removeEventListener("abort", onAbort)
        resolve(value)
      },
      (error) => {
        signal.removeEventListener("abort", onAbort)
        reject(error)
      },
    )
  })
}

class SessionKeyResolver {
  private readonly cache = new Map<string, string>()

  constructor(
    private readonly ctx: Pick<Context, "session">,
    private includeSubagents: boolean | (() => boolean),
    private readonly maxEntries = MAX_SESSION_CACHE_ENTRIES,
  ) {}

  setIncludeSubagents(includeSubagents: boolean): void {
    this.includeSubagents = includeSubagents
    this.cache.clear()
  }

  async resolve(sessionID: SessionID, signal?: AbortSignal): Promise<string> {
    if (!this.groupingEnabled()) return sessionID
    if (signal) throwIfAborted(signal)

    const cached = this.cache.get(sessionID)
    if (cached) {
      this.set(sessionID, cached)
      return cached
    }

    const chain: SessionID[] = []
    const seen = new Set<string>()
    let current = sessionID
    let retryMs = SESSION_LOOKUP_RETRY_MS

    while (true) {
      if (signal) throwIfAborted(signal)
      const knownRoot = this.cache.get(current)
      if (knownRoot) {
        if (!this.groupingEnabled()) return sessionID
        for (const item of chain) this.set(item, knownRoot)
        return knownRoot
      }
      if (!seen.has(current)) {
        seen.add(current)
        chain.push(current)
      }

      let info: Awaited<ReturnType<Context["session"]["get"]>>
      try {
        info = await this.getSession(current, signal)
        retryMs = SESSION_LOOKUP_RETRY_MS
      } catch (error) {
        if (signal?.aborted) throw requestAbortReason(signal)
        await sleep(retryMs, signal)
        retryMs = Math.min(MAX_SESSION_LOOKUP_RETRY_MS, retryMs * 2)
        continue
      }

      if (!this.groupingEnabled()) return sessionID
      if (!info.parentID) {
        for (const item of chain) this.set(item, current)
        return current
      }
      if (seen.has(info.parentID)) {
        throw new RateLimitAdmissionError(
          `A cycle was found while resolving the root session for ${sessionID}`,
        )
      }
      current = info.parentID
    }
  }

  forget(sessionID: string): void {
    this.cache.delete(sessionID)
  }

  private groupingEnabled(): boolean {
    return typeof this.includeSubagents === "function"
      ? this.includeSubagents()
      : this.includeSubagents
  }

  private async getSession(sessionID: SessionID, signal?: AbortSignal) {
    const request = this.ctx.session.get({ sessionID })
    return signal ? withAbort(request, signal) : request
  }

  private set(sessionID: string, root: string): void {
    this.cache.delete(sessionID)
    this.cache.set(sessionID, root)
    while (this.cache.size > this.maxEntries) {
      const oldest = this.cache.keys().next().value as string | undefined
      if (oldest === undefined) break
      this.cache.delete(oldest)
    }
  }
}

interface MarkedRequest {
  readonly request: Request
  readonly requestID: string
}

function markRequest(request: Request): MarkedRequest {
  const requestID = crypto.randomUUID()
  try {
    request.headers.set(REQUEST_ID_HEADER, requestID)
    if (request.headers.get(REQUEST_ID_HEADER) !== requestID) throw new Error("The request header was not updated")
    return { requestID, request }
  } catch {
    try {
      const headers = new Headers(request.headers)
      headers.set(REQUEST_ID_HEADER, requestID)
      return {
        requestID,
        request: new Request(request, { headers }),
      }
    } catch {
      return { requestID, request }
    }
  }
}

/** Reports where the configuration came from and what needs attention. */
function reportConfig(
  config: LoadedConfig,
  legacyOptions: unknown,
  logger: PluginLogger,
): void {
  if (config.created) {
    logger.info(`created the configuration file ${config.path}`)
  }
  if (config.error !== undefined) {
    logger.warn(`could not use the configuration file ${config.path}: ${config.error}`)
    logger.warn(
      `using the built-in default configuration instead. ` +
        `Fix ${config.path} and restart OpenCode.`,
    )
  }
  for (const issue of config.issues) {
    logger.warn(`config issue at ${issue.path}: ${issue.message}`)
  }
  const legacyKeys =
    typeof legacyOptions === "object" && legacyOptions !== null && !Array.isArray(legacyOptions)
      ? Object.keys(legacyOptions as Record<string, unknown>)
      : []
  if (legacyKeys.length > 0) {
    logger.warn(
      `the "options" field in opencode.json is ignored (found: ${legacyKeys.join(", ")}). ` +
        `Configure rules in ${config.path} instead.`,
    )
  }
  const count = config.options.rules.length
  const source = config.source === "file" ? config.path : "built-in default"
  logger.info(`config: ${source} (${count} ${count === 1 ? "rule" : "rules"})`)
}

const plugin: PromisePlugin = {
  id: PLUGIN_ID,
  async setup(ctx) {
    const config = await loadConfig()
    const logger = await createLogger(path.join(config.directory, LOG_FILENAME))
    reportConfig(config, ctx.options, logger)
    const options = config.options
    const providerTransports = await loadProviderTransports(
      ctx,
      options.rules.map((rule) => rule.providerID),
    )
    const scopeKey = `${ctx.location.project.id}\u0000${ctx.location.directory}`
    const registrations = new Map<string, SharedRegistration>()
    const sessionKeys = new Map<string, SessionKeyResolver>()
    const eventController = new AbortController()
    const dispose = () => {
      eventController.abort()
      for (const registration of registrations.values()) registration.dispose()
    }

    try {
      for (const rule of options.rules) {
        const registration = registerSharedCoordinator({
          providerID: rule.providerID,
          scopeKey,
          limits: {
            requestsPerMinute: rule.requestsPerMinute,
            maxConcurrent: rule.maxConcurrent,
          },
          includeSubagents: rule.includeSubagents,
          concurrencyScope: rule.concurrencyScope,
          enabled: rule.enabled === 1,
        })
        registrations.set(rule.providerID, registration)
        sessionKeys.set(
          rule.providerID,
          new SessionKeyResolver(ctx, () => registration.includeSubagents),
        )
      }

      void watchSessionEvents(
        ctx,
        [...registrations.values()].map((registration) => registration.coordinator),
        [...sessionKeys.values()],
        eventController.signal,
        logger,
      )

      for (const rule of options.rules) {
        const registration = registrations.get(rule.providerID)!
        const coordinator = registration.coordinator
        const resolver = sessionKeys.get(rule.providerID)!
        const scope = { providerID: rule.providerID }

        await ctx.session.hook(
          "http.request",
          async (event) => {
            if (!coordinator.isEnabled) {
              coordinator.noteUntrackedRequest({
                request: event.request,
                ownerSessionID: event.sessionID,
                agentID: event.agent,
                modelID: event.model?.id,
                kind: event.kind,
              })
              return
            }

            const existingID = event.request.headers.get(REQUEST_ID_HEADER)
            if (coordinator.hasRequest(event.request)) return
            if (existingID && coordinator.hasRequestID(existingID)) return

            const marked = markRequest(event.request)
            event.request = marked.request

            if (event.response) {
              coordinator.skip(event.request)
              return
            }

            const controller = new AbortController()
            const startedAt = Date.now()
            const queueTimer = setTimeout(() => {
              controller.abort(new QueueTimeoutError(options.queueTimeoutMs))
            }, options.queueTimeoutMs)
            ;(queueTimer as ReturnType<typeof setTimeout> & { unref?: () => void }).unref?.()

            try {
              const lease = await coordinator.acquire({
                request: event.request,
                requestID: marked.requestID,
                registration,
                sessionKey: (signal) => resolver.resolve(event.sessionID, signal),
                ownerSessionID: event.sessionID,
                kind: event.kind,
                modelID: event.model?.id,
                agentID: event.agent,
                startedAt,
                signal: controller.signal,
              })

              if (
                controller.signal.aborted &&
                !isRuleDisabledError(controller.signal.reason)
              ) {
                lease.release()
                throw requestAbortReason(controller.signal)
              }

              const waitedMs = Date.now() - startedAt
              if (waitedMs >= 1_000) {
                logger.info(
                  `request waited ${waitedMs}ms (provider=${rule.providerID}, session=${event.sessionID})`,
                )
              }
            } finally {
              clearTimeout(queueTimer)
            }
          },
          scope,
        )

        await ctx.session.hook(
          "http.response",
          async (event) => {
            if (event.response.status === 429) {
              logger.warn(
                `provider returned HTTP 429 (provider=${rule.providerID}, session=${event.sessionID})`,
              )
            }
            event.response = coordinator.attachResponse(
              event.request,
              event.response,
              event.sessionID,
              event.kind,
            )
            event.response = coordinator.attachUntrackedResponse(
              event.request,
              event.response,
              event.sessionID,
            )
          },
          scope,
        )

        await ctx.session.hook(
          "retry",
          async (event) => {
            const modelID = event.model?.id
            const agentID = event.agent
            const admissionError = event.error.message.includes(ADMISSION_ERROR_MARKER)
            if (
              !admissionError &&
              (event.error.type === "provider.transport" ||
                event.error.type === "provider.timeout") &&
              providerTransports.get(rule.providerID) === "http" &&
              coordinator.isSessionTracked(event.sessionID) &&
              modelID !== undefined &&
              agentID !== undefined
            ) {
              coordinator.releaseFailedAttempt({
                ownerSessionID: event.sessionID,
                agentID,
                modelID,
              })
            }

            if (admissionError) {
              event.decision = { retry: false }
            }
          },
          scope,
        )
      }

      for (const rule of options.rules) {
        const registration = registrations.get(rule.providerID)!
        registration.commit()
        sessionKeys.get(rule.providerID)?.setIncludeSubagents(registration.includeSubagents)
      }

      for (const rule of options.rules) {
        const registration = registrations.get(rule.providerID)!
        if (registration.groupingAdjusted) {
          logger.warn(
            `using process-wide includeSubagents=${registration.includeSubagents} ` +
              `for provider=${rule.providerID}; the requested value ${rule.includeSubagents} was ignored`,
          )
        }
        if (registration.scopeAdjusted) {
          logger.warn(
            `using process-wide concurrencyScope=${registration.concurrencyScope} ` +
              `for provider=${rule.providerID}; the requested value ${rule.concurrencyScope} was ignored`,
          )
        }
        if (registration.enabledConflict) {
          logger.warn(
            `provider enabled conflict for provider=${rule.providerID}; ` +
              `using process-wide enabled=${registration.enabled ? 1 : 0}; ` +
              `requested enabled=${rule.enabled}, another location requested the opposite value`,
          )
        }
        if (registration.limitConflict) {
          const limits = registration.coordinator.currentLimits
          logger.warn(
            `using process-wide strictest limits for provider=${rule.providerID}: ` +
              `rpm=${limits.requestsPerMinute}, maxConcurrent=${limits.maxConcurrent}; ` +
              `requested rpm=${registration.requestedLimits.requestsPerMinute}, ` +
              `maxConcurrent=${registration.requestedLimits.maxConcurrent}`,
          )
        }
        const limits = registration.coordinator.currentLimits
        logger.info(
          `active: provider=${rule.providerID}, enabled=${registration.enabled ? 1 : 0}, ` +
            `rpm=${limits.requestsPerMinute}, maxConcurrent=${limits.maxConcurrent}, ` +
            `concurrencyScope=${registration.concurrencyScope}, ` +
            `includeSubagents=${registration.includeSubagents}, queueTimeoutMs=${options.queueTimeoutMs}`,
        )
      }

      if (options.rules.length === 0) {
        logger.warn(`active: no provider rules configured in ${config.path}`)
      }

      return async () => {
        dispose()
        await logger.flush()
      }
    } catch (error) {
      dispose()
      throw error
    }
  },
}

export { SessionKeyResolver, markRequest, type MarkedRequest }

export default plugin

type WatchContext = Pick<Context, "event">

/** What a session event does to requests that are still waiting in the queue. */
const EVENT_CANCELS: Record<
  string,
  {
    /** Only requests of these kinds are cancelled; all kinds when omitted. */
    readonly kinds?: readonly RequestKind[]
    /** Cancel only requests that started before the event. */
    readonly beforeEvent: boolean
    readonly reason: () => Error
    readonly forget: boolean
    readonly untrack: boolean
  }
> = {
  "session.deleted": {
    beforeEvent: false,
    reason: interruptedError,
    forget: true,
    untrack: true,
  },
  "session.execution.interrupted": {
    kinds: ["primary"],
    beforeEvent: true,
    reason: interruptedError,
    forget: false,
    untrack: true,
  },
  "session.execution.failed": {
    kinds: ["primary"],
    beforeEvent: true,
    reason: sessionFailedError,
    forget: false,
    untrack: true,
  },
  "session.execution.succeeded": {
    kinds: ["primary"],
    beforeEvent: true,
    reason: sessionFinishedError,
    forget: false,
    untrack: true,
  },
  "session.compaction.failed": {
    kinds: ["compaction"],
    beforeEvent: true,
    reason: sessionFailedError,
    forget: false,
    untrack: false,
  },
  "session.compaction.ended": {
    kinds: ["compaction"],
    beforeEvent: true,
    reason: sessionFinishedError,
    forget: false,
    untrack: false,
  },
}

async function watchSessionEvents(
  ctx: WatchContext,
  coordinators: readonly RateLimitCoordinator[],
  sessionKeys: readonly SessionKeyResolver[],
  signal: AbortSignal,
  logger: PluginLogger,
): Promise<void> {
  try {
    for await (const event of ctx.event.subscribe({
      types: [
        "session.execution.started",
        "session.execution.succeeded",
        "session.execution.failed",
        "session.execution.interrupted",
        "session.compaction.ended",
        "session.compaction.failed",
        "session.deleted",
      ],
      signal,
    })) {
      const ownerSessionID = event.data.sessionID
      const eventTime = event.created

      if (event.type === "session.execution.started") {
        for (const coordinator of coordinators) coordinator.trackSession(ownerSessionID)
        continue
      }

      const cancel = EVENT_CANCELS[event.type]
      if (!cancel) continue

      for (const coordinator of coordinators) {
        coordinator.cancelPending(
          ownerSessionID,
          undefined,
          cancel.kinds,
          cancel.beforeEvent ? eventTime : undefined,
          cancel.reason(),
        )
      }
      if (cancel.forget) {
        for (const resolver of sessionKeys) resolver.forget(ownerSessionID)
      }
      if (cancel.untrack) {
        for (const coordinator of coordinators) coordinator.untrackSession(ownerSessionID)
      }
    }
  } catch (error) {
    if (!signal.aborted) {
      logger.warn(`session event watcher stopped: ${String(error)}`)
    }
  }
}
