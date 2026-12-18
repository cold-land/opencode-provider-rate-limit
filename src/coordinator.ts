import {
  abortReason,
  ConcurrencyLimiter,
  SlidingWindowLimiter,
  systemClock,
  type Clock,
  type WindowReservation,
} from "./limiter.ts"
import type { ConcurrencyScope } from "./options.ts"
import {
  ADMISSION_ERROR_MARKER,
  DEFAULT_UNACKNOWLEDGED_LEASE_TIMEOUT_MS,
  MAX_PENDING_REQUESTS,
  PROVIDER_CONCURRENCY_KEY,
  REQUEST_ID_HEADER,
  RESPONSE_ANOMALY_TTL_MS,
  RULE_DISABLED_ERROR_CODE,
  UNLIMITED_LIMIT,
} from "./constants.ts"

export { ADMISSION_ERROR_MARKER, REQUEST_ID_HEADER } from "./constants.ts"

export type RequestKind = "primary" | "compaction" | "title" | "generate"

export interface CoordinatorLimits {
  readonly requestsPerMinute: number
  readonly maxConcurrent: number
}

export interface CoordinatorRegistration {
  readonly id: string
  readonly active: boolean
}

export interface AcquireInput {
  readonly request: Request
  readonly requestID?: string
  readonly registration?: CoordinatorRegistration
  readonly sessionKey: string | ((signal: AbortSignal) => Promise<string>)
  readonly ownerSessionID: string
  readonly kind?: RequestKind
  readonly modelID?: string
  readonly agentID?: string
  readonly startedAt?: number
  readonly signal?: AbortSignal
}

export interface LeaseState {
  readonly request: Request
  readonly requestID: string
  readonly sessionKey: string
  readonly ownerSessionID: string
  registrationID: string
  readonly kind: RequestKind
  readonly modelID: string | undefined
  readonly agentID: string | undefined
  readonly slot: { release(): void }
  readonly bypassed: boolean
  released: boolean
  responseSeen: boolean
  timedOut: boolean
  timer: ReturnType<typeof setTimeout> | undefined
  release(): void
}

interface PendingWaiter {
  registrationID: string
  readonly kind: RequestKind
  readonly controller: AbortController
  readonly startedAt: number
}

function canEmitRetryEvent(kind: RequestKind): boolean {
  return kind === "primary" || kind === "compaction"
}

export class RateLimitAdmissionError extends Error {
  constructor(message: string) {
    super(`${ADMISSION_ERROR_MARKER}: ${message}`)
    this.name = "RateLimitAdmissionError"
  }
}

export class RuleDisabledError extends Error {
  readonly code = RULE_DISABLED_ERROR_CODE

  constructor() {
    super("The provider rate-limit rule was disabled")
    this.name = "RuleDisabledError"
  }
}

export function isRuleDisabledError(error: unknown): boolean {
  if (error instanceof RuleDisabledError) return true
  return (
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    (error as { code?: unknown }).code === RULE_DISABLED_ERROR_CODE
  )
}

/** A marker that is dropped from its session list once it expires. */
interface ExpiringMarker {
  readonly ownerSessionID: string
  readonly expiresAt: number
  timer: ReturnType<typeof setTimeout> | undefined
}

interface UntrackedRequestMarker extends ExpiringMarker {
  readonly request: Request
  readonly requestID: string | undefined
  readonly agentID: string | undefined
  readonly modelID: string | undefined
  readonly kind: RequestKind
}

interface ResponseAnomalyMarker extends ExpiringMarker {
  readonly agentID: string | undefined
  readonly modelID: string | undefined
}

export class RateLimitCoordinator {
  private rpm: SlidingWindowLimiter | undefined
  private readonly sessions = new Map<string, ConcurrencyLimiter>()
  private providerLimiter: ConcurrencyLimiter | undefined
  private readonly requests = new WeakMap<Request, LeaseState>()
  private readonly requestIDs = new Map<string, LeaseState>()
  private readonly pendingRequestIDs = new WeakMap<Request, string>()
  private readonly reservedRequestIDs = new Set<string>()
  private readonly skipped = new WeakSet<Request>()
  private readonly pending = new Map<string, Set<PendingWaiter>>()
  private readonly acquisitionControllers = new Set<AbortController>()
  private limits: CoordinatorLimits
  private limitsVersion = 0
  private concurrencyScope: ConcurrencyScope
  private enabled: boolean
  private nextRequestID = 0
  private pendingCount = 0
  private readonly untrackedRequests = new Map<string, UntrackedRequestMarker[]>()
  private readonly untrackedRequestObjects = new WeakMap<Request, UntrackedRequestMarker>()
  private readonly responseAnomalies = new Map<string, ResponseAnomalyMarker[]>()
  private readonly responseAnomalyStates = new WeakSet<LeaseState>()
  private readonly trackedSessions = new Set<string>()
  private readonly untrackedWindows = new Map<string, number>()
  private closed = false

  constructor(
    limits: CoordinatorLimits,
    private readonly options: {
      concurrencyScope?: ConcurrencyScope
      windowMs?: number
      clock?: Clock
      unacknowledgedLeaseTimeoutMs?: number
      untrackedRequestTimeoutMs?: number
      beforeFinalAdmission?: () => void
    } = {},
  ) {
    this.validateLimits(limits)
    this.limits = { ...limits }
    this.concurrencyScope = options.concurrencyScope ?? "root-session"
    this.enabled = true
    if (this.limits.requestsPerMinute > 0) this.rpm = this.createRPM(this.limits.requestsPerMinute)
  }

  get isEnabled(): boolean {
    return this.enabled
  }

  get currentLimits(): CoordinatorLimits {
    return { ...this.limits }
  }

  get scope(): ConcurrencyScope {
    return this.concurrencyScope
  }

  trackSession(sessionID: string): void {
    if (!this.closed) this.trackedSessions.add(sessionID)
  }

  untrackSession(sessionID: string): void {
    this.trackedSessions.delete(sessionID)
  }

  isSessionTracked(sessionID: string): boolean {
    return this.trackedSessions.has(sessionID)
  }

  private validateLimits(limits: CoordinatorLimits): void {
    if (!Number.isSafeInteger(limits.requestsPerMinute) || limits.requestsPerMinute < 0) {
      throw new Error("requestsPerMinute must be a non-negative integer")
    }
    if (!Number.isSafeInteger(limits.maxConcurrent) || limits.maxConcurrent < 0) {
      throw new Error("maxConcurrent must be a non-negative integer")
    }
  }

  setLimits(limits: CoordinatorLimits): void {
    if (this.closed) return
    this.validateLimits(limits)
    if (
      this.limits.requestsPerMinute === limits.requestsPerMinute &&
      this.limits.maxConcurrent === limits.maxConcurrent
    ) {
      return
    }
    this.limits = { ...limits }
    this.limitsVersion++

    if (limits.requestsPerMinute > 0) {
      if (!this.rpm) this.rpm = this.createRPM(limits.requestsPerMinute)
      else this.rpm.setLimit(limits.requestsPerMinute)
    } else if (this.rpm) {
      this.rpm.setLimit(UNLIMITED_LIMIT)
    }

    const concurrencyLimit = limits.maxConcurrent > 0 ? limits.maxConcurrent : UNLIMITED_LIMIT
    if (this.providerLimiter) this.providerLimiter.setLimit(concurrencyLimit)
    for (const limiter of this.sessions.values()) limiter.setLimit(concurrencyLimit)
  }

  setConcurrencyScope(scope: ConcurrencyScope): void {
    if (this.closed || this.concurrencyScope === scope) return
    if (this.requestIDs.size > 0 || this.pendingCount > 0) {
      throw new Error("Cannot change concurrency scope while provider requests are active")
    }
    this.concurrencyScope = scope
    this.providerLimiter?.close()
    this.providerLimiter = undefined
    for (const limiter of this.sessions.values()) limiter.close()
    this.sessions.clear()
  }

  setEnabled(enabled: boolean): void {
    if (this.closed || this.enabled === enabled) return
    this.enabled = enabled
    if (!enabled) {
      for (const controller of this.acquisitionControllers) {
        controller.abort(new RuleDisabledError())
      }
    }
  }

  async acquire(input: AcquireInput): Promise<LeaseState> {
    if (this.closed) throw new RateLimitAdmissionError("The provider rate-limit coordinator is closed")
    const requestID = input.requestID ?? `auto-${++this.nextRequestID}`
    const registration = input.registration
    if (registration && !registration.active) {
      throw new RateLimitAdmissionError("The plugin registration was disposed")
    }
    if (this.requests.has(input.request) || this.pendingRequestIDs.has(input.request)) {
      throw new RateLimitAdmissionError("The provider request is already being rate-limited")
    }
    if (this.requestIDs.has(requestID) || this.reservedRequestIDs.has(requestID)) {
      throw new RateLimitAdmissionError(`Duplicate provider rate-limit request ID: ${requestID}`)
    }

    this.reservedRequestIDs.add(requestID)
    this.pendingRequestIDs.set(input.request, requestID)

    const controller = new AbortController()
    const externalSignal = input.signal
    const onExternalAbort = () => controller.abort(abortReason(externalSignal!))
    if (externalSignal?.aborted) onExternalAbort()
    else externalSignal?.addEventListener("abort", onExternalAbort, { once: true })
    this.acquisitionControllers.add(controller)

    const kind = input.kind ?? "primary"
    const startedAt = input.startedAt ?? Date.now()
    let slot: { release(): void } | undefined
    let rpmReservation: WindowReservation | undefined
    let resolvedSessionKey: string | undefined
    let registrationID = registration?.id ?? "default"
    let admitted = false

    /** Takes a slot without limiting it, used while a rule is disabled. */
    const bypassLease = (): LeaseState => {
      const bypassKey = this.bypassConcurrencyKey(input, resolvedSessionKey)
      const bypassSlot = slot ?? this.getConcurrencyLimiter(bypassKey).reserve()
      slot = bypassSlot
      return this.createLease(input, requestID, registrationID, bypassKey, bypassSlot, true)
    }

    try {
      if (controller.signal.aborted) throw abortReason(controller.signal)
      if (!this.enabled) {
        const lease = bypassLease()
        admitted = true
        return lease
      }

      const waiter = this.addPending(
        input.ownerSessionID,
        registrationID,
        kind,
        controller,
        startedAt,
      )
      registrationID = waiter.registrationID

      let sessionKey = PROVIDER_CONCURRENCY_KEY
      const ensureConcurrency = async (): Promise<number> => {
        const version = this.limitsVersion
        if (this.concurrencyScope === "root-session") {
          sessionKey =
            resolvedSessionKey ??
            (typeof input.sessionKey === "function"
              ? await input.sessionKey(controller.signal)
              : input.sessionKey)
          resolvedSessionKey = sessionKey
          if (version !== this.limitsVersion) return version
        }
        const limiter = this.getConcurrencyLimiter(sessionKey)
        if (slot && limiter.isOverLimit) {
          slot.release()
          slot = undefined
          rpmReservation?.release()
          rpmReservation = undefined
        }
        if (!slot) slot = await limiter.acquire(controller.signal)
        return version
      }

      const ensureRPM = async (): Promise<number> => {
        const version = this.limitsVersion
        if (this.limits.requestsPerMinute <= 0) {
          rpmReservation?.release()
          rpmReservation = undefined
          return version
        }

        const limiter = this.getRPM()
        if (
          rpmReservation &&
          (rpmReservation.version !== limiter.currentVersion || !rpmReservation.isValid())
        ) {
          rpmReservation.release()
          rpmReservation = undefined
        }
        if (!rpmReservation) rpmReservation = await limiter.acquire(controller.signal)
        return version
      }

      while (true) {
        const concurrencyVersion = await ensureConcurrency()
        if (concurrencyVersion !== this.limitsVersion) continue

        const rpmVersion = await ensureRPM()
        if (rpmVersion !== this.limitsVersion) continue

        this.options.beforeFinalAdmission?.()
        if (concurrencyVersion !== this.limitsVersion) continue

        if (this.limits.requestsPerMinute > 0) {
          const limiter = this.getRPM()
          if (
            !rpmReservation ||
            rpmReservation.version !== limiter.currentVersion ||
            !rpmReservation.isValid()
          ) {
            continue
          }
          if (!rpmReservation.commit()) continue
        } else if (rpmReservation) {
          continue
        }

        if (this.limits.maxConcurrent > 0) {
          const limiter = this.getConcurrencyLimiter(sessionKey)
          if (!slot) continue
          if (limiter.activeCount > this.limits.maxConcurrent) {
            slot.release()
            slot = undefined
            rpmReservation?.release()
            rpmReservation = undefined
            continue
          }
        }
        break
      }

      if (controller.signal.aborted) throw abortReason(controller.signal)
      if (!this.enabled) throw new RuleDisabledError()
      if (this.closed) throw new RateLimitAdmissionError("The provider rate-limit coordinator is closed")
      if (!slot) {
        throw new RateLimitAdmissionError("The provider concurrency slot was not acquired")
      }

      const lease = this.createLease(
        input,
        requestID,
        waiter.registrationID,
        sessionKey,
        slot,
        false,
      )
      admitted = true
      return lease
    } catch (error) {
      if (isRuleDisabledError(error)) {
        if (this.closed) {
          error = new RateLimitAdmissionError("The provider rate-limit coordinator is closed")
        } else if (externalSignal?.aborted) {
          error = abortReason(externalSignal)
        } else {
          rpmReservation?.release()
          rpmReservation = undefined
          const lease = bypassLease()
          admitted = true
          return lease
        }
      }
      if (!admitted) {
        slot?.release()
        rpmReservation?.release()
        if (resolvedSessionKey !== undefined && this.concurrencyScope === "root-session") {
          this.removeIdleSession(resolvedSessionKey)
        }
      }
      throw error
    } finally {
      externalSignal?.removeEventListener("abort", onExternalAbort)
      this.acquisitionControllers.delete(controller)
      this.removePending(input.ownerSessionID, controller)
      this.pendingRequestIDs.delete(input.request)
      this.reservedRequestIDs.delete(requestID)
    }
  }

  noteUntrackedRequest(input: {
    readonly request: Request
    readonly requestID?: string
    readonly ownerSessionID: string
    readonly agentID: string | undefined
    readonly modelID: string | undefined
    readonly kind?: RequestKind
  }): void {
    const existing = this.untrackedRequestObjects.get(input.request)
    if (existing) {
      if (existing.expiresAt > Date.now()) return
      this.removeUntrackedMarker(existing)
    }
    const timeoutMs = this.untrackedRequestTimeoutMs()
    const marker: UntrackedRequestMarker = {
      request: input.request,
      requestID: input.requestID,
      ownerSessionID: input.ownerSessionID,
      agentID: input.agentID,
      modelID: input.modelID,
      kind: input.kind ?? "primary",
      expiresAt: Date.now() + timeoutMs,
      timer: undefined,
    }
    this.untrackedRequestObjects.set(input.request, marker)
    this.addMarker(this.untrackedRequests, marker, timeoutMs, (m) => this.removeUntrackedMarker(m))
  }

  noteUntrackedWindow(scopeKey: string): void {
    this.untrackedWindows.set(scopeKey, Date.now() + this.untrackedRequestTimeoutMs())
  }

  completeUntrackedRequest(request: Request): void {
    const marker = this.untrackedRequestObjects.get(request)
    if (!marker) return
    this.removeUntrackedMarker(marker)
  }

  hasRequest(request: Request): boolean {
    return this.requests.has(request) || this.pendingRequestIDs.has(request)
  }

  hasRequestID(requestID: string): boolean {
    return this.requestIDs.has(requestID) || this.reservedRequestIDs.has(requestID)
  }

  skip(request: Request): void {
    this.skipped.add(request)
  }

  attachResponse(
    request: Request,
    response: Response,
    ownerSessionID: string,
    kind: RequestKind = "primary",
  ): Response {
    if (this.skipped.has(request)) {
      this.skipped.delete(request)
      return response
    }

    const requestID = request.headers.get(REQUEST_ID_HEADER)
    const state =
      this.requests.get(request) ?? (requestID ? this.requestIDs.get(requestID) : undefined)
    if (!state) return response
    if (
      state.released ||
      state.responseSeen ||
      state.ownerSessionID !== ownerSessionID ||
      state.kind !== kind
    ) {
      return response
    }
    return this.wrapResponse(response, state)
  }

  attachUntrackedResponse(
    request: Request,
    response: Response,
    ownerSessionID: string,
  ): Response {
    const marker = this.findUntrackedMarker(request, ownerSessionID)
    if (!marker) return response

    let anomalyRecorded = false
    const recordAnomaly = () => {
      if (anomalyRecorded) return
      anomalyRecorded = true
      this.noteResponseAnomalyIdentity({
        ownerSessionID: marker.ownerSessionID,
        agentID: marker.agentID,
        modelID: marker.modelID,
        kind: marker.kind,
      })
      this.removeUntrackedMarker(marker)
    }

    return this.wrapBody(
      response,
      () => this.removeUntrackedMarker(marker),
      () => this.removeUntrackedMarker(marker),
      recordAnomaly,
    )
  }

  cancelPending(
    ownerSessionID: string,
    registrationID?: string,
    kinds?: readonly RequestKind[],
    startedBefore?: number,
    reason?: Error,
  ): void {
    const waiters = this.pending.get(ownerSessionID)
    if (!waiters) return
    for (const waiter of [...waiters]) {
      if (registrationID !== undefined && waiter.registrationID !== registrationID) continue
      if (kinds !== undefined && !kinds.includes(waiter.kind)) continue
      if (startedBefore !== undefined && waiter.startedAt > startedBefore) continue
      waiter.controller.abort(
        reason ?? new RateLimitAdmissionError("The session execution ended before admission"),
      )
    }
  }

  cancelRegistration(registrationID: string): void {
    for (const waiters of this.pending.values()) {
      for (const waiter of [...waiters]) {
        if (waiter.registrationID === registrationID) {
          waiter.controller.abort(new RateLimitAdmissionError("The plugin registration was disposed"))
        }
      }
    }
  }

  releaseFailedAttempt(input: {
    ownerSessionID: string
    agentID: string
    modelID: string
  }): boolean {
    if (this.hasResponseAnomaly(input)) return true
    if (this.hasUntrackedWindow()) return false
    if (this.hasUntrackedFailure(input)) return false

    const matching = [...this.requestIDs.values()].filter(
      (state) =>
        !state.released &&
        canEmitRetryEvent(state.kind) &&
        state.ownerSessionID === input.ownerSessionID &&
        state.agentID === input.agentID &&
        state.modelID === input.modelID,
    )
    if (matching.some((state) => state.responseSeen)) return false
    const candidates = matching.filter((state) => !state.responseSeen)
    if (candidates.length !== 1) return false
    const failed = candidates[0]!
    this.noteResponseAnomaly(failed)
    failed.release()
    return true
  }

  transferRegistration(fromRegistrationID: string, toRegistrationID: string): void {
    for (const waiters of this.pending.values()) {
      for (const waiter of waiters) {
        if (waiter.registrationID === fromRegistrationID) waiter.registrationID = toRegistrationID
      }
    }
    for (const state of this.requestIDs.values()) {
      if (state.registrationID === fromRegistrationID) state.registrationID = toRegistrationID
    }
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    for (const controller of this.acquisitionControllers) {
      controller.abort(new RateLimitAdmissionError("The provider rate-limit coordinator was closed"))
    }
    for (const waiters of this.pending.values()) {
      for (const waiter of [...waiters]) {
        waiter.controller.abort(new RateLimitAdmissionError("The provider rate-limit coordinator was closed"))
      }
    }
    this.rpm?.close()
    this.rpm = undefined
    this.providerLimiter?.close()
    this.providerLimiter = undefined
    for (const limiter of this.sessions.values()) limiter.close()
    this.sessions.clear()
    for (const lease of [...this.requestIDs.values()]) lease.release()
    this.pending.clear()
    this.requestIDs.clear()
    this.reservedRequestIDs.clear()
    this.clearMarkers(this.untrackedRequests)
    this.clearMarkers(this.responseAnomalies)
    this.trackedSessions.clear()
    this.untrackedWindows.clear()
  }

  /** Cancels every timer of a marker store and empties it. */
  private clearMarkers<T extends ExpiringMarker>(store: Map<string, T[]>): void {
    for (const markers of store.values()) {
      for (const marker of markers) {
        if (marker.timer) clearTimeout(marker.timer)
        marker.timer = undefined
      }
    }
    store.clear()
  }

  private createLease(
    input: AcquireInput,
    requestID: string,
    registrationID: string,
    sessionKey: string,
    slot: { release(): void },
    bypassed: boolean,
  ): LeaseState {
    if (this.closed) throw new RateLimitAdmissionError("The provider rate-limit coordinator is closed")
    let state: LeaseState
    state = {
      request: input.request,
      requestID,
      sessionKey,
      ownerSessionID: input.ownerSessionID,
      registrationID,
      kind: input.kind ?? "primary",
      modelID: input.modelID,
      agentID: input.agentID,
      slot,
      bypassed,
      released: false,
      responseSeen: false,
      timedOut: false,
      timer: undefined,
      release: () => this.release(state),
    }
    this.requests.set(input.request, state)
    this.requestIDs.set(requestID, state)

    this.armLeaseTimeout(state)
    return state
  }

  private armLeaseTimeout(state: LeaseState): void {
    if (state.released) return
    if (state.timer) clearTimeout(state.timer)
    const timeout = this.options.unacknowledgedLeaseTimeoutMs ?? DEFAULT_UNACKNOWLEDGED_LEASE_TIMEOUT_MS
    const timer = setTimeout(() => this.timeoutLease(state), timeout)
    ;(timer as ReturnType<typeof setTimeout> & { unref?: () => void }).unref?.()
    state.timer = timer
  }

  private timeoutLease(state: LeaseState): void {
    if (state.released) return
    state.timedOut = true
    this.noteUntrackedRequest({
      request: state.request,
      requestID: state.requestID,
      ownerSessionID: state.ownerSessionID,
      agentID: state.agentID,
      modelID: state.modelID,
      kind: state.kind,
    })
    this.release(state)
  }

  private findUntrackedMarker(
    request: Request,
    ownerSessionID: string,
  ): UntrackedRequestMarker | undefined {
    const direct = this.untrackedRequestObjects.get(request)
    if (direct) {
      if (direct.ownerSessionID !== ownerSessionID) return undefined
      if (direct.expiresAt <= Date.now()) {
        this.removeUntrackedMarker(direct)
        return undefined
      }
      return direct
    }

    const requestID = request.headers.get(REQUEST_ID_HEADER)
    if (!requestID) return undefined
    for (const marker of [...(this.untrackedRequests.get(ownerSessionID) ?? [])]) {
      if (marker.requestID !== requestID) continue
      if (marker.expiresAt <= Date.now()) {
        this.removeUntrackedMarker(marker)
        return undefined
      }
      return marker
    }
    return undefined
  }

  private removeUntrackedMarker(marker: UntrackedRequestMarker): void {
    if (this.untrackedRequestObjects.get(marker.request) === marker) {
      this.untrackedRequestObjects.delete(marker.request)
    }
    this.removeMarker(this.untrackedRequests, marker)
  }

  private removeResponseAnomaly(marker: ResponseAnomalyMarker): void {
    this.removeMarker(this.responseAnomalies, marker)
  }

  /** Drops an expired marker from its session list and clears its timer. */
  private removeMarker<T extends ExpiringMarker>(store: Map<string, T[]>, marker: T): void {
    if (marker.timer) clearTimeout(marker.timer)
    marker.timer = undefined
    const markers = store.get(marker.ownerSessionID)
    if (!markers) return
    const index = markers.indexOf(marker)
    if (index !== -1) markers.splice(index, 1)
    if (markers.length === 0) store.delete(marker.ownerSessionID)
  }

  /**
   * Looks for a live marker that belongs to the same request. Expired markers
   * are dropped along the way.
   */
  private hasMarker<
    T extends ExpiringMarker & {
      readonly agentID: string | undefined
      readonly modelID: string | undefined
    },
  >(
    store: Map<string, T[]>,
    remove: (marker: T) => void,
    input: { ownerSessionID: string; agentID: string; modelID: string },
    accept?: (marker: T) => boolean,
  ): boolean {
    const markers = store.get(input.ownerSessionID)
    if (!markers) return false
    for (const marker of [...markers]) {
      if (marker.expiresAt <= Date.now()) {
        remove(marker)
        continue
      }
      if (accept && !accept(marker)) continue
      if (this.matchesIdentity(marker.agentID, marker.modelID, input)) return true
    }
    return false
  }

  private hasResponseAnomaly(input: {
    ownerSessionID: string
    agentID: string
    modelID: string
  }): boolean {
    return this.hasMarker(this.responseAnomalies, (m) => this.removeResponseAnomaly(m), input)
  }

  private hasUntrackedFailure(input: {
    ownerSessionID: string
    agentID: string
    modelID: string
  }): boolean {
    return this.hasMarker(
      this.untrackedRequests,
      (m) => this.removeUntrackedMarker(m),
      input,
      (m) => canEmitRetryEvent(m.kind),
    )
  }

  private noteResponseAnomaly(state: LeaseState): void {
    if (!canEmitRetryEvent(state.kind)) return
    if ((state.released && !state.timedOut) || this.responseAnomalyStates.has(state)) return
    this.responseAnomalyStates.add(state)
    this.noteResponseAnomalyIdentity({
      ownerSessionID: state.ownerSessionID,
      agentID: state.agentID,
      modelID: state.modelID,
      kind: state.kind,
    })
  }

  private noteResponseAnomalyIdentity(input: {
    ownerSessionID: string
    agentID: string | undefined
    modelID: string | undefined
    kind?: RequestKind
  }): void {
    const kind = input.kind ?? "primary"
    if (!canEmitRetryEvent(kind)) return
    const marker: ResponseAnomalyMarker = {
      ownerSessionID: input.ownerSessionID,
      agentID: input.agentID,
      modelID: input.modelID,
      expiresAt: Date.now() + RESPONSE_ANOMALY_TTL_MS,
      timer: undefined,
    }
    this.addMarker(this.responseAnomalies, marker, RESPONSE_ANOMALY_TTL_MS, (m) =>
      this.removeResponseAnomaly(m),
    )
  }

  /** Stores a marker in a session list and drops it after the timeout. */
  private addMarker<T extends ExpiringMarker>(
    store: Map<string, T[]>,
    marker: T,
    timeoutMs: number,
    remove: (marker: T) => void,
  ): void {
    const markers = store.get(marker.ownerSessionID) ?? []
    markers.push(marker)
    store.set(marker.ownerSessionID, markers)
    const timer = setTimeout(() => remove(marker), timeoutMs)
    ;(timer as ReturnType<typeof setTimeout> & { unref?: () => void }).unref?.()
    marker.timer = timer
  }

  private failResponse(state: LeaseState): void {
    this.noteResponseAnomaly(state)
    state.release()
  }

  private hasUntrackedWindow(): boolean {
    for (const expiresAt of this.untrackedWindows.values()) {
      if (Date.now() < expiresAt) return true
    }
    return false
  }

  private untrackedRequestTimeoutMs(): number {
    return (
      this.options.untrackedRequestTimeoutMs ??
      this.options.unacknowledgedLeaseTimeoutMs ??
      DEFAULT_UNACKNOWLEDGED_LEASE_TIMEOUT_MS
    )
  }

  private matchesIdentity(
    agentID: string | undefined,
    modelID: string | undefined,
    input: { agentID: string; modelID: string },
  ): boolean {
    return (
      (agentID === undefined || agentID === input.agentID) &&
      (modelID === undefined || modelID === input.modelID)
    )
  }

  private addPending(
    ownerSessionID: string,
    registrationID: string,
    kind: RequestKind,
    controller: AbortController,
    startedAt: number,
  ): PendingWaiter {
    if (this.pendingCount >= MAX_PENDING_REQUESTS) {
      throw new RateLimitAdmissionError("The provider rate-limit queue is full")
    }
    let waiters = this.pending.get(ownerSessionID)
    if (!waiters) {
      waiters = new Set<PendingWaiter>()
      this.pending.set(ownerSessionID, waiters)
    }
    const waiter: PendingWaiter = { registrationID, kind, controller, startedAt }
    waiters.add(waiter)
    this.pendingCount++
    return waiter
  }

  private removePending(ownerSessionID: string, controller: AbortController): void {
    const waiters = this.pending.get(ownerSessionID)
    if (!waiters) return
    for (const waiter of waiters) {
      if (waiter.controller === controller) {
        waiters.delete(waiter)
        this.pendingCount--
        break
      }
    }
    if (waiters.size === 0) this.pending.delete(ownerSessionID)
  }

  /**
   * Streams a response body through, calling the handlers when the stream
   * ends, fails, or turns out to be empty.
   */
  private wrapBody(
    response: Response,
    onDone: () => void,
    onEmpty: () => void,
    onFailure: () => void,
    onChunk?: () => void,
  ): Response {
    if (!response.body || response.status === 204 || response.status === 205 || response.status === 304) {
      onEmpty()
      return response
    }

    let reader: ReadableStreamDefaultReader<Uint8Array>
    try {
      reader = response.body.getReader()
    } catch (error) {
      onFailure()
      throw error
    }

    const body = new ReadableStream<Uint8Array>({
      pull: async (controller) => {
        let result: { done: boolean; value?: Uint8Array }
        try {
          result = await reader.read()
        } catch (error) {
          onFailure()
          controller.error(error)
          return
        }
        if (result.done) {
          onDone()
          controller.close()
          return
        }
        if (!result.value) return
        try {
          controller.enqueue(result.value)
        } catch (error) {
          onFailure()
          throw error
        }
        onChunk?.()
      },
      cancel: async (reason) => {
        onFailure()
        await reader.cancel(reason)
      },
    })

    try {
      return new Response(body, {
        status: response.status,
        statusText: response.statusText,
        headers: response.headers,
      })
    } catch (error) {
      onFailure()
      throw error
    }
  }

  private wrapResponse(response: Response, state: LeaseState): Response {
    state.responseSeen = true
    this.armLeaseTimeout(state)

    return this.wrapBody(
      response,
      () => {
        this.completeUntrackedRequest(state.request)
        state.release()
      },
      () => state.release(),
      () => this.failResponse(state),
      () => this.armLeaseTimeout(state),
    )
  }

  private createRPM(limit: number): SlidingWindowLimiter {
    return new SlidingWindowLimiter({
      limit,
      windowMs: this.options.windowMs ?? 60_000,
      clock: this.options.clock ?? systemClock,
    })
  }

  private getRPM(): SlidingWindowLimiter {
    if (!this.rpm) this.rpm = this.createRPM(this.limits.requestsPerMinute || 1)
    return this.rpm
  }

  private bypassConcurrencyKey(input: AcquireInput, resolvedSessionKey: string | undefined): string {
    if (this.concurrencyScope === "provider") return PROVIDER_CONCURRENCY_KEY
    if (resolvedSessionKey !== undefined) return resolvedSessionKey
    return typeof input.sessionKey === "string" ? input.sessionKey : input.ownerSessionID
  }

  private getConcurrencyLimiter(sessionKey: string): ConcurrencyLimiter {
    if (this.closed) throw new RateLimitAdmissionError("The provider rate-limit coordinator is closed")
    const limit = this.limits.maxConcurrent > 0 ? this.limits.maxConcurrent : UNLIMITED_LIMIT
    if (this.concurrencyScope === "provider") {
      if (!this.providerLimiter) {
        this.providerLimiter = new ConcurrencyLimiter(limit)
      }
      return this.providerLimiter
    }

    let limiter = this.sessions.get(sessionKey)
    if (!limiter) {
      limiter = new ConcurrencyLimiter(limit)
      this.sessions.set(sessionKey, limiter)
    }
    return limiter
  }

  private release(state: LeaseState): void {
    if (state.released) return
    state.released = true
    if (state.timer) clearTimeout(state.timer)
    state.timer = undefined
    state.slot.release()
    this.requests.delete(state.request)
    if (this.requestIDs.get(state.requestID) === state) this.requestIDs.delete(state.requestID)
    if (this.concurrencyScope === "root-session") this.removeIdleSession(state.sessionKey)
  }

  private removeIdleSession(sessionKey: string): void {
    const limiter = this.sessions.get(sessionKey)
    if (limiter && limiter.activeCount === 0 && limiter.pending === 0) this.sessions.delete(sessionKey)
  }
}
