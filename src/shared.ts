import {
  RateLimitCoordinator,
  type CoordinatorLimits,
  type CoordinatorRegistration,
} from "./coordinator.ts"
import type { ConcurrencyScope } from "./options.ts"
import { REGISTRATION_GRACE_MS } from "./constants.ts"

export interface SharedRegistrationInput {
  readonly providerID: string
  readonly scopeKey: string
  readonly limits: CoordinatorLimits
  readonly includeSubagents: boolean
  readonly concurrencyScope: ConcurrencyScope
  readonly enabled: boolean
}

export interface SharedRegistration extends CoordinatorRegistration {
  readonly coordinator: RateLimitCoordinator
  readonly includeSubagents: boolean
  readonly concurrencyScope: ConcurrencyScope
  readonly groupingAdjusted: boolean
  readonly scopeAdjusted: boolean
  readonly requestedLimits: CoordinatorLimits
  readonly limitConflict: boolean
  readonly enabledConflict: boolean
  readonly enabled: boolean
  commit(): void
  dispose(): void
}

interface RegistrationRecord {
  readonly id: string
  readonly scopeKey: string
  readonly limits: CoordinatorLimits
  readonly requestedIncludeSubagents: boolean
  readonly requestedConcurrencyScope: ConcurrencyScope
  includeSubagents: boolean
  concurrencyScope: ConcurrencyScope
  readonly enabled: boolean
  committed: boolean
  superseded: boolean
  groupingAdjusted: boolean
  scopeAdjusted: boolean
  limitConflict: boolean
  enabledConflict: boolean
}

interface RetiredRegistration {
  readonly id: string
  readonly scopeKey: string
  readonly limits: CoordinatorLimits
  readonly enabled: boolean
  readonly superseded: boolean
  readonly timer: ReturnType<typeof setTimeout>
}

function minimumLimits(
  left: CoordinatorLimits | undefined,
  right: CoordinatorLimits | undefined,
): CoordinatorLimits | undefined {
  if (!left) return right ? { ...right } : undefined
  if (!right) return { ...left }
  return {
    requestsPerMinute: stricterLimit(left.requestsPerMinute, right.requestsPerMinute),
    maxConcurrent: stricterLimit(left.maxConcurrent, right.maxConcurrent),
  }
}

function stricterLimit(left: number, right: number): number {
  if (left === 0) return right
  if (right === 0) return left
  return Math.min(left, right)
}

function limitsDiffer(left: CoordinatorLimits, right: CoordinatorLimits): boolean {
  return (
    left.requestsPerMinute !== right.requestsPerMinute ||
    left.maxConcurrent !== right.maxConcurrent
  )
}

class SharedRegistry {
  private readonly coordinators = new Map<string, RateLimitCoordinator>()
  private readonly registrations = new Map<string, Map<string, RegistrationRecord>>()
  private readonly retired = new Map<string, Map<string, RetiredRegistration[]>>()
  private readonly providerFloorLimits = new Map<string, CoordinatorLimits>()
  private readonly providerGrouping = new Map<string, boolean>()
  private readonly providerScope = new Map<string, ConcurrencyScope>()
  private nextRegistrationID = 0

  register(input: SharedRegistrationInput, graceMs = REGISTRATION_GRACE_MS): SharedRegistration {
    const establishedGrouping = this.providerGrouping.get(input.providerID)
    const effectiveGrouping = establishedGrouping ?? input.includeSubagents
    const groupingAdjusted =
      establishedGrouping !== undefined && establishedGrouping !== input.includeSubagents

    const establishedScope = this.providerScope.get(input.providerID)
    const effectiveScope = establishedScope ?? input.concurrencyScope
    const scopeAdjusted =
      establishedScope !== undefined && establishedScope !== input.concurrencyScope

    let coordinator = this.coordinators.get(input.providerID)
    if (!coordinator) {
      coordinator = new RateLimitCoordinator(
        { requestsPerMinute: 0, maxConcurrent: 0 },
        { concurrencyScope: effectiveScope },
      )
      coordinator.setEnabled(false)
      this.coordinators.set(input.providerID, coordinator)
    } else {
      const replacingSameScope =
        [...(this.registrations.get(input.providerID)?.values() ?? [])].some(
          (registration) => registration.scopeKey === input.scopeKey,
        ) || (this.retired.get(input.providerID)?.get(input.scopeKey)?.length ?? 0) > 0
      if (replacingSameScope) coordinator.noteUntrackedWindow(input.scopeKey)
    }

    const id = `${input.providerID}:${++this.nextRegistrationID}`
    let providerRegistrations = this.registrations.get(input.providerID)
    if (!providerRegistrations) {
      providerRegistrations = new Map<string, RegistrationRecord>()
      this.registrations.set(input.providerID, providerRegistrations)
    }
    const record: RegistrationRecord = {
      id,
      scopeKey: input.scopeKey,
      limits: { ...input.limits },
      requestedIncludeSubagents: input.includeSubagents,
      requestedConcurrencyScope: input.concurrencyScope,
      includeSubagents: effectiveGrouping,
      concurrencyScope: effectiveScope,
      enabled: input.enabled,
      committed: false,
      superseded: false,
      groupingAdjusted,
      scopeAdjusted,
      limitConflict: false,
      enabledConflict: false,
    }
    providerRegistrations.set(id, record)

    let disposed = false
    return {
      id,
      coordinator,
      get includeSubagents() {
        return record.includeSubagents
      },
      get groupingAdjusted() {
        return record.groupingAdjusted
      },
      get concurrencyScope() {
        return record.concurrencyScope
      },
      get scopeAdjusted() {
        return record.scopeAdjusted
      },
      requestedLimits: { ...record.limits },
      get limitConflict() {
        return record.limitConflict
      },
      get enabledConflict() {
        return record.enabledConflict
      },
      get enabled() {
        return coordinator!.isEnabled
      },
      get active() {
        return !disposed
      },
      commit: () => {
        if (disposed) return
        record.committed = true

        for (const retired of this.takeRetired(input.providerID, input.scopeKey)) {
          clearTimeout(retired.timer)
          coordinator!.transferRegistration(retired.id, id)
        }

        // A newer registration at the same location replaces its predecessor.
        // The predecessor may still be alive and disposing later, so it must
        // stop steering the shared switch as soon as this one commits.
        for (const other of this.registrations.get(input.providerID)?.values() ?? []) {
          if (other.id === id) continue
          if (other.scopeKey !== input.scopeKey) continue
          if (!other.committed) continue
          other.superseded = true
        }

        if (record.enabled) {
          const previousFloor = this.providerFloorLimits.get(input.providerID)
          record.limitConflict =
            previousFloor !== undefined && limitsDiffer(record.limits, previousFloor)
          this.providerFloorLimits.set(
            input.providerID,
            minimumLimits(previousFloor, record.limits) ?? {
              ...record.limits,
            },
          )
        }

        record.enabledConflict = this.hasEnabledConflict(input.providerID, record)

        let establishedGrouping = this.providerGrouping.get(input.providerID)
        if (establishedGrouping === undefined) {
          establishedGrouping = record.includeSubagents
          this.providerGrouping.set(input.providerID, establishedGrouping)
        }
        record.includeSubagents = establishedGrouping
        record.groupingAdjusted = record.requestedIncludeSubagents !== establishedGrouping
        for (const other of this.registrations.get(input.providerID)?.values() ?? []) {
          if (other.id === id) continue
          other.includeSubagents = establishedGrouping
          other.groupingAdjusted = other.requestedIncludeSubagents !== establishedGrouping
        }

        const establishedScope = this.providerScope.get(input.providerID)
        const desiredScope = establishedScope ?? record.concurrencyScope
        if (coordinator!.scope !== desiredScope) {
          try {
            coordinator!.setConcurrencyScope(desiredScope)
          } catch {
          }
        }
        const actualScope = coordinator!.scope
        if (establishedScope === undefined) {
          this.providerScope.set(input.providerID, actualScope)
        }
        const processScope = this.providerScope.get(input.providerID) ?? actualScope
        record.concurrencyScope = actualScope
        record.scopeAdjusted = record.requestedConcurrencyScope !== actualScope
        for (const other of this.registrations.get(input.providerID)?.values() ?? []) {
          if (other.id === id) continue
          other.concurrencyScope = processScope
          other.scopeAdjusted = other.requestedConcurrencyScope !== processScope
        }
        this.applyLimits(input.providerID, coordinator!)
        this.applyEnabled(input.providerID, coordinator!)
      },
      dispose: () => {
        if (disposed) return
        disposed = true
        const current = this.registrations.get(input.providerID)
        current?.delete(id)
        if (current?.size === 0) this.registrations.delete(input.providerID)

        if (!record.committed) {
          coordinator!.cancelRegistration(id)
          this.applyLimits(input.providerID, coordinator!)
          this.applyEnabled(input.providerID, coordinator!)
          return
        }

        const timer = setTimeout(() => {
          coordinator!.cancelRegistration(id)
          this.removeRetired(input.providerID, input.scopeKey, id)
          this.applyLimits(input.providerID, coordinator!)
          this.applyEnabled(input.providerID, coordinator!)
        }, graceMs)
        ;(timer as ReturnType<typeof setTimeout> & { unref?: () => void }).unref?.()
        this.addRetired(input.providerID, {
          id,
          scopeKey: input.scopeKey,
          limits: { ...record.limits },
          enabled: record.enabled,
          superseded: this.hasLiveReplacement(input.providerID, record.scopeKey),
          timer,
        })
        this.applyLimits(input.providerID, coordinator!)
        this.applyEnabled(input.providerID, coordinator!)
      },
    }
  }

  /** True when another location asked for the opposite `enabled` value. */
  private hasEnabledConflict(providerID: string, current: RegistrationRecord): boolean {
    for (const registration of this.registrations.get(providerID)?.values() ?? []) {
      if (!registration.committed) continue
      if (registration.scopeKey === current.scopeKey) continue
      if (registration.enabled !== current.enabled) return true
    }
    for (const registrations of this.retired.get(providerID)?.values() ?? []) {
      for (const registration of registrations) {
        if (registration.scopeKey === current.scopeKey) continue
        if (registration.enabled !== current.enabled) return true
      }
    }
    return false
  }

  private applyLimits(providerID: string, coordinator: RateLimitCoordinator): void {
    let effective = this.providerFloorLimits.get(providerID)
    for (const registration of this.registrations.get(providerID)?.values() ?? []) {
      if (!registration.committed || !registration.enabled) continue
      effective = minimumLimits(effective, registration.limits)
    }
    for (const registrations of this.retired.get(providerID)?.values() ?? []) {
      for (const registration of registrations) {
        if (!registration.enabled) continue
        effective = minimumLimits(effective, registration.limits)
      }
    }
    if (effective) coordinator.setLimits(effective)
  }

  private applyEnabled(providerID: string, coordinator: RateLimitCoordinator): void {
    const committed = [...(this.registrations.get(providerID)?.values() ?? [])].filter(
      (registration) => registration.committed && !registration.superseded,
    )
    const retired = [...(this.retired.get(providerID)?.values() ?? [])]
      .flat()
      .filter((registration) => !registration.superseded)
    if (committed.length === 0 && retired.length === 0) {
      coordinator.setEnabled(false)
      return
    }
    coordinator.setEnabled(
      [...committed, ...retired].some((registration) => registration.enabled),
    )
  }

  private hasLiveReplacement(providerID: string, scopeKey: string): boolean {
    for (const registration of this.registrations.get(providerID)?.values() ?? []) {
      if (registration.scopeKey !== scopeKey) continue
      if (!registration.committed) continue
      if (registration.superseded) continue
      return true
    }
    return false
  }

  private addRetired(providerID: string, registration: RetiredRegistration): void {
    let providerRetired = this.retired.get(providerID)
    if (!providerRetired) {
      providerRetired = new Map<string, RetiredRegistration[]>()
      this.retired.set(providerID, providerRetired)
    }
    const registrations = providerRetired.get(registration.scopeKey) ?? []
    registrations.push(registration)
    providerRetired.set(registration.scopeKey, registrations)
  }

  private takeRetired(providerID: string, scopeKey: string): RetiredRegistration[] {
    const providerRetired = this.retired.get(providerID)
    const registrations = providerRetired?.get(scopeKey) ?? []
    providerRetired?.delete(scopeKey)
    if (providerRetired?.size === 0) this.retired.delete(providerID)
    return registrations
  }

  private removeRetired(providerID: string, scopeKey: string, registrationID: string): void {
    const providerRetired = this.retired.get(providerID)
    const registrations = providerRetired?.get(scopeKey)
    if (!registrations) return
    const index = registrations.findIndex((registration) => registration.id === registrationID)
    if (index !== -1) registrations.splice(index, 1)
    if (registrations.length === 0) providerRetired?.delete(scopeKey)
    if (providerRetired?.size === 0) this.retired.delete(providerID)
  }
}

const GLOBAL_KEY = Symbol.for("opencode.provider-rate-limit.shared-registry.v1")
const globalScope = globalThis as typeof globalThis & Record<symbol, SharedRegistry | undefined>

function sharedRegistry(): SharedRegistry {
  const existing = globalScope[GLOBAL_KEY]
  if (existing) return existing
  const created = new SharedRegistry()
  globalScope[GLOBAL_KEY] = created
  return created
}

export function registerSharedCoordinator(
  input: SharedRegistrationInput,
  graceMs = REGISTRATION_GRACE_MS,
): SharedRegistration {
  return sharedRegistry().register(input, graceMs)
}
