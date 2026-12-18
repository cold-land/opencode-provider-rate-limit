import { DEFAULT_QUEUE_TIMEOUT_MS, MAX_QUEUE_TIMEOUT_MS } from "./constants.ts"

export type ConcurrencyScope = "root-session" | "provider"

export interface ProviderRule {
  readonly providerID: string
  readonly enabled: 0 | 1
  readonly requestsPerMinute: number
  readonly maxConcurrent: number
  readonly concurrencyScope: ConcurrencyScope
  readonly includeSubagents: boolean
}

export interface ProviderRateLimitOptions {
  readonly rules: readonly ProviderRule[]
  readonly queueTimeoutMs: number
}

/**
 * A problem found in the configuration file that does not invalidate it. The
 * plugin reports every issue to the user and keeps working with whatever is
 * still usable.
 */
export interface ConfigIssue {
  /** Where the problem was found, for example `rules[2].enabled`. */
  readonly path: string
  /** What is wrong, and what the plugin did about it. */
  readonly message: string
}

export interface ParsedOptions {
  /** The configuration that could be used. */
  readonly options: ProviderRateLimitOptions
  /** Problems that were found along the way. */
  readonly issues: readonly ConfigIssue[]
}

const RULE_FIELDS = [
  "providerID",
  "enabled",
  "requestsPerMinute",
  "maxConcurrent",
  "concurrencyScope",
  "includeSubagents",
] as const

const CONFIG_FIELDS = ["rules", "queueTimeoutMs"] as const

function record(value: unknown, name: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`[opencode.provider-rate-limit] ${name} must be an object`)
  }
  return value as Record<string, unknown>
}

function unknownFields(raw: Record<string, unknown>, known: readonly string[]): string[] {
  return Object.keys(raw).filter((key) => !known.includes(key))
}

/**
 * Reads one field of a rule. An absent field falls back to its default; an
 * invalid one is reported and makes the whole rule unusable.
 */
function field<T>(
  raw: Record<string, unknown>,
  key: string,
  path: string,
  fallback: T,
  ok: (value: unknown) => boolean,
  expected: string,
  issues: ConfigIssue[],
): T | undefined {
  const value = raw[key]
  if (value === undefined) return fallback
  if (ok(value)) return value as T
  issues.push({
    path: `${path}.${key}`,
    message: `must be ${expected}, so this rule was ignored`,
  })
  return undefined
}

function isNonNegativeInteger(value: unknown): boolean {
  return Number.isSafeInteger(value) && (value as number) >= 0
}

function isConcurrencyScope(value: unknown): boolean {
  return value === "root-session" || value === "provider"
}

type RuleOutcome = {
  readonly rule: ProviderRule | undefined
  readonly issues: readonly ConfigIssue[]
}

/**
 * Reads one provider rule. A rule with a problem is dropped on its own; the
 * other rules in the file are unaffected.
 */
function parseRule(value: unknown, index: number): RuleOutcome {
  const path = `rules[${index}]`
  const issues: ConfigIssue[] = []

  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return {
      rule: undefined,
      issues: [{ path, message: "must be an object, so this rule was ignored" }],
    }
  }

  const raw = value as Record<string, unknown>

  const unknown = unknownFields(raw, RULE_FIELDS)
  if (unknown.length > 0) {
    issues.push({
      path,
      message: `ignoring unknown field(s): ${unknown.join(", ")}`,
    })
  }

  const providerID = raw.providerID
  if (typeof providerID !== "string" || providerID.trim() === "") {
    issues.push({
      path: `${path}.providerID`,
      message: "must be a non-empty string, so this rule was ignored",
    })
    return { rule: undefined, issues }
  }

  const enabled = field<0 | 1>(raw, "enabled", path, 1, (v) => v === 0 || v === 1, "0 or 1", issues)
  if (enabled === undefined) return { rule: undefined, issues }

  const requestsPerMinute = field(raw, "requestsPerMinute", path, 0, isNonNegativeInteger, "a non-negative integer", issues)
  if (requestsPerMinute === undefined) return { rule: undefined, issues }

  const maxConcurrent = field(raw, "maxConcurrent", path, 0, isNonNegativeInteger, "a non-negative integer", issues)
  if (maxConcurrent === undefined) return { rule: undefined, issues }

  const concurrencyScope = field<ConcurrencyScope>(raw, "concurrencyScope", path, "provider", isConcurrencyScope, '"root-session" or "provider"', issues)
  if (concurrencyScope === undefined) return { rule: undefined, issues }

  const includeSubagents = field(raw, "includeSubagents", path, true, (v) => typeof v === "boolean", "a boolean", issues)
  if (includeSubagents === undefined) return { rule: undefined, issues }

  return {
    rule: {
      providerID: providerID.trim(),
      enabled,
      requestsPerMinute,
      maxConcurrent,
      concurrencyScope,
      includeSubagents,
    },
    issues,
  }
}

/**
 * Reads a configuration object.
 *
 * Only a broken shape makes the whole file unusable: a configuration that is
 * not an object, or a `rules` field that is not an array. Everything else --
 * a rule with a bad value, a duplicate provider, an unknown field -- is
 * reported as an issue and leaves the rest of the configuration in place.
 *
 * @throws when the configuration cannot be read at all.
 */
export function parseOptions(raw: unknown): ParsedOptions {
  const input = record(raw, "config")
  const issues: ConfigIssue[] = []

  const unknown = unknownFields(input, CONFIG_FIELDS)
  if (unknown.length > 0) {
    issues.push({
      path: "config",
      message: `ignoring unknown field(s): ${unknown.join(", ")}`,
    })
  }

  const rulesRaw = input.rules === undefined ? [] : input.rules
  if (!Array.isArray(rulesRaw)) {
    throw new Error("[opencode.provider-rate-limit] rules must be an array")
  }

  const providers = new Set<string>()
  const rules: ProviderRule[] = []
  rulesRaw.forEach((value, index) => {
    const outcome = parseRule(value, index)
    issues.push(...outcome.issues)
    const rule = outcome.rule
    if (!rule) return
    if (providers.has(rule.providerID)) {
      issues.push({
        path: `rules[${index}].providerID`,
        message: `duplicate providerID "${rule.providerID}", so this rule was ignored`,
      })
      return
    }
    providers.add(rule.providerID)
    rules.push(rule)
  })

  let queueTimeoutMs = DEFAULT_QUEUE_TIMEOUT_MS
  const rawTimeout = input.queueTimeoutMs
  if (rawTimeout !== undefined) {
    if (!Number.isSafeInteger(rawTimeout) || (rawTimeout as number) < 1) {
      issues.push({
        path: "queueTimeoutMs",
        message: `must be a positive integer, using ${DEFAULT_QUEUE_TIMEOUT_MS} instead`,
      })
    } else if ((rawTimeout as number) > MAX_QUEUE_TIMEOUT_MS) {
      issues.push({
        path: "queueTimeoutMs",
        message: `must not exceed ${MAX_QUEUE_TIMEOUT_MS}, using ${DEFAULT_QUEUE_TIMEOUT_MS} instead`,
      })
    } else {
      queueTimeoutMs = rawTimeout as number
    }
  }

  return { options: { rules, queueTimeoutMs }, issues }
}
