/** Centralized constants for the provider rate-limit plugin. */
export const MAX_PENDING_REQUESTS = 10_000

export const REQUEST_ID_HEADER = "x-opencode-provider-rate-limit-id"

export const ADMISSION_ERROR_MARKER = "OPENCODE_PROVIDER_RATE_LIMIT_ADMISSION_ERROR"

export const PROVIDER_CONCURRENCY_KEY = "__provider__"

export const UNLIMITED_LIMIT = Number.MAX_SAFE_INTEGER

export const DEFAULT_UNACKNOWLEDGED_LEASE_TIMEOUT_MS = 10 * 60_000

export const RESPONSE_ANOMALY_TTL_MS = 5 * 60_000

export const REGISTRATION_GRACE_MS = 5 * 60_000

/** Default and maximum queue deadline in milliseconds. */
export const DEFAULT_QUEUE_TIMEOUT_MS = 240_000

export const MAX_QUEUE_TIMEOUT_MS = DEFAULT_QUEUE_TIMEOUT_MS

export const MAX_SESSION_CACHE_ENTRIES = 10_000

export const SESSION_LOOKUP_RETRY_MS = 100

export const MAX_SESSION_LOOKUP_RETRY_MS = 1_000

export const RULE_DISABLED_ERROR_CODE = "OPENCODE_PROVIDER_RATE_LIMIT_RULE_DISABLED"

/** File name of the user-editable configuration, inside the OpenCode config directory. */
export const CONFIG_FILENAME = "opencode-provider-rate-limit.json"

/** File name of the plugin's own log, next to the configuration file. */
export const LOG_FILENAME = "opencode-provider-rate-limit.log"

/** The plugin log is rotated once it grows past this size. */
export const MAX_LOG_BYTES = 1024 * 1024

/** Directory OpenCode keeps its global configuration in, under the XDG config root. */
export const OPENCODE_APP_DIR = "opencode"
