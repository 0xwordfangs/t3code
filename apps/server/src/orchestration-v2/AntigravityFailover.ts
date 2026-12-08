import {
  ANTIGRAVITY_DEFAULT_MODEL,
  isProviderAvailable,
  resolveProjectProviderInstanceEnabled,
  type ModelSelection,
  type ProjectId,
  type ProviderInstanceId,
  type ProviderOptionSelection,
  type ServerProvider,
  type ServerProviderModel,
  type ServerProviderUsageWindow,
  type ServerSettings,
} from "@t3tools/contracts";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { causeErrorTag } from "@t3tools/shared/observability";
import {
  antigravityActiveMatchingWindows,
  antigravityModelQuotaBreakdown,
  antigravityModelQuotaFamily,
  antigravityModelUsedPercent,
  exhaustedUsageWindow,
  isAntigravityWeeklyWindow,
} from "@t3tools/shared/usageLimits";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../serverSettings.ts";

const DEFAULT_ANTIGRAVITY_QUOTA_COOLDOWN_MS = 5 * 60 * 1_000;
const ANTIGRAVITY_COOLDOWN_EARLY_CLEAR_GRACE_MS = 60 * 1_000;
const ANTIGRAVITY_SESSION_WINDOW_MAX_MS = 5 * 60 * 60 * 1_000;
const ANTIGRAVITY_RESET_CLOCK_TOLERANCE_MS = 60 * 1_000;
const ANTIGRAVITY_WARM_ACP_CYCLE_RACE_TOLERANCE_MS = 5 * 60 * 1_000;
const MAX_ANTIGRAVITY_QUOTA_COOLDOWN_MS = 7 * 24 * 60 * 60 * 1_000;
const ANTIGRAVITY_WEEKLY_HEADROOM_THRESHOLD = 90;
const ANTIGRAVITY_RESERVATION_TTL_MS = 30_000;
const ANTIGRAVITY_COOLDOWNS_FILENAME = "antigravity-quota-cooldowns.json";
const FAILOVER_COMPATIBLE_AUTH_TYPE = "oauth-personal";

export interface AntigravityQuotaCooldownEntry {
  readonly untilMs: number;
  readonly recordedAtMs: number;
  readonly initialRecordedAtMs?: number;
  readonly accountEmail?: string;
}

const PersistedAntigravityCooldownEntrySchema = Schema.Struct({
  untilMs: Schema.Finite,
  recordedAtMs: Schema.Finite,
  initialRecordedAtMs: Schema.optional(Schema.Finite),
  accountEmail: Schema.optional(Schema.String),
});

const PersistedAntigravityCooldownsSchema = Schema.Struct({
  version: Schema.Literal(1),
  entries: Schema.Record(Schema.String, PersistedAntigravityCooldownEntrySchema),
});

const PersistedAntigravityCooldownsJson = Schema.fromJsonString(
  PersistedAntigravityCooldownsSchema,
);

const decodePersistedAntigravityCooldowns = Schema.decodeUnknownEffect(
  PersistedAntigravityCooldownsJson,
);

const encodePersistedAntigravityCooldowns = Schema.encodeEffect(PersistedAntigravityCooldownsJson);

export interface AntigravityFailoverDecision {
  readonly fromInstanceId: ProviderInstanceId;
  readonly toInstanceId: ProviderInstanceId;
  readonly fromDisplayName: string;
  readonly toDisplayName: string;
  readonly candidate: ServerProvider;
  readonly modelSelection: ModelSelection;
  readonly releaseReservation?: Effect.Effect<void>;
}

export interface AntigravityFailoverShape {
  readonly isAntigravityInstance: (instanceId: ProviderInstanceId) => Effect.Effect<boolean>;
  readonly preflightSelection: (input: {
    readonly projectId: ProjectId;
    readonly selection: ModelSelection;
    readonly providers?: ReadonlyArray<ServerProvider>;
    readonly settings?: ServerSettings;
    readonly orchestrationCapableInstanceIds?: ReadonlySet<ProviderInstanceId>;
  }) => Effect.Effect<AntigravityFailoverDecision | null>;
  readonly nextFailoverSelection: (input: {
    readonly projectId: ProjectId;
    readonly selection: ModelSelection;
    readonly triedInstanceIds: ReadonlySet<ProviderInstanceId>;
    readonly providers?: ReadonlyArray<ServerProvider>;
    readonly settings?: ServerSettings;
    readonly orchestrationCapableInstanceIds?: ReadonlySet<ProviderInstanceId>;
    readonly inspect?: boolean;
  }) => Effect.Effect<AntigravityFailoverDecision | null>;
  readonly recordQuotaExhausted: (input: {
    readonly instanceId: ProviderInstanceId;
    readonly model: string;
    readonly resetAt?: string | null;
  }) => Effect.Effect<void>;
  readonly getDisplayName: (instanceId: ProviderInstanceId) => Effect.Effect<string>;
}

const noopFailover: AntigravityFailoverShape = {
  isAntigravityInstance: () => Effect.succeed(false),
  preflightSelection: () => Effect.succeed(null),
  nextFailoverSelection: () => Effect.succeed(null),
  recordQuotaExhausted: () => Effect.void,
  getDisplayName: (instanceId) => Effect.succeed(instanceId),
};

export class AntigravityFailover extends Context.Reference<AntigravityFailoverShape>(
  "t3/orchestration-v2/AntigravityFailover",
  { defaultValue: () => noopFailover },
) {}

export function antigravityCooldownKey(instanceId: ProviderInstanceId, model: string): string {
  return `${instanceId}\0${antigravityModelQuotaFamily(model) ?? "*"}`;
}

function normalizeAccountEmail(email: string | undefined): string | undefined {
  const normalized = email?.trim().toLowerCase();
  return normalized && normalized.length > 0 ? normalized : undefined;
}

function parseAntigravityCooldownKey(
  key: string,
): { readonly instanceId: ProviderInstanceId; readonly quotaFamily: string } | undefined {
  const separatorIndex = key.indexOf("\0");
  if (separatorIndex <= 0) return undefined;
  return {
    instanceId: key.slice(0, separatorIndex) as ProviderInstanceId,
    quotaFamily: key.slice(separatorIndex + 1),
  };
}

function representativeModelForQuotaFamily(quotaFamily: string): string {
  switch (quotaFamily) {
    case "gemini-argon":
      return "gemini-4-argon";
    case "gemini-carbon":
      return "gemini-4-carbon";
    case "gemini":
      return "gemini-4-neon";
    case "claude":
      return "claude-opus-5-5";
    case "gpt":
      return "gpt-5";
    default:
      return ANTIGRAVITY_DEFAULT_MODEL;
  }
}

function hasWeeklyWindowResetSinceCooldown(input: {
  readonly window: ServerProviderUsageWindow;
  readonly entry: AntigravityQuotaCooldownEntry;
  readonly initialRecordedAtMs: number;
  readonly maxPlausibleResetMs: number;
  readonly isWeeklyCooldown: boolean;
}): boolean {
  const { window, entry, initialRecordedAtMs, maxPlausibleResetMs, isWeeklyCooldown } = input;
  const resetsAtMs = window.resetsAt ? Date.parse(window.resetsAt) : Number.NaN;
  if (!Number.isFinite(resetsAtMs)) return false;
  // Reject synthetic far-future sentinels (e.g. 2099-01-01) so they cannot look like a fresh weekly cycle.
  if (resetsAtMs > maxPlausibleResetMs) {
    return false;
  }
  // Require the reported reset time to strictly advance past the recorded cooldown target.
  if (resetsAtMs <= entry.untilMs + ANTIGRAVITY_RESET_CLOCK_TOLERANCE_MS) {
    return false;
  }
  if (window.windowDurationMins === undefined || window.windowDurationMins <= 0) {
    return false;
  }
  const cycleStartMs = resetsAtMs - window.windowDurationMins * 60_000;
  return isWeeklyCooldown
    ? cycleStartMs >= initialRecordedAtMs - ANTIGRAVITY_WARM_ACP_CYCLE_RACE_TOLERANCE_MS
    : cycleStartMs > initialRecordedAtMs + ANTIGRAVITY_RESET_CLOCK_TOLERANCE_MS;
}

function hasAntigravityQuotaResetSinceCooldown(input: {
  readonly provider: ServerProvider;
  readonly model: string;
  readonly entry: AntigravityQuotaCooldownEntry;
  readonly checkedAtMs: number;
  readonly nowMs: number;
}): boolean {
  const { provider, model, entry, checkedAtMs, nowMs } = input;
  const evalAtMs = Math.min(checkedAtMs, nowMs);
  if (antigravityModelUsedPercent(provider, evalAtMs, model) === 0) {
    return true;
  }
  const initialRecordedAtMs = entry.initialRecordedAtMs ?? entry.recordedAtMs;
  const origDurationMs = entry.untilMs - initialRecordedAtMs;
  if (
    !Number.isFinite(origDurationMs) ||
    origDurationMs <= DEFAULT_ANTIGRAVITY_QUOTA_COOLDOWN_MS ||
    origDurationMs >= MAX_ANTIGRAVITY_QUOTA_COOLDOWN_MS
  ) {
    return false;
  }
  const activeMatching = antigravityActiveMatchingWindows(provider, evalAtMs, model);
  const activeWeekly = activeMatching.filter(isAntigravityWeeklyWindow);
  if (activeWeekly.length === 0) {
    return false;
  }
  const maxPlausibleResetMs =
    evalAtMs + MAX_ANTIGRAVITY_QUOTA_COOLDOWN_MS + ANTIGRAVITY_RESET_CLOCK_TOLERANCE_MS;
  const isWeeklyCooldown =
    origDurationMs > ANTIGRAVITY_SESSION_WINDOW_MAX_MS + ANTIGRAVITY_RESET_CLOCK_TOLERANCE_MS;
  const activeSession = activeMatching.filter((window) => !isAntigravityWeeklyWindow(window));
  const noSessionAnchoredToCooldown = activeSession.every((window) => {
    if ((window.usedPercent ?? 0) === 0) return true;
    if (!window.resetsAt) return false;
    const resetsAtMs = Date.parse(window.resetsAt);
    if (!Number.isFinite(resetsAtMs) || resetsAtMs > maxPlausibleResetMs) {
      return false;
    }
    if (Math.abs(resetsAtMs - entry.untilMs) <= ANTIGRAVITY_RESET_CLOCK_TOLERANCE_MS) {
      return false;
    }
    return isWeeklyCooldown || resetsAtMs > entry.untilMs + ANTIGRAVITY_RESET_CLOCK_TOLERANCE_MS;
  });
  if (!noSessionAnchoredToCooldown) return false;
  return activeWeekly.every((window) =>
    hasWeeklyWindowResetSinceCooldown({
      window,
      entry,
      initialRecordedAtMs,
      maxPlausibleResetMs,
      isWeeklyCooldown,
    }),
  );
}

function isAntigravityCooldownActive(input: {
  readonly provider: ServerProvider;
  readonly model: string;
  readonly entry: AntigravityQuotaCooldownEntry | undefined;
  readonly nowMs: number;
}): boolean {
  const { provider, model, entry, nowMs } = input;
  if (entry === undefined || entry.untilMs <= nowMs) return false;
  if (provider.auth.status === "unauthenticated") return false;
  const currentEmail = normalizeAccountEmail(provider.auth.email);
  const entryEmail = normalizeAccountEmail(entry.accountEmail);
  if (currentEmail !== undefined && entryEmail !== undefined && currentEmail !== entryEmail) {
    return false;
  }
  const limits = provider.usageLimits;
  if (limits !== undefined && !limits.unavailable) {
    const checkedAtMs = Date.parse(limits.checkedAt);
    // Require both a grace window (so the immediate refresh triggered by `recordQuotaExhausted`
    // cannot cancel its own cooldown on a stale/burst summary) and proof that quota has reset
    // since the cooldown was recorded.
    if (
      Number.isFinite(checkedAtMs) &&
      checkedAtMs >= entry.recordedAtMs + ANTIGRAVITY_COOLDOWN_EARLY_CLEAR_GRACE_MS &&
      checkedAtMs <= nowMs + ANTIGRAVITY_RESET_CLOCK_TOLERANCE_MS &&
      exhaustedUsageWindow(provider, checkedAtMs, model) === undefined &&
      exhaustedUsageWindow(provider, nowMs, model) === undefined &&
      hasAntigravityQuotaResetSinceCooldown({
        provider,
        model,
        entry,
        checkedAtMs,
        nowMs,
      })
    ) {
      return false;
    }
  }
  return true;
}

function advertisedAntigravityModel(
  provider: ServerProvider,
  model: string,
): ServerProviderModel | undefined {
  return (
    provider.models.find((candidate) => candidate.slug === model) ??
    provider.models.find((candidate) =>
      candidate.aliases?.some((alias) => alias.toLowerCase() === model.toLowerCase()),
    )
  );
}

/**
 * Normalizes model options for the target Antigravity instance so small catalog differences
 * across accounts (such as `thought_level: "xhigh"` vs `"high"`) do not fail a failover turn.
 */
export function normalizeAntigravityOptionsForCandidate(
  options: ReadonlyArray<ProviderOptionSelection> | undefined,
  candidate: ServerProvider,
  model: string,
): ReadonlyArray<ProviderOptionSelection> | undefined {
  if (options === undefined) return undefined;
  const advertised = advertisedAntigravityModel(candidate, model);
  const descriptors = advertised?.capabilities?.optionDescriptors;
  if (descriptors === undefined) return options;
  const normalized: Array<ProviderOptionSelection> = [];
  for (const option of options) {
    const descriptor = descriptors.find((entry) => entry.id === option.id);
    if (descriptor === undefined) continue;
    if (descriptor.type === "boolean") {
      if (typeof option.value === "boolean") normalized.push(option);
      continue;
    }
    if (descriptor.options.some((choice) => choice.id === option.value)) {
      normalized.push(option);
      continue;
    }
    if (
      (descriptor.role === "reasoning" || option.id === "thought_level") &&
      option.value === "xhigh" &&
      descriptor.options.some((choice) => choice.id === "high")
    ) {
      normalized.push({ id: option.id, value: "high" });
    }
  }
  return normalized.length === 0 ? undefined : normalized;
}

function providerLabel(provider: ServerProvider | undefined, fallbackId: ProviderInstanceId) {
  const name = provider?.displayName?.trim();
  return name && name.length > 0 ? name : fallbackId;
}

function supportsRequestedModel(provider: ServerProvider, model: string): boolean {
  if (provider.models.length === 0 || model === ANTIGRAVITY_DEFAULT_MODEL) return true;
  return advertisedAntigravityModel(provider, model) !== undefined;
}

function configuredAntigravityAuthMethod(
  settings: ServerSettings,
  instanceId: ProviderInstanceId,
): unknown {
  const instance = Object.hasOwn(settings.providerInstances, instanceId)
    ? settings.providerInstances[instanceId]
    : undefined;
  const config = instance?.config;
  if (config === null || typeof config !== "object" || Array.isArray(config)) {
    return undefined;
  }
  return Object.hasOwn(config, "authMethod")
    ? (config as { readonly authMethod?: unknown }).authMethod
    : undefined;
}

// Failover is restricted to personal Google OAuth accounts so enterprise tenants
// and metered API/Vertex billing instances are never crossed automatically.
function isPersonalOAuthAntigravityInstance(
  provider: ServerProvider,
  settings: ServerSettings,
): boolean {
  if (provider.driver !== "antigravity") return false;
  if (provider.auth.type !== FAILOVER_COMPATIBLE_AUTH_TYPE) return false;
  const configuredMethod = configuredAntigravityAuthMethod(settings, provider.instanceId);
  if (configuredMethod !== undefined && configuredMethod !== FAILOVER_COMPATIBLE_AUTH_TYPE) {
    return false;
  }
  if (provider.usageLimits?.unavailable?.reason === "unsupported") return false;
  return true;
}

function isEligibleAntigravityCandidate(input: {
  readonly candidate: ServerProvider;
  readonly model: string;
  readonly projectId: ProjectId;
  readonly settings: ServerSettings;
  readonly nowMs: number;
  readonly excludedInstanceIds: ReadonlySet<ProviderInstanceId>;
  readonly orchestrationCapableInstanceIds?: ReadonlySet<ProviderInstanceId>;
  readonly cooldowns?: ReadonlyMap<string, AntigravityQuotaCooldownEntry>;
}): boolean {
  const { candidate, model, projectId, settings, nowMs } = input;
  if (!isPersonalOAuthAntigravityInstance(candidate, settings)) return false;
  if (input.excludedInstanceIds.has(candidate.instanceId)) return false;
  if (
    input.orchestrationCapableInstanceIds !== undefined &&
    !input.orchestrationCapableInstanceIds.has(candidate.instanceId)
  ) {
    return false;
  }
  if (!candidate.enabled || !candidate.installed || !isProviderAvailable(candidate)) return false;
  if (candidate.status === "error" || candidate.status === "disabled") return false;
  if (candidate.auth.status === "unauthenticated") return false;
  if (
    candidate.auth.verificationRequired === true ||
    candidate.auth.verificationUrl !== undefined
  ) {
    return false;
  }
  if (!resolveProjectProviderInstanceEnabled(settings, projectId, candidate.instanceId)) {
    return false;
  }
  if (!supportsRequestedModel(candidate, model)) return false;
  if (exhaustedUsageWindow(candidate, nowMs, model) !== undefined) return false;
  const cooldownEntry = input.cooldowns?.get(antigravityCooldownKey(candidate.instanceId, model));
  if (isAntigravityCooldownActive({ provider: candidate, model, entry: cooldownEntry, nowMs })) {
    return false;
  }
  return true;
}

interface CandidateRank {
  readonly tier: number;
  readonly weeklyBand: number;
  readonly sessionUsedPercent: number;
  readonly sessionSubTier: number;
  readonly weeklyUsedPercent: number;
  readonly weeklySubTier: number;
}

function candidateRank(candidate: ServerProvider, nowMs: number, model: string): CandidateRank {
  const breakdown = antigravityModelQuotaBreakdown(candidate, nowMs, model);
  if (breakdown !== null) {
    const weeklyUsedPercent = breakdown.weeklyUsedPercent ?? 0;
    const weeklyBand = weeklyUsedPercent >= ANTIGRAVITY_WEEKLY_HEADROOM_THRESHOLD ? 1 : 0;
    const sessionUsedPercent = breakdown.sessionUsedPercent ?? breakdown.weeklyUsedPercent ?? 0;
    const sessionSubTier =
      breakdown.sessionExpiredOnly ||
      (breakdown.sessionUsedPercent === null && breakdown.weeklyExpiredOnly)
        ? 1
        : 0;
    const weeklySubTier = breakdown.weeklyExpiredOnly ? 1 : 0;
    return {
      tier: candidate.auth.status === "authenticated" ? 0 : 2,
      weeklyBand,
      sessionUsedPercent,
      sessionSubTier,
      weeklyUsedPercent,
      weeklySubTier,
    };
  }
  // Idle >1h accounts with no preserved windows report `probeFailed` due to an expired access token
  // while their refresh token is still valid; keep them eligible right after known-quota accounts.
  return {
    tier: candidate.auth.status === "authenticated" ? 1 : 2,
    weeklyBand: 0,
    sessionUsedPercent: 0,
    sessionSubTier: 0,
    weeklyUsedPercent: 0,
    weeklySubTier: 0,
  };
}

function isCurrentAntigravitySelectionExhausted(input: {
  readonly current: ServerProvider;
  readonly model: string;
  readonly nowMs: number;
  readonly cooldowns?: ReadonlyMap<string, AntigravityQuotaCooldownEntry>;
}): boolean {
  return (
    exhaustedUsageWindow(input.current, input.nowMs, input.model) !== undefined ||
    isAntigravityCooldownActive({
      provider: input.current,
      model: input.model,
      entry: input.cooldowns?.get(antigravityCooldownKey(input.current.instanceId, input.model)),
      nowMs: input.nowMs,
    })
  );
}

export function selectAntigravityFailoverCandidate(input: {
  readonly mode: "preflight" | "failover";
  readonly projectId: ProjectId;
  readonly selection: ModelSelection;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly settings: ServerSettings;
  readonly nowMs: number;
  readonly triedInstanceIds?: ReadonlySet<ProviderInstanceId>;
  readonly orchestrationCapableInstanceIds?: ReadonlySet<ProviderInstanceId>;
  readonly cooldowns?: ReadonlyMap<string, AntigravityQuotaCooldownEntry>;
  readonly activeLoadByInstance?: ReadonlyMap<ProviderInstanceId, number>;
  readonly lastUsedAtByInstance?: ReadonlyMap<ProviderInstanceId, number>;
}): AntigravityFailoverDecision | null {
  const current = input.providers.find(
    (provider) => provider.instanceId === input.selection.instanceId,
  );
  if (current === undefined || !isPersonalOAuthAntigravityInstance(current, input.settings)) {
    return null;
  }

  if (input.mode === "preflight") {
    const currentExhausted = isCurrentAntigravitySelectionExhausted({
      current,
      model: input.selection.model,
      nowMs: input.nowMs,
      ...(input.cooldowns === undefined ? {} : { cooldowns: input.cooldowns }),
    });
    if (!currentExhausted) return null;
  }

  const excludedInstanceIds = new Set<ProviderInstanceId>(input.triedInstanceIds ?? []);
  excludedInstanceIds.add(input.selection.instanceId);

  const candidates = input.providers
    .filter((candidate) =>
      isEligibleAntigravityCandidate({
        candidate,
        model: input.selection.model,
        projectId: input.projectId,
        settings: input.settings,
        nowMs: input.nowMs,
        excludedInstanceIds,
        ...(input.orchestrationCapableInstanceIds === undefined
          ? {}
          : { orchestrationCapableInstanceIds: input.orchestrationCapableInstanceIds }),
        ...(input.cooldowns === undefined ? {} : { cooldowns: input.cooldowns }),
      }),
    )
    .map((candidate) => ({
      candidate,
      rank: candidateRank(candidate, input.nowMs, input.selection.model),
    }))
    .toSorted(
      (left, right) =>
        left.rank.tier - right.rank.tier ||
        left.rank.weeklyBand - right.rank.weeklyBand ||
        left.rank.sessionUsedPercent - right.rank.sessionUsedPercent ||
        left.rank.sessionSubTier - right.rank.sessionSubTier ||
        left.rank.weeklyUsedPercent - right.rank.weeklyUsedPercent ||
        left.rank.weeklySubTier - right.rank.weeklySubTier ||
        (input.activeLoadByInstance?.get(left.candidate.instanceId) ?? 0) -
          (input.activeLoadByInstance?.get(right.candidate.instanceId) ?? 0) ||
        (input.lastUsedAtByInstance?.get(left.candidate.instanceId) ?? 0) -
          (input.lastUsedAtByInstance?.get(right.candidate.instanceId) ?? 0) ||
        left.candidate.instanceId.localeCompare(right.candidate.instanceId),
    );

  const chosen = candidates[0]?.candidate;
  if (chosen === undefined) return null;

  const normalizedOptions = normalizeAntigravityOptionsForCandidate(
    input.selection.options,
    chosen,
    input.selection.model,
  );
  const modelSelection: ModelSelection = {
    instanceId: chosen.instanceId,
    model: input.selection.model,
    ...(normalizedOptions === undefined ? {} : { options: normalizedOptions }),
  };
  return {
    fromInstanceId: current.instanceId,
    toInstanceId: chosen.instanceId,
    fromDisplayName: providerLabel(current, current.instanceId),
    toDisplayName: providerLabel(chosen, chosen.instanceId),
    candidate: chosen,
    modelSelection,
  };
}

interface InFlightReservation {
  readonly instanceId: ProviderInstanceId;
  readonly expiresAtMs: number;
}

interface SelectionTrackingState {
  readonly nextReservationId: number;
  readonly reservations: ReadonlyMap<number, InFlightReservation>;
  readonly lastUsedAt: ReadonlyMap<ProviderInstanceId, number>;
}

export const layer = Layer.effect(
  AntigravityFailover,
  Effect.gen(function* () {
    const providerRegistry = yield* ProviderRegistry.ProviderRegistry;
    const serverSettings = yield* ServerSettingsService.ServerSettingsService;
    const scope = yield* Effect.scope;
    const serverConfigOpt = yield* Effect.serviceOption(ServerConfig.ServerConfig);
    const fsOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
    const pathOpt = yield* Effect.serviceOption(Path.Path);
    const platform = yield* HostProcess.Platform;
    const sqlOpt = yield* Effect.serviceOption(SqlClient.SqlClient);

    const persistence =
      Option.isSome(serverConfigOpt) && Option.isSome(fsOpt) && Option.isSome(pathOpt)
        ? {
            filePath: pathOpt.value.join(
              serverConfigOpt.value.stateDir,
              ANTIGRAVITY_COOLDOWNS_FILENAME,
            ),
            fs: fsOpt.value,
            path: pathOpt.value,
            platform,
          }
        : undefined;

    const initialCooldowns = new Map<string, AntigravityQuotaCooldownEntry>();
    if (persistence !== undefined) {
      const startupNowMs = yield* Clock.currentTimeMillis;
      const exists = yield* persistence.fs
        .exists(persistence.filePath)
        .pipe(Effect.orElseSucceed(() => false));
      if (exists) {
        const raw = yield* persistence.fs.readFileString(persistence.filePath).pipe(
          Effect.matchCauseEffect({
            onFailure: (cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.interrupt
                : Effect.logWarning("Failed to read Antigravity quota cooldowns, ignoring", {
                    path: persistence.filePath,
                    errorTag: causeErrorTag(cause),
                  }).pipe(Effect.as(undefined)),
            onSuccess: Effect.succeed,
          }),
        );
        if (raw !== undefined) {
          const decoded = yield* decodePersistedAntigravityCooldowns(raw.trim()).pipe(
            Effect.matchCauseEffect({
              onFailure: (cause) =>
                Cause.hasInterruptsOnly(cause)
                  ? Effect.interrupt
                  : Effect.logWarning("Failed to parse Antigravity quota cooldowns, ignoring", {
                      path: persistence.filePath,
                      errorTag: causeErrorTag(cause),
                    }).pipe(Effect.as(undefined)),
              onSuccess: Effect.succeed,
            }),
          );
          if (decoded !== undefined) {
            for (const [key, entry] of Object.entries(decoded.entries)) {
              if (
                entry.untilMs > 0 &&
                entry.recordedAtMs >= 0 &&
                entry.untilMs >= entry.recordedAtMs &&
                entry.untilMs > startupNowMs
              ) {
                const accountEmail = normalizeAccountEmail(entry.accountEmail);
                const initialRecordedAtMs =
                  entry.initialRecordedAtMs !== undefined &&
                  entry.initialRecordedAtMs >= 0 &&
                  entry.initialRecordedAtMs <= entry.recordedAtMs
                    ? entry.initialRecordedAtMs
                    : undefined;
                initialCooldowns.set(key, {
                  untilMs: entry.untilMs,
                  recordedAtMs: entry.recordedAtMs,
                  ...(initialRecordedAtMs === undefined ? {} : { initialRecordedAtMs }),
                  ...(accountEmail === undefined ? {} : { accountEmail }),
                });
              }
            }
          }
        }
      }
    }

    const initialLastUsedAt = new Map<ProviderInstanceId, number>();
    if (Option.isSome(sqlOpt)) {
      const sql = sqlOpt.value;
      const rows = yield* sql<{
        readonly instanceId: string | null;
        readonly lastUpdatedAt: string | null;
      }>`
        SELECT provider_instance_id AS "instanceId", MAX(updated_at) AS "lastUpdatedAt"
        FROM orchestration_v2_projection_provider_sessions
        WHERE driver = 'antigravity' AND provider_instance_id IS NOT NULL
        GROUP BY provider_instance_id
      `.pipe(
        NodeSqliteClient.readOnly,
        Effect.orElseSucceed(
          () =>
            [] as ReadonlyArray<{
              readonly instanceId: string | null;
              readonly lastUpdatedAt: string | null;
            }>,
        ),
      );
      for (const row of rows) {
        if (!row.instanceId || !row.lastUpdatedAt) continue;
        const parsed = Date.parse(row.lastUpdatedAt);
        if (Number.isFinite(parsed) && parsed > 0) {
          initialLastUsedAt.set(row.instanceId as ProviderInstanceId, parsed);
        }
      }
    }

    const cooldownsRef =
      yield* Ref.make<ReadonlyMap<string, AntigravityQuotaCooldownEntry>>(initialCooldowns);
    const persistSemaphore = yield* Semaphore.make(1);
    const selectionStateRef = yield* Ref.make<SelectionTrackingState>({
      nextReservationId: 1,
      reservations: new Map(),
      lastUsedAt: initialLastUsedAt,
    });

    const persistCooldowns = Effect.fn("AntigravityFailover.persistCooldowns")(function* () {
      if (persistence === undefined) return;
      yield* persistSemaphore.withPermits(1)(
        Effect.gen(function* () {
          const current = yield* Ref.get(cooldownsRef);
          const entries: Record<string, AntigravityQuotaCooldownEntry> = Object.create(null);
          for (const [key, entry] of current) {
            entries[key] = entry;
          }
          const encoded = yield* encodePersistedAntigravityCooldowns({ version: 1, entries });
          yield* writeFileStringAtomically({
            filePath: persistence.filePath,
            contents: `${encoded}\n`,
          }).pipe(
            Effect.provideService(FileSystem.FileSystem, persistence.fs),
            Effect.provideService(Path.Path, persistence.path),
            Effect.provideService(HostProcess.Platform, persistence.platform),
          );
        }).pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.interrupt
              : Effect.logWarning("Failed to persist Antigravity quota cooldowns", {
                  path: persistence.filePath,
                  errorTag: causeErrorTag(cause),
                }),
          ),
        ),
      );
    });

    const sweepStaleCooldowns = Effect.fn("AntigravityFailover.sweepStaleCooldowns")(function* (
      providers: ReadonlyArray<ServerProvider>,
      requestedModel: string | undefined,
      nowMs: number,
    ) {
      const providerById = new Map(providers.map((provider) => [provider.instanceId, provider]));
      const { cooldowns, changed } = yield* Ref.modify(
        cooldownsRef,
        (
          current,
        ): readonly [
          {
            readonly cooldowns: ReadonlyMap<string, AntigravityQuotaCooldownEntry>;
            readonly changed: boolean;
          },
          ReadonlyMap<string, AntigravityQuotaCooldownEntry>,
        ] => {
          if (current.size === 0) {
            return [{ cooldowns: current, changed: false } as const, current];
          }
          let mutated = false;
          const next = new Map<string, AntigravityQuotaCooldownEntry>();
          for (const [key, entry] of current) {
            if (entry.untilMs <= nowMs) {
              mutated = true;
              continue;
            }
            const parsed = parseAntigravityCooldownKey(key);
            const provider = parsed === undefined ? undefined : providerById.get(parsed.instanceId);
            if (provider !== undefined) {
              if (provider.auth.status === "unauthenticated") {
                mutated = true;
                continue;
              }
              const currentEmail = normalizeAccountEmail(provider.auth.email);
              const entryEmail = normalizeAccountEmail(entry.accountEmail);
              if (
                currentEmail !== undefined &&
                entryEmail !== undefined &&
                currentEmail !== entryEmail
              ) {
                mutated = true;
                continue;
              }
              if (
                requestedModel !== undefined &&
                key === antigravityCooldownKey(provider.instanceId, requestedModel)
              ) {
                if (
                  !isAntigravityCooldownActive({
                    provider,
                    model: requestedModel,
                    entry,
                    nowMs,
                  })
                ) {
                  mutated = true;
                  continue;
                }
              } else if (
                parsed !== undefined &&
                !provider.usageLimits?.windows.some(
                  (window) => window.modelIds !== undefined || window.providerIds !== undefined,
                )
              ) {
                const repModel = representativeModelForQuotaFamily(parsed.quotaFamily);
                if (
                  !isAntigravityCooldownActive({
                    provider,
                    model: repModel,
                    entry,
                    nowMs,
                  })
                ) {
                  mutated = true;
                  continue;
                }
              }
            }
            next.set(key, entry);
          }
          if (!mutated) {
            return [{ cooldowns: current, changed: false } as const, current];
          }
          return [{ cooldowns: next, changed: true } as const, next];
        },
      );
      if (changed) {
        yield* persistCooldowns();
      }
      return cooldowns;
    });

    if (initialCooldowns.size > 0) {
      const bootProviders = yield* providerRegistry.getProviders;
      const bootNowMs = yield* Clock.currentTimeMillis;
      yield* sweepStaleCooldowns(bootProviders, undefined, bootNowMs);
    }

    const readActiveLoadByInstance = Effect.fn("AntigravityFailover.readActiveLoadByInstance")(
      function* () {
        const counts = new Map<ProviderInstanceId, number>();
        if (Option.isNone(sqlOpt)) return counts;
        const sql = sqlOpt.value;
        const rows = yield* sql<{
          readonly instanceId: string | null;
          readonly activeCount: number;
        }>`
          SELECT COALESCE(provider_instance_id, provider) AS "instanceId", COUNT(*) AS "activeCount"
          FROM orchestration_v2_projection_runs
          WHERE status IN ('preparing', 'starting', 'running', 'waiting')
          GROUP BY COALESCE(provider_instance_id, provider)
        `.pipe(
          NodeSqliteClient.readOnly,
          Effect.orElseSucceed(
            () =>
              [] as ReadonlyArray<{
                readonly instanceId: string | null;
                readonly activeCount: number;
              }>,
          ),
        );
        for (const row of rows) {
          if (!row.instanceId) continue;
          const count = Number(row.activeCount);
          if (Number.isFinite(count) && count > 0) {
            counts.set(row.instanceId as ProviderInstanceId, count);
          }
        }
        return counts;
      },
    );

    const readInputs = Effect.fn("AntigravityFailover.readInputs")(function* (input: {
      readonly providers?: ReadonlyArray<ServerProvider>;
      readonly settings?: ServerSettings;
      readonly model: string;
      readonly inspect: boolean;
    }) {
      const { providers, settings, nowMs } = yield* Effect.all({
        providers:
          input.providers !== undefined
            ? Effect.succeed(input.providers)
            : providerRegistry.getProviders,
        settings:
          input.settings !== undefined
            ? Effect.succeed(input.settings)
            : serverSettings.getSettings.pipe(Effect.orDie),
        nowMs: Clock.currentTimeMillis,
      });
      const cooldowns = input.inspect
        ? yield* Ref.get(cooldownsRef)
        : yield* sweepStaleCooldowns(providers, input.model, nowMs);
      return { providers, settings, cooldowns, nowMs };
    });

    const selectAndReserve = Effect.fn("AntigravityFailover.selectAndReserve")(function* (input: {
      readonly mode: "preflight" | "failover";
      readonly projectId: ProjectId;
      readonly selection: ModelSelection;
      readonly providers: ReadonlyArray<ServerProvider>;
      readonly settings: ServerSettings;
      readonly nowMs: number;
      readonly triedInstanceIds?: ReadonlySet<ProviderInstanceId>;
      readonly orchestrationCapableInstanceIds?: ReadonlySet<ProviderInstanceId>;
      readonly cooldowns: ReadonlyMap<string, AntigravityQuotaCooldownEntry>;
    }) {
      const dbLoadByInstance = yield* readActiveLoadByInstance();
      const selected = yield* Ref.modify(selectionStateRef, (state) => {
        const prunedReservations = new Map<number, InFlightReservation>();
        const activeLoadByInstance = new Map<ProviderInstanceId, number>(dbLoadByInstance);
        for (const [id, reservation] of state.reservations) {
          if (reservation.expiresAtMs <= input.nowMs) continue;
          prunedReservations.set(id, reservation);
          activeLoadByInstance.set(
            reservation.instanceId,
            (activeLoadByInstance.get(reservation.instanceId) ?? 0) + 1,
          );
        }
        const decision = selectAntigravityFailoverCandidate({
          ...input,
          activeLoadByInstance,
          lastUsedAtByInstance: state.lastUsedAt,
        });
        if (decision === null) {
          return [
            null,
            prunedReservations.size === state.reservations.size
              ? state
              : { ...state, reservations: prunedReservations },
          ] as const;
        }
        const reservationId = state.nextReservationId;
        const nextReservations = new Map(prunedReservations);
        nextReservations.set(reservationId, {
          instanceId: decision.toInstanceId,
          expiresAtMs: input.nowMs + ANTIGRAVITY_RESERVATION_TTL_MS,
        });
        let highestStamp = 0;
        for (const stamp of state.lastUsedAt.values()) {
          if (stamp > highestStamp) highestStamp = stamp;
        }
        const nextLastUsedAt = new Map(state.lastUsedAt);
        nextLastUsedAt.set(decision.toInstanceId, Math.max(input.nowMs, highestStamp + 1));
        return [
          { decision, reservationId } as const,
          {
            nextReservationId: reservationId + 1,
            reservations: nextReservations,
            lastUsedAt: nextLastUsedAt,
          },
        ] as const;
      });
      if (selected === null) return null;
      const { decision, reservationId } = selected;
      const releaseReservation = Ref.update(selectionStateRef, (state) => {
        if (!state.reservations.has(reservationId)) return state;
        const nextReservations = new Map(state.reservations);
        nextReservations.delete(reservationId);
        return { ...state, reservations: nextReservations };
      });
      return { ...decision, releaseReservation };
    });

    return {
      isAntigravityInstance: Effect.fn("AntigravityFailover.isAntigravityInstance")(
        function* (instanceId) {
          const providers = yield* providerRegistry.getProviders;
          return (
            providers.find((provider) => provider.instanceId === instanceId)?.driver ===
            "antigravity"
          );
        },
      ),
      preflightSelection: Effect.fn("AntigravityFailover.preflightSelection")(function* (input) {
        const { providers, settings, cooldowns, nowMs } = yield* readInputs({
          ...(input.providers === undefined ? {} : { providers: input.providers }),
          ...(input.settings === undefined ? {} : { settings: input.settings }),
          model: input.selection.model,
          inspect: false,
        });
        const current = providers.find(
          (provider) => provider.instanceId === input.selection.instanceId,
        );
        if (
          current === undefined ||
          !isPersonalOAuthAntigravityInstance(current, settings) ||
          !resolveProjectProviderInstanceEnabled(settings, input.projectId, current.instanceId) ||
          !isCurrentAntigravitySelectionExhausted({
            current,
            model: input.selection.model,
            nowMs,
            cooldowns,
          })
        ) {
          return null;
        }
        return yield* selectAndReserve({
          mode: "preflight",
          projectId: input.projectId,
          selection: input.selection,
          providers,
          settings,
          nowMs,
          cooldowns,
          ...(input.orchestrationCapableInstanceIds === undefined
            ? {}
            : { orchestrationCapableInstanceIds: input.orchestrationCapableInstanceIds }),
        });
      }),
      nextFailoverSelection: Effect.fn("AntigravityFailover.nextFailoverSelection")(
        function* (input) {
          const inspect = input.inspect === true;
          const { providers, settings, cooldowns, nowMs } = yield* readInputs({
            ...(input.providers === undefined ? {} : { providers: input.providers }),
            ...(input.settings === undefined ? {} : { settings: input.settings }),
            model: input.selection.model,
            inspect,
          });
          if (inspect) {
            return selectAntigravityFailoverCandidate({
              mode: "failover",
              projectId: input.projectId,
              selection: input.selection,
              providers,
              settings,
              nowMs,
              triedInstanceIds: input.triedInstanceIds,
              cooldowns,
              ...(input.orchestrationCapableInstanceIds === undefined
                ? {}
                : { orchestrationCapableInstanceIds: input.orchestrationCapableInstanceIds }),
            });
          }
          const current = providers.find(
            (provider) => provider.instanceId === input.selection.instanceId,
          );
          if (current === undefined || !isPersonalOAuthAntigravityInstance(current, settings)) {
            return null;
          }
          return yield* selectAndReserve({
            mode: "failover",
            projectId: input.projectId,
            selection: input.selection,
            providers,
            settings,
            nowMs,
            triedInstanceIds: input.triedInstanceIds,
            cooldowns,
            ...(input.orchestrationCapableInstanceIds === undefined
              ? {}
              : { orchestrationCapableInstanceIds: input.orchestrationCapableInstanceIds }),
          });
        },
      ),
      recordQuotaExhausted: Effect.fn("AntigravityFailover.recordQuotaExhausted")(
        function* (input) {
          const nowMs = yield* Clock.currentTimeMillis;
          const [providers, settings] = yield* Effect.all([
            providerRegistry.getProviders,
            serverSettings.getSettings.pipe(Effect.orDie),
          ]);
          const current = providers.find((provider) => provider.instanceId === input.instanceId);
          if (current === undefined || !isPersonalOAuthAntigravityInstance(current, settings)) {
            return;
          }
          const accountEmail = normalizeAccountEmail(current.auth.email);
          const parsedReset = input.resetAt ? Date.parse(input.resetAt) : Number.NaN;
          const untilMs =
            Number.isFinite(parsedReset) && parsedReset > nowMs
              ? Math.min(parsedReset, nowMs + MAX_ANTIGRAVITY_QUOTA_COOLDOWN_MS)
              : nowMs + DEFAULT_ANTIGRAVITY_QUOTA_COOLDOWN_MS;
          const key = antigravityCooldownKey(input.instanceId, input.model);
          const entry: AntigravityQuotaCooldownEntry = {
            untilMs,
            recordedAtMs: nowMs,
            ...(accountEmail === undefined ? {} : { accountEmail }),
          };
          yield* Ref.update(cooldownsRef, (currentCooldowns) => {
            const next = new Map<string, AntigravityQuotaCooldownEntry>();
            for (const [existingKey, existingEntry] of currentCooldowns) {
              if (existingEntry.untilMs > nowMs) {
                next.set(existingKey, existingEntry);
              }
            }
            const existing = next.get(key);
            const existingActive =
              existing !== undefined &&
              isAntigravityCooldownActive({
                provider: current,
                model: input.model,
                entry: existing,
                nowMs,
              });
            const sameAccount =
              existing !== undefined &&
              (existing.accountEmail === undefined ||
                accountEmail === undefined ||
                existing.accountEmail === accountEmail);
            next.set(
              key,
              existing !== undefined && existingActive && sameAccount && existing.untilMs >= untilMs
                ? {
                    ...existing,
                    recordedAtMs: Math.max(existing.recordedAtMs, nowMs),
                    initialRecordedAtMs: existing.initialRecordedAtMs ?? existing.recordedAtMs,
                    ...(accountEmail === undefined ? {} : { accountEmail }),
                  }
                : entry,
            );
            return next;
          });
          yield* persistCooldowns();
          yield* providerRegistry
            .refreshInstance(input.instanceId)
            .pipe(Effect.ignoreCause({ log: false }), Effect.forkIn(scope));
        },
      ),
      getDisplayName: Effect.fn("AntigravityFailover.getDisplayName")(function* (instanceId) {
        const providers = yield* providerRegistry.getProviders;
        return providerLabel(
          providers.find((provider) => provider.instanceId === instanceId),
          instanceId,
        );
      }),
    };
  }),
);
