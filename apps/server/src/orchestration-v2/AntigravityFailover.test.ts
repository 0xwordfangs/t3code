import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  GoogleAccountVerificationUrl,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
  type OrchestrationV2DomainEvent,
  type ServerProvider,
  type ServerSettings,
} from "@t3tools/contracts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { createModelCapabilities } from "@t3tools/shared/model";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ServerSettingsService from "../serverSettings.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import * as AntigravityFailover from "./AntigravityFailover.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ThreadLaunchService from "./ThreadLaunchService.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import { AcpProviderCapabilitiesV2 } from "@t3tools/provider-acp/server/adapter";

const ANTIGRAVITY_DRIVER = ProviderDriverKind.make("antigravity");
const NOW = Date.parse("2026-11-21T12:00:00.000Z");
const FUTURE_RESET = "2099-01-01T00:00:00.000Z";
const PROJECT_ID = ProjectId.make("project:antigravity-failover");

const antigravityCapabilities = {
  ...AcpProviderCapabilitiesV2,
  sessions: {
    ...AcpProviderCapabilitiesV2.sessions,
    supportsModelSwitchInSession: true,
    supportsRuntimeModeSwitchInSession: true,
  },
  tools: {
    ...AcpProviderCapabilitiesV2.tools,
    supportsMcpTools: true,
  },
  subagents: {
    ...AcpProviderCapabilitiesV2.subagents,
    supportsSubagents: true,
  },
} as const;

function makeAntigravityModel(
  slug: string,
  thoughtLevels: ReadonlyArray<string> = ["low", "medium", "high"],
  optionId = "thought_level",
): ServerProvider["models"][number] {
  return {
    slug,
    name: slug,
    isCustom: false,
    capabilities: createModelCapabilities({
      optionDescriptors: [
        {
          id: optionId,
          label: "Thought level",
          type: "select",
          role: "reasoning",
          options: thoughtLevels.map((id) => ({ id, label: id })),
        },
      ],
    }),
  };
}

function makeAntigravityProvider(
  id: string,
  overrides: Partial<ServerProvider> = {},
): ServerProvider {
  return {
    instanceId: ProviderInstanceId.make(id),
    driver: ANTIGRAVITY_DRIVER,
    displayName: id,
    enabled: true,
    installed: true,
    version: "1.5.0",
    status: "ready",
    auth: { status: "authenticated", type: "oauth-personal", email: `${id}@example.com` },
    checkedAt: "2026-11-21T11:55:00.000Z",
    supportedRuntimeModes: ["approval-required", "auto-accept-edits", "full-access"],
    models: [
      makeAntigravityModel("gemini-4-neon", ["low", "medium", "high", "xhigh"]),
      makeAntigravityModel("gemini-4-argon", ["low", "medium", "high"]),
      makeAntigravityModel("claude-opus-5-5", ["low", "medium", "high"]),
    ],
    slashCommands: [],
    skills: [],
    ...overrides,
  };
}

function makeLimits(
  windows: ReadonlyArray<{
    readonly id: string;
    readonly usedPercent: number;
    readonly resetsAt?: string;
    readonly windowDurationMins?: number;
  }>,
  checkedAt = "2026-11-21T11:55:00.000Z",
): NonNullable<ServerProvider["usageLimits"]> {
  return {
    checkedAt,
    windows: windows.map((window) => ({
      id: window.id,
      kind: window.id.includes("weekly") ? "weekly" : "session",
      label: window.id,
      usedPercent: window.usedPercent,
      resetsAt: window.resetsAt ?? FUTURE_RESET,
      ...(window.windowDurationMins === undefined
        ? {}
        : { windowDurationMins: window.windowDurationMins }),
    })),
  };
}

function settingsForProviders(
  providers: ReadonlyArray<ServerProvider>,
  overrides: Partial<ServerSettings> = {},
): ServerSettings {
  const providerInstances: Record<
    string,
    { readonly driver: ProviderDriverKind; readonly enabled: boolean }
  > = {};
  for (const provider of providers) {
    providerInstances[provider.instanceId] = {
      driver: provider.driver,
      enabled: provider.enabled,
    };
  }
  return {
    ...DEFAULT_SERVER_SETTINGS,
    ...overrides,
    providerInstances: {
      ...providerInstances,
      ...overrides.providerInstances,
    },
  };
}

describe("selectAntigravityFailoverCandidate", () => {
  it("picks the account with the lowest usedPercent across 15 accounts and keeps probeFailed idle accounts eligible", () => {
    const accounts: Array<ServerProvider> = [
      makeAntigravityProvider("antigravity", {
        usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 100 }]),
      }),
      makeAntigravityProvider("antigravity_2", {
        usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 85 }]),
      }),
      makeAntigravityProvider("antigravity_3", {
        usageLimits: {
          checkedAt: "2026-11-21T11:55:00.000Z",
          windows: [],
          unavailable: {
            reason: "probeFailed",
            message: "Antigravity's saved sign-in has expired.",
          },
        },
      }),
      makeAntigravityProvider("antigravity_4", {
        usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 100 }]),
      }),
      ...Array.from({ length: 11 }, (_, idx) => {
        const n = idx + 5;
        return makeAntigravityProvider(`antigravity_${n}`, {
          usageLimits: makeLimits([
            { id: "3p-5h", usedPercent: n === 12 ? 15 : 40 + idx },
            { id: "gemini-5h", usedPercent: 100 },
          ]),
        });
      }),
    ];

    const best = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "preflight",
      projectId: PROJECT_ID,
      selection: {
        instanceId: ProviderInstanceId.make("antigravity"),
        model: "claude-opus-5-5",
      },
      providers: accounts,
      settings: settingsForProviders(accounts),
      nowMs: NOW,
    });
    assert.equal(best?.toInstanceId, ProviderInstanceId.make("antigravity_12"));

    // When all confirmed-quota accounts are exhausted, the idle >1h probeFailed account is chosen.
    const allConfirmedExhausted = accounts.map((account) =>
      account.instanceId === ProviderInstanceId.make("antigravity_3")
        ? account
        : { ...account, usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 100 }]) },
    );
    const idleFallback = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "preflight",
      projectId: PROJECT_ID,
      selection: {
        instanceId: ProviderInstanceId.make("antigravity"),
        model: "claude-opus-5-5",
      },
      providers: allConfirmedExhausted,
      settings: settingsForProviders(allConfirmedExhausted),
      nowMs: NOW,
    });
    assert.equal(idleFallback?.toInstanceId, ProviderInstanceId.make("antigravity_3"));
  });

  it("respects global disable, per-project disable, unauthenticated status, and model family isolation", () => {
    const providers = [
      makeAntigravityProvider("antigravity", {
        usageLimits: makeLimits([
          { id: "gemini-argon-wtu-weekly", usedPercent: 100 },
          { id: "gemini-5h", usedPercent: 20 },
        ]),
      }),
      makeAntigravityProvider("antigravity_disabled", { enabled: false }),
      makeAntigravityProvider("antigravity_project_disabled", {
        usageLimits: makeLimits([{ id: "gemini-argon-wtu-weekly", usedPercent: 0 }]),
      }),
      makeAntigravityProvider("antigravity_unauth", {
        auth: { status: "unauthenticated" },
      }),
      makeAntigravityProvider("antigravity_ok", {
        usageLimits: makeLimits([{ id: "gemini-argon-wtu-weekly", usedPercent: 10 }]),
      }),
    ];
    const settings: ServerSettings = settingsForProviders(providers, {
      projectSettingsOverrides: {
        [PROJECT_ID]: {
          providerInstances: {
            [ProviderInstanceId.make("antigravity_project_disabled")]: { enabled: false },
          },
        },
      },
    });

    // gemini-4-neon uses the default gemini bucket (20% used), so preflight stays on antigravity.
    const neonDecision = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "preflight",
      projectId: PROJECT_ID,
      selection: {
        instanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-4-neon",
      },
      providers,
      settings,
      nowMs: NOW,
    });
    assert.isNull(neonDecision);

    // gemini-4-argon uses gemini-argon (100% used), so preflight skips disabled/unauth accounts and picks antigravity_ok.
    const argonDecision = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "preflight",
      projectId: PROJECT_ID,
      selection: {
        instanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-4-argon",
        options: [{ id: "thought_level", value: "xhigh" }],
      },
      providers,
      settings,
      nowMs: NOW,
    });
    assert.equal(argonDecision?.toInstanceId, ProviderInstanceId.make("antigravity_ok"));
    // xhigh is downgraded to high because antigravity_ok's gemini-4-argon only advertises low/medium/high.
    assert.deepEqual(argonDecision?.modelSelection.options, [
      { id: "thought_level", value: "high" },
    ]);

    // Also normalizes ACP-native `thinking_level` options identified by `role: "reasoning"`.
    const thinkingLevelTarget = makeAntigravityProvider("antigravity_acp_opt", {
      models: [makeAntigravityModel("gemini-4-argon", ["low", "medium", "high"], "thinking_level")],
      usageLimits: makeLimits([{ id: "gemini-argon-wtu-weekly", usedPercent: 5 }]),
    });
    const acpNormalized = AntigravityFailover.normalizeAntigravityOptionsForCandidate(
      [{ id: "thinking_level", value: "xhigh" }],
      thinkingLevelTarget,
      "gemini-4-argon",
    );
    assert.deepEqual(acpNormalized, [{ id: "thinking_level", value: "high" }]);
  });

  it("tracks runtime cooldown per model family without immediate refresh self-cancellation", () => {
    const providerA = makeAntigravityProvider("antigravity");
    const providerB = makeAntigravityProvider("antigravity_2");
    const cooldowns = new Map([
      [
        AntigravityFailover.antigravityCooldownKey(providerA.instanceId, "claude-opus-5-5"),
        { recordedAtMs: NOW - 10_000, untilMs: NOW + 60_000 },
      ],
    ]);

    const cooldownSettings = settingsForProviders([providerA, providerB]);
    // Claude family is in cooldown on antigravity -> preflight switches to antigravity_2.
    const claudeDecision = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "preflight",
      projectId: PROJECT_ID,
      selection: { instanceId: providerA.instanceId, model: "claude-opus-5-5" },
      providers: [providerA, providerB],
      settings: cooldownSettings,
      nowMs: NOW,
      cooldowns,
    });
    assert.equal(claudeDecision?.toInstanceId, providerB.instanceId);

    // Gemini family is unaffected by Claude cooldown -> stays on antigravity.
    const geminiDecision = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "preflight",
      projectId: PROJECT_ID,
      selection: { instanceId: providerA.instanceId, model: "gemini-4-neon" },
      providers: [providerA, providerB],
      settings: cooldownSettings,
      nowMs: NOW,
      cooldowns,
    });
    assert.isNull(geminiDecision);

    // An immediate refresh (2s after error) reporting <100% does NOT cancel the cooldown.
    const immediateRefreshA = makeAntigravityProvider("antigravity", {
      usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 10 }], "2026-11-21T11:59:52.000Z"),
    });
    const afterImmediateRefresh = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "preflight",
      projectId: PROJECT_ID,
      selection: { instanceId: immediateRefreshA.instanceId, model: "claude-opus-5-5" },
      providers: [immediateRefreshA, providerB],
      settings: cooldownSettings,
      nowMs: NOW,
      cooldowns,
    });
    assert.equal(afterImmediateRefresh?.toInstanceId, providerB.instanceId);

    // A probe after the grace period showing a 0% reset window clears the cooldown early.
    const resetCooldowns = new Map([
      [
        AntigravityFailover.antigravityCooldownKey(providerA.instanceId, "claude-opus-5-5"),
        { recordedAtMs: NOW - 120_000, untilMs: NOW + 300_000 },
      ],
    ]);
    const resetProbeA = makeAntigravityProvider("antigravity", {
      usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 0 }], "2026-11-21T11:59:59.000Z"),
    });
    const afterResetProbe = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "preflight",
      projectId: PROJECT_ID,
      selection: { instanceId: resetProbeA.instanceId, model: "claude-opus-5-5" },
      providers: [resetProbeA, providerB],
      settings: cooldownSettings,
      nowMs: NOW,
      cooldowns: resetCooldowns,
    });
    assert.isNull(afterResetProbe);
  });

  it("excludes candidates with auth.verificationUrl in both preflight and failover modes", () => {
    const verificationUrl = GoogleAccountVerificationUrl.make(
      "https://accounts.google.com/v3/signin/continue?plt=failover-exclude",
    );
    const currentExhausted = makeAntigravityProvider("antigravity", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
    });
    const unverifiedAccount = makeAntigravityProvider("antigravity_2", {
      status: "warning",
      auth: {
        status: "authenticated",
        type: "oauth-personal",
        email: "b@example.com",
        verificationUrl,
      },
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });
    const unverifiedWithoutUrl = makeAntigravityProvider("antigravity_4", {
      status: "warning",
      auth: {
        status: "authenticated",
        type: "oauth-personal",
        email: "d@example.com",
        verificationRequired: true,
      },
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });
    const healthyAccount = makeAntigravityProvider("antigravity_3", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 30 }]),
    });

    const providers = [currentExhausted, unverifiedAccount, unverifiedWithoutUrl, healthyAccount];
    const settings = settingsForProviders(providers);

    const preflightDecision = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "preflight",
      projectId: PROJECT_ID,
      selection: { instanceId: currentExhausted.instanceId, model: "gemini-4-neon" },
      providers,
      settings,
      nowMs: NOW,
    });
    assert.equal(preflightDecision?.toInstanceId, healthyAccount.instanceId);

    const failoverDecision = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "failover",
      projectId: PROJECT_ID,
      selection: { instanceId: currentExhausted.instanceId, model: "gemini-4-neon" },
      providers,
      settings,
      nowMs: NOW,
    });
    assert.equal(failoverDecision?.toInstanceId, healthyAccount.instanceId);

    // When only accounts needing verification remain, neither mode routes to them.
    const onlyUnverified = [currentExhausted, unverifiedAccount, unverifiedWithoutUrl];
    const onlyUnverifiedSettings = settingsForProviders(onlyUnverified);
    assert.isNull(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: currentExhausted.instanceId, model: "gemini-4-neon" },
        providers: onlyUnverified,
        settings: onlyUnverifiedSettings,
        nowMs: NOW,
      }),
    );
    assert.isNull(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "failover",
        projectId: PROJECT_ID,
        selection: { instanceId: currentExhausted.instanceId, model: "gemini-4-neon" },
        providers: onlyUnverified,
        settings: onlyUnverifiedSettings,
        nowMs: NOW,
      }),
    );
  });

  it("enforces personal OAuth tenant and billing boundaries in preflight and failover modes", () => {
    const businessCurrent = makeAntigravityProvider("antigravity_biz_1", {
      auth: { status: "authenticated", type: "oauth-business", email: "biz1@corp.example.com" },
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
    });
    const businessCandidate = makeAntigravityProvider("antigravity_biz_2", {
      auth: { status: "authenticated", type: "oauth-business", email: "biz2@corp.example.com" },
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });
    const personalCurrent = makeAntigravityProvider("antigravity", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
    });
    const personalHealthy = makeAntigravityProvider("antigravity_personal_2", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 25 }]),
    });
    const apiKeyCandidate = makeAntigravityProvider("antigravity_api_key", {
      auth: { status: "authenticated", type: "gemini-api-key" },
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });
    const vertexCandidate = makeAntigravityProvider("antigravity_vertex", {
      auth: { status: "authenticated", type: "agent-platform" },
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });
    const unsupportedLimitsCandidate = makeAntigravityProvider("antigravity_unsupported", {
      usageLimits: {
        checkedAt: "2026-11-21T11:55:00.000Z",
        windows: [],
        unavailable: { reason: "unsupported", message: "Usage limits are not supported." },
      },
    });
    const untypedAuthCandidate = makeAntigravityProvider("antigravity_untyped", {
      auth: { status: "authenticated", email: "untyped@example.com" },
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });
    const configMismatchCandidate = makeAntigravityProvider("antigravity_cfg_biz", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });

    const allProviders = [
      businessCurrent,
      businessCandidate,
      personalCurrent,
      personalHealthy,
      apiKeyCandidate,
      vertexCandidate,
      unsupportedLimitsCandidate,
      untypedAuthCandidate,
      configMismatchCandidate,
    ];
    const baseSettings = settingsForProviders(allProviders);
    const settingsWithConfigOverride: ServerSettings = {
      ...baseSettings,
      providerInstances: {
        ...baseSettings.providerInstances,
        [configMismatchCandidate.instanceId]: {
          driver: ANTIGRAVITY_DRIVER,
          enabled: true,
          config: { authMethod: "oauth-business" },
        },
      },
    };

    for (const mode of ["preflight", "failover"] as const) {
      // oauth-business never fails over to oauth-personal or another oauth-business.
      assert.isNull(
        AntigravityFailover.selectAntigravityFailoverCandidate({
          mode,
          projectId: PROJECT_ID,
          selection: { instanceId: businessCurrent.instanceId, model: "gemini-4-neon" },
          providers: [businessCurrent, businessCandidate, personalHealthy],
          settings: settingsWithConfigOverride,
          nowMs: NOW,
        }),
      );

      // oauth-personal never fails over to non-personal, untyped, config-mismatched, or unsupported candidates.
      assert.isNull(
        AntigravityFailover.selectAntigravityFailoverCandidate({
          mode,
          projectId: PROJECT_ID,
          selection: { instanceId: personalCurrent.instanceId, model: "gemini-4-neon" },
          providers: [
            personalCurrent,
            businessCandidate,
            apiKeyCandidate,
            vertexCandidate,
            unsupportedLimitsCandidate,
            untypedAuthCandidate,
            configMismatchCandidate,
          ],
          settings: settingsWithConfigOverride,
          nowMs: NOW,
        }),
      );

      // When a valid oauth-personal candidate exists alongside excluded accounts, only it is selected.
      const decision = AntigravityFailover.selectAntigravityFailoverCandidate({
        mode,
        projectId: PROJECT_ID,
        selection: { instanceId: personalCurrent.instanceId, model: "gemini-4-neon" },
        providers: allProviders,
        settings: settingsWithConfigOverride,
        nowMs: NOW,
      });
      assert.equal(decision?.toInstanceId, personalHealthy.instanceId);

      // Current instance whose config authMethod is non-personal also refuses failover.
      const currentConfigMismatchSettings: ServerSettings = {
        ...settingsWithConfigOverride,
        providerInstances: {
          ...settingsWithConfigOverride.providerInstances,
          [personalCurrent.instanceId]: {
            driver: ANTIGRAVITY_DRIVER,
            enabled: true,
            config: { authMethod: "gemini-api-key" },
          },
        },
      };
      assert.isNull(
        AntigravityFailover.selectAntigravityFailoverCandidate({
          mode,
          projectId: PROJECT_ID,
          selection: { instanceId: personalCurrent.instanceId, model: "gemini-4-neon" },
          providers: [personalCurrent, personalHealthy],
          settings: currentConfigMismatchSettings,
          nowMs: NOW,
        }),
      );
    }
  });

  it("ranks candidates by weekly headroom (<90%), then 5h usage, then weekly usage, and treats expired windows as likely-reset 0%", () => {
    const pastReset = "2026-11-21T11:00:00.000Z";
    const exhaustedCurrent = makeAntigravityProvider("antigravity", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
    });

    // Weekly < 90% beats weekly >= 90% even when the >= 90% account has 0% 5h usage.
    const highWeeklyZero5h = makeAntigravityProvider("antigravity_high_weekly", {
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 0 },
        { id: "gemini-weekly", usedPercent: 95 },
      ]),
    });
    const healthyWeeklyUsed5h = makeAntigravityProvider("antigravity_healthy_weekly", {
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 40 },
        { id: "gemini-weekly", usedPercent: 20 },
      ]),
    });
    const exhaustedWeeklyPreserved = makeAntigravityProvider("antigravity_weekly_100", {
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 0, resetsAt: pastReset },
        { id: "gemini-weekly", usedPercent: 100, resetsAt: FUTURE_RESET },
      ]),
    });
    const weeklyBandProviders = [
      exhaustedCurrent,
      exhaustedWeeklyPreserved,
      highWeeklyZero5h,
      healthyWeeklyUsed5h,
    ];
    assert.equal(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: exhaustedCurrent.instanceId, model: "gemini-4-neon" },
        providers: weeklyBandProviders,
        settings: settingsForProviders(weeklyBandProviders),
        nowMs: NOW,
      })?.toInstanceId,
      healthyWeeklyUsed5h.instanceId,
    );
    // Exhausted weekly (100% with future reset) is still excluded even if 5h expired.
    const onlyExhaustedWeekly = [exhaustedCurrent, exhaustedWeeklyPreserved];
    assert.isNull(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: exhaustedCurrent.instanceId, model: "gemini-4-neon" },
        providers: onlyExhaustedWeekly,
        settings: settingsForProviders(onlyExhaustedWeekly),
        nowMs: NOW,
      }),
    );

    // Among weekly < 90%, lowest 5h session beats lowest weekly; equal 5h breaks tie by weekly.
    const low5hHighWeekly = makeAntigravityProvider("antigravity_a", {
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 0 },
        { id: "gemini-weekly", usedPercent: 80 },
      ]),
    });
    const higher5hLowWeekly = makeAntigravityProvider("antigravity_b", {
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 20 },
        { id: "gemini-weekly", usedPercent: 10 },
      ]),
    });
    const same5hLowerWeekly = makeAntigravityProvider("antigravity_c", {
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 0 },
        { id: "gemini-weekly", usedPercent: 30 },
      ]),
    });
    const sessionOrderProviders = [exhaustedCurrent, higher5hLowWeekly, low5hHighWeekly];
    assert.equal(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: exhaustedCurrent.instanceId, model: "gemini-4-neon" },
        providers: sessionOrderProviders,
        settings: settingsForProviders(sessionOrderProviders),
        nowMs: NOW,
      })?.toInstanceId,
      low5hHighWeekly.instanceId,
    );
    const weeklyTieBreakProviders = [exhaustedCurrent, low5hHighWeekly, same5hLowerWeekly];
    assert.equal(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: exhaustedCurrent.instanceId, model: "gemini-4-neon" },
        providers: weeklyTieBreakProviders,
        settings: settingsForProviders(weeklyTieBreakProviders),
        nowMs: NOW,
      })?.toInstanceId,
      same5hLowerWeekly.instanceId,
    );

    // Expired 5h/all windows rank as likely-reset 0%: behind confirmed 0%, ahead of >=1% and unknown.
    const confirmedZero = makeAntigravityProvider("antigravity_confirmed_0", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });
    const expiredLikelyReset = makeAntigravityProvider("antigravity_expired", {
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 85, resetsAt: pastReset },
        { id: "gemini-weekly", usedPercent: 100, resetsAt: pastReset },
      ]),
    });
    const activeSmallUsage = makeAntigravityProvider("antigravity_active_1", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 1 }]),
    });
    const unknownWindows = makeAntigravityProvider("antigravity_unknown", {
      usageLimits: {
        checkedAt: "2026-11-21T11:55:00.000Z",
        windows: [],
        unavailable: { reason: "probeFailed" },
      },
    });
    const pick = (pool: ReadonlyArray<ServerProvider>) =>
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: exhaustedCurrent.instanceId, model: "gemini-4-neon" },
        providers: [exhaustedCurrent, ...pool],
        settings: settingsForProviders([exhaustedCurrent, ...pool]),
        nowMs: NOW,
      })?.toInstanceId;

    assert.equal(
      pick([unknownWindows, activeSmallUsage, expiredLikelyReset, confirmedZero]),
      confirmedZero.instanceId,
    );
    assert.equal(
      pick([unknownWindows, activeSmallUsage, expiredLikelyReset]),
      expiredLikelyReset.instanceId,
    );
    assert.equal(pick([unknownWindows, activeSmallUsage]), activeSmallUsage.instanceId);
    assert.equal(pick([unknownWindows]), unknownWindows.instanceId);
  });

  it("breaks equal-quota ties by activeLoadByInstance, then lastUsedAtByInstance, then instanceId, and clears email-mismatched cooldowns", () => {
    const exhaustedCurrent = makeAntigravityProvider("antigravity", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
    });
    const a = makeAntigravityProvider("antigravity_a", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });
    const b = makeAntigravityProvider("antigravity_b", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });
    const c = makeAntigravityProvider("antigravity_c", {
      usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
    });
    const providers = [exhaustedCurrent, c, b, a];
    const settings = settingsForProviders(providers);

    // Fewer active runs wins first.
    assert.equal(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: exhaustedCurrent.instanceId, model: "gemini-4-neon" },
        providers,
        settings,
        nowMs: NOW,
        activeLoadByInstance: new Map([
          [a.instanceId, 2],
          [b.instanceId, 1],
          [c.instanceId, 0],
        ]),
      })?.toInstanceId,
      c.instanceId,
    );

    // Equal load breaks tie by oldest lastUsedAt.
    assert.equal(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: exhaustedCurrent.instanceId, model: "gemini-4-neon" },
        providers,
        settings,
        nowMs: NOW,
        activeLoadByInstance: new Map([
          [a.instanceId, 1],
          [b.instanceId, 1],
          [c.instanceId, 1],
        ]),
        lastUsedAtByInstance: new Map([
          [a.instanceId, 300],
          [b.instanceId, 100],
          [c.instanceId, 200],
        ]),
      })?.toInstanceId,
      b.instanceId,
    );

    // Equal load and LRU fall back to localeCompare.
    assert.equal(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: exhaustedCurrent.instanceId, model: "gemini-4-neon" },
        providers,
        settings,
        nowMs: NOW,
      })?.toInstanceId,
      a.instanceId,
    );

    // Cooldown recorded for alice@example.com does not block bob@example.com on the same slot.
    const slotAlice = makeAntigravityProvider("antigravity", {
      auth: { status: "authenticated", type: "oauth-personal", email: "ALICE@example.com" },
    });
    const slotBob = makeAntigravityProvider("antigravity", {
      auth: { status: "authenticated", type: "oauth-personal", email: "bob@example.com" },
    });
    const cooldowns = new Map([
      [
        AntigravityFailover.antigravityCooldownKey(slotAlice.instanceId, "gemini-4-neon"),
        { recordedAtMs: NOW - 10_000, untilMs: NOW + 60_000, accountEmail: "alice@example.com" },
      ],
    ]);
    assert.equal(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: slotAlice.instanceId, model: "gemini-4-neon" },
        providers: [slotAlice, a],
        settings: settingsForProviders([slotAlice, a]),
        nowMs: NOW,
        cooldowns,
      })?.toInstanceId,
      a.instanceId,
    );
    assert.isNull(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: slotBob.instanceId, model: "gemini-4-neon" },
        providers: [slotBob, a],
        settings: settingsForProviders([slotBob, a]),
        nowMs: NOW,
        cooldowns,
      }),
    );
  });

  it("keeps fractional weekly exhaustion locks active when wk.resetsAt equals entry.untilMs (antigravity_15 reproduction)", () => {
    const formatIso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
    const models = [
      makeAntigravityModel("gemini-4-neon", ["low", "medium", "high", "xhigh"]),
      makeAntigravityModel("gemini-4-carbon", ["low", "medium", "high"]),
      makeAntigravityModel("claude-opus-5-5", ["low", "medium", "high"]),
    ];
    const recordedAtMs = NOW - 115 * 60_000;
    const checkedAtMs = recordedAtMs + 110 * 60_000;
    const untilMs = NOW + 2 * 24 * 60 * 60_000;
    const fiveHourResetsAt = formatIso(NOW + 4 * 60 * 60_000);
    const weeklyResetsAt = formatIso(untilMs);

    const antigravity15 = makeAntigravityProvider("antigravity_15", {
      models,
      usageLimits: makeLimits(
        [
          {
            id: "gemini-5h",
            usedPercent: 12.34,
            resetsAt: fiveHourResetsAt,
            windowDurationMins: 5 * 60,
          },
          {
            id: "gemini-weekly",
            usedPercent: 99.49,
            resetsAt: weeklyResetsAt,
            windowDurationMins: 7 * 24 * 60,
          },
        ],
        formatIso(checkedAtMs),
      ),
    });
    const backup = makeAntigravityProvider("antigravity_backup", {
      models,
      usageLimits: makeLimits(
        [
          {
            id: "gemini-5h",
            usedPercent: 5,
            resetsAt: fiveHourResetsAt,
            windowDurationMins: 5 * 60,
          },
          {
            id: "gemini-weekly",
            usedPercent: 10,
            resetsAt: weeklyResetsAt,
            windowDurationMins: 7 * 24 * 60,
          },
        ],
        formatIso(checkedAtMs),
      ),
    });
    const providers = [antigravity15, backup];
    const settings = settingsForProviders(providers);
    const cooldowns = new Map([
      [
        AntigravityFailover.antigravityCooldownKey(antigravity15.instanceId, "gemini-4-neon"),
        { recordedAtMs, untilMs, accountEmail: "antigravity_15@example.com" },
      ],
      [
        AntigravityFailover.antigravityCooldownKey(antigravity15.instanceId, "gemini-4-carbon"),
        { recordedAtMs, untilMs, accountEmail: "antigravity_15@example.com" },
      ],
    ]);

    for (const model of ["gemini-4-neon", "gemini-4-carbon"] as const) {
      // Without a persisted cooldown, 99.49% (<100%) does not trigger exhaustedUsageWindow.
      assert.isNull(
        AntigravityFailover.selectAntigravityFailoverCandidate({
          mode: "preflight",
          projectId: PROJECT_ID,
          selection: { instanceId: antigravity15.instanceId, model },
          providers,
          settings,
          nowMs: NOW,
        }),
      );
      // With the active cooldown whose untilMs matches wk.resetsAt, the lock MUST stay active.
      assert.equal(
        AntigravityFailover.selectAntigravityFailoverCandidate({
          mode: "preflight",
          projectId: PROJECT_ID,
          selection: { instanceId: antigravity15.instanceId, model },
          providers,
          settings,
          nowMs: NOW,
          cooldowns,
        })?.toInstanceId,
        backup.instanceId,
      );
    }
  });

  it("handles short-duration cooldowns (5m < origDurationMs <= 5h01m) across active 5h exhaustion, hidden 2h throttles, and late-cycle Ultra upgrades", () => {
    const formatIso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
    const hourMs = 60 * 60_000;
    const dayMs = 24 * hourMs;
    const recordedAtMs = NOW - 10 * 60_000;
    const checkedAtMs = NOW - 60_000;
    const checkedAt = formatIso(checkedAtMs);

    const backup = makeAntigravityProvider("antigravity_backup", {
      usageLimits: makeLimits(
        [
          {
            id: "gemini-5h",
            usedPercent: 5,
            resetsAt: formatIso(NOW + 4 * hourMs),
            windowDurationMins: 5 * 60,
          },
          {
            id: "gemini-weekly",
            usedPercent: 10,
            resetsAt: formatIso(NOW + 4 * dayMs),
            windowDurationMins: 7 * 24 * 60,
          },
        ],
        checkedAt,
      ),
    });

    const preflightWithEntry = (
      windows: Parameters<typeof makeLimits>[0],
      entry: AntigravityFailover.AntigravityQuotaCooldownEntry,
    ) => {
      const current = makeAntigravityProvider("antigravity", {
        usageLimits: makeLimits(windows, checkedAt),
      });
      const providers = [current, backup];
      return AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: current.instanceId, model: "gemini-4-neon" },
        providers,
        settings: settingsForProviders(providers),
        nowMs: NOW,
        cooldowns: new Map([
          [AntigravityFailover.antigravityCooldownKey(current.instanceId, "gemini-4-neon"), entry],
        ]),
      });
    };

    // 1. Active 5h session exhaustion (5h = 99.8% @ entry.untilMs) stays locked up to 5h01m,
    //    even if weekly cycle reset.
    for (const durationMs of [4 * hourMs, 5 * hourMs + 60_000]) {
      const untilMs = recordedAtMs + durationMs;
      const oldWkResetsAt = formatIso(recordedAtMs - 2 * dayMs + 7 * dayMs);
      const newWkResetsAt = formatIso(recordedAtMs + 2 * 60_000 + 7 * dayMs);
      for (const wkResetsAt of [oldWkResetsAt, newWkResetsAt]) {
        const windows = [
          {
            id: "gemini-5h",
            usedPercent: 99.8,
            resetsAt: formatIso(untilMs),
            windowDurationMins: 5 * 60,
          },
          {
            id: "gemini-weekly",
            usedPercent: 30,
            resetsAt: wkResetsAt,
            windowDurationMins: 7 * 24 * 60,
          },
        ] as const;
        const current = makeAntigravityProvider("antigravity", {
          usageLimits: makeLimits(windows, checkedAt),
        });
        assert.isNull(
          AntigravityFailover.selectAntigravityFailoverCandidate({
            mode: "preflight",
            projectId: PROJECT_ID,
            selection: { instanceId: current.instanceId, model: "gemini-4-neon" },
            providers: [current, backup],
            settings: settingsForProviders([current, backup]),
            nowMs: NOW,
          }),
        );
        assert.equal(
          preflightWithEntry(windows, {
            recordedAtMs,
            untilMs,
            accountEmail: "antigravity@example.com",
          })?.toInstanceId,
          backup.instanceId,
        );
      }
    }

    // 2. Hidden 2h throttle while old weekly cycle is running (wk = 30%, cycleStartMs < recordedAtMs,
    //    5h = 0% or 10%) stays locked.
    const twoHourUntilMs = recordedAtMs + 2 * hourMs;
    const oldCycleStartMs = recordedAtMs - 3 * dayMs;
    const oldCycleWkResetsAt = formatIso(oldCycleStartMs + 7 * dayMs);
    for (const fiveHourUsed of [0, 10]) {
      assert.equal(
        preflightWithEntry(
          [
            {
              id: "gemini-5h",
              usedPercent: fiveHourUsed,
              resetsAt: formatIso(twoHourUntilMs + 3 * hourMs),
              windowDurationMins: 5 * 60,
            },
            {
              id: "gemini-weekly",
              usedPercent: 30,
              resetsAt: oldCycleWkResetsAt,
              windowDurationMins: 7 * 24 * 60,
            },
          ],
          { recordedAtMs, untilMs: twoHourUntilMs, accountEmail: "antigravity@example.com" },
        )?.toInstanceId,
        backup.instanceId,
      );
    }

    // 3. Late-cycle Ultra upgrade (origDurationMs = 2h, new weekly cycle started AFTER recordedAtMs,
    //    5h = 5% with resetsAt > entry.untilMs + 60s) clears for both wk > 0% and wk === 0%.
    const upgradedCycleStartMs = recordedAtMs + 2 * 60_000;
    const upgradedWkResetsAt = formatIso(upgradedCycleStartMs + 7 * dayMs);
    const shifted5hResetsAt = formatIso(twoHourUntilMs + 2 * hourMs);
    for (const wkUsed of [12.5, 0]) {
      assert.isNull(
        preflightWithEntry(
          [
            {
              id: "gemini-5h",
              usedPercent: 5,
              resetsAt: shifted5hResetsAt,
              windowDurationMins: 5 * 60,
            },
            {
              id: "gemini-weekly",
              usedPercent: wkUsed,
              resetsAt: upgradedWkResetsAt,
              windowDurationMins: 7 * 24 * 60,
            },
          ],
          { recordedAtMs, untilMs: twoHourUntilMs, accountEmail: "antigravity@example.com" },
        ),
      );
    }
  });

  it("preserves early-clear safety guardrails for grace window, fallback <= 5m, 7d clamp, and 2099 sentinel", () => {
    const formatIso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
    const minuteMs = 60_000;
    const hourMs = 60 * minuteMs;
    const dayMs = 24 * hourMs;
    const backup = makeAntigravityProvider("antigravity_backup", {
      usageLimits: makeLimits(
        [
          {
            id: "gemini-5h",
            usedPercent: 5,
            resetsAt: formatIso(NOW + 4 * hourMs),
            windowDurationMins: 5 * 60,
          },
          {
            id: "gemini-weekly",
            usedPercent: 10,
            resetsAt: formatIso(NOW + 4 * dayMs),
            windowDurationMins: 7 * 24 * 60,
          },
        ],
        formatIso(NOW - minuteMs),
      ),
    });

    const assertStaysLocked = (input: {
      readonly recordedAtMs: number;
      readonly untilMs: number;
      readonly checkedAtMs: number;
      readonly wkResetsAt: string;
    }) => {
      const current = makeAntigravityProvider("antigravity", {
        usageLimits: makeLimits(
          [
            {
              id: "gemini-5h",
              usedPercent: 0,
              resetsAt: formatIso(input.checkedAtMs + 5 * hourMs),
              windowDurationMins: 5 * 60,
            },
            {
              id: "gemini-weekly",
              usedPercent: 15,
              resetsAt: input.wkResetsAt,
              windowDurationMins: 7 * 24 * 60,
            },
          ],
          formatIso(input.checkedAtMs),
        ),
      });
      const providers = [current, backup];
      assert.equal(
        AntigravityFailover.selectAntigravityFailoverCandidate({
          mode: "preflight",
          projectId: PROJECT_ID,
          selection: { instanceId: current.instanceId, model: "gemini-4-neon" },
          providers,
          settings: settingsForProviders(providers),
          nowMs: NOW,
          cooldowns: new Map([
            [
              AntigravityFailover.antigravityCooldownKey(current.instanceId, "gemini-4-neon"),
              {
                recordedAtMs: input.recordedAtMs,
                untilMs: input.untilMs,
                accountEmail: "antigravity@example.com",
              },
            ],
          ]),
        })?.toInstanceId,
        backup.instanceId,
      );
    };

    // 1. Grace window < 60s stays locked even when a fresh weekly cycle started after recordedAtMs.
    const graceWkResetsAt = formatIso(NOW - 1_000 + 7 * dayMs);
    assertStaysLocked({
      recordedAtMs: NOW - 60_000,
      checkedAtMs: NOW - 1_000,
      untilMs: NOW - 60_000 + 2 * dayMs,
      wkResetsAt: graceWkResetsAt,
    });
    // Positive control: the exact same snapshot clears once checkedAtMs reaches the 60s grace boundary.
    {
      const currentAtGrace = makeAntigravityProvider("antigravity", {
        usageLimits: makeLimits(
          [
            {
              id: "gemini-5h",
              usedPercent: 0,
              resetsAt: formatIso(NOW + 5 * hourMs),
              windowDurationMins: 5 * 60,
            },
            {
              id: "gemini-weekly",
              usedPercent: 15,
              resetsAt: graceWkResetsAt,
              windowDurationMins: 7 * 24 * 60,
            },
          ],
          formatIso(NOW),
        ),
      });
      const providersAtGrace = [currentAtGrace, backup];
      assert.equal(
        AntigravityFailover.selectAntigravityFailoverCandidate({
          mode: "preflight",
          projectId: PROJECT_ID,
          selection: { instanceId: currentAtGrace.instanceId, model: "gemini-4-neon" },
          providers: providersAtGrace,
          settings: settingsForProviders(providersAtGrace),
          nowMs: NOW,
          cooldowns: new Map([
            [
              AntigravityFailover.antigravityCooldownKey(
                currentAtGrace.instanceId,
                "gemini-4-neon",
              ),
              {
                recordedAtMs: NOW - 60_000,
                untilMs: NOW - 60_000 + 2 * dayMs,
                accountEmail: "antigravity@example.com",
              },
            ],
          ]),
        }),
        null,
      );
    }

    // 2. Fallback <= 5m cooldown with wk > 0% stays locked even when wk started after recordedAtMs + 60s.
    const fallbackRecordedAtMs = NOW - 2 * minuteMs;
    assertStaysLocked({
      recordedAtMs: fallbackRecordedAtMs,
      checkedAtMs: NOW - 1_000,
      untilMs: fallbackRecordedAtMs + 5 * minuteMs,
      wkResetsAt: formatIso(fallbackRecordedAtMs + 2 * minuteMs + 7 * dayMs),
    });

    // 3. 7-day clamped cooldown (origDurationMs >= 7d) with wk > 0% stays locked.
    assertStaysLocked({
      recordedAtMs: NOW - 2 * hourMs,
      checkedAtMs: NOW - 1_000,
      untilMs: NOW - 2 * hourMs + 7 * dayMs,
      wkResetsAt: formatIso(NOW - 1_000 + 7 * dayMs),
    });

    // 4. Synthetic far-future sentinel (2099-01-01) with wk > 0% stays locked.
    assertStaysLocked({
      recordedAtMs: NOW - 2 * hourMs,
      checkedAtMs: NOW - 1_000,
      untilMs: NOW - 2 * hourMs + 2 * dayMs,
      wkResetsAt: FUTURE_RESET,
    });
  });

  it("enforces unified cycle-start and session-anchor checks across 24h, 5h02m lag, 2099 session sentinel, 15s skew, and Dec-8 Ultra upgrades", () => {
    const formatIso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
    const minuteMs = 60_000;
    const hourMs = 60 * minuteMs;
    const dayMs = 24 * hourMs;

    const runPreflight = (input: {
      readonly nowMs: number;
      readonly checkedAtMs: number;
      readonly recordedAtMs: number;
      readonly untilMs: number;
      readonly windows: Parameters<typeof makeLimits>[0];
    }) => {
      const backup = makeAntigravityProvider("antigravity_backup", {
        checkedAt: formatIso(input.checkedAtMs),
        usageLimits: makeLimits(
          [
            {
              id: "gemini-5h",
              usedPercent: 5,
              resetsAt: formatIso(input.nowMs + 4 * hourMs),
              windowDurationMins: 5 * 60,
            },
            {
              id: "gemini-weekly",
              usedPercent: 10,
              resetsAt: formatIso(input.nowMs + 4 * dayMs),
              windowDurationMins: 7 * 24 * 60,
            },
          ],
          formatIso(input.checkedAtMs),
        ),
      });
      const current = makeAntigravityProvider("antigravity", {
        checkedAt: formatIso(input.checkedAtMs),
        usageLimits: makeLimits(input.windows, formatIso(input.checkedAtMs)),
      });
      const providers = [current, backup];
      const settings = settingsForProviders(providers);
      return {
        backupId: backup.instanceId,
        withoutCooldown: AntigravityFailover.selectAntigravityFailoverCandidate({
          mode: "preflight",
          projectId: PROJECT_ID,
          selection: { instanceId: current.instanceId, model: "gemini-4-neon" },
          providers,
          settings,
          nowMs: input.nowMs,
        }),
        withCooldown: AntigravityFailover.selectAntigravityFailoverCandidate({
          mode: "preflight",
          projectId: PROJECT_ID,
          selection: { instanceId: current.instanceId, model: "gemini-4-neon" },
          providers,
          settings,
          nowMs: input.nowMs,
          cooldowns: new Map([
            [
              AntigravityFailover.antigravityCooldownKey(current.instanceId, "gemini-4-neon"),
              {
                recordedAtMs: input.recordedAtMs,
                untilMs: input.untilMs,
                accountEmail: "antigravity@example.com",
              },
            ],
          ]),
        }),
      };
    };

    // 1. Non-weekly 24h cooldown on Day 2 of an already-running weekly cycle stays locked.
    const day2RecordedAtMs = NOW - 2 * hourMs;
    const day2Result = runPreflight({
      nowMs: NOW,
      checkedAtMs: NOW - minuteMs,
      recordedAtMs: day2RecordedAtMs,
      untilMs: day2RecordedAtMs + 24 * hourMs,
      windows: [
        {
          id: "gemini-5h",
          usedPercent: 5,
          resetsAt: formatIso(day2RecordedAtMs + 26 * hourMs),
          windowDurationMins: 5 * 60,
        },
        {
          id: "gemini-weekly",
          usedPercent: 30,
          resetsAt: formatIso(day2RecordedAtMs - 2 * dayMs + 7 * dayMs),
          windowDurationMins: 7 * 24 * 60,
        },
      ],
    });
    assert.equal(day2Result.withCooldown?.toInstanceId, day2Result.backupId);

    // 2. 5h session exhaustion with 2-minute local clock lag (origDurationMs = 5h02m) stays locked
    //    even if weekly is on a brand-new cycle.
    const lagRecordedAtMs = NOW - 10 * minuteMs;
    const lagUntilMs = lagRecordedAtMs + 5 * hourMs + 2 * minuteMs;
    const lagResult = runPreflight({
      nowMs: NOW,
      checkedAtMs: NOW - minuteMs,
      recordedAtMs: lagRecordedAtMs,
      untilMs: lagUntilMs,
      windows: [
        {
          id: "gemini-5h",
          usedPercent: 99.8,
          resetsAt: formatIso(lagUntilMs),
          windowDurationMins: 5 * 60,
        },
        {
          id: "gemini-weekly",
          usedPercent: 30,
          resetsAt: formatIso(lagRecordedAtMs + 2 * minuteMs + 7 * dayMs),
          windowDurationMins: 7 * 24 * 60,
        },
      ],
    });
    assert.isNull(lagResult.withoutCooldown);
    assert.equal(lagResult.withCooldown?.toInstanceId, lagResult.backupId);

    // 3. Session window with synthetic far-future sentinel 2099-01-01 (5h = 10%) stays locked
    //    even when weekly cycle is brand new.
    const sentinelRecordedAtMs = NOW - 2 * hourMs;
    const sentinelResult = runPreflight({
      nowMs: NOW,
      checkedAtMs: NOW - minuteMs,
      recordedAtMs: sentinelRecordedAtMs,
      untilMs: sentinelRecordedAtMs + 2 * dayMs,
      windows: [
        {
          id: "gemini-5h",
          usedPercent: 10,
          resetsAt: FUTURE_RESET,
          windowDurationMins: 5 * 60,
        },
        {
          id: "gemini-weekly",
          usedPercent: 15,
          resetsAt: formatIso(sentinelRecordedAtMs + 2 * minuteMs + 7 * dayMs),
          windowDurationMins: 7 * 24 * 60,
        },
      ],
    });
    assert.equal(sentinelResult.withCooldown?.toInstanceId, sentinelResult.backupId);

    // 4. Short-duration (2h) cooldown with cycleStartMs = recordedAtMs + 15s (within +60s tolerance) stays locked.
    const skewRecordedAtMs = NOW - 10 * minuteMs;
    const skewUntilMs = skewRecordedAtMs + 2 * hourMs;
    const skewResult = runPreflight({
      nowMs: NOW,
      checkedAtMs: NOW - minuteMs,
      recordedAtMs: skewRecordedAtMs,
      untilMs: skewUntilMs,
      windows: [
        {
          id: "gemini-5h",
          usedPercent: 5,
          resetsAt: formatIso(skewUntilMs + 2 * hourMs),
          windowDurationMins: 5 * 60,
        },
        {
          id: "gemini-weekly",
          usedPercent: 15,
          resetsAt: formatIso(skewRecordedAtMs + 15_000 + 7 * dayMs),
          windowDurationMins: 7 * 24 * 60,
        },
      ],
    });
    assert.equal(skewResult.withCooldown?.toInstanceId, skewResult.backupId);

    // 5. Stale weekly Ultra lock (untilMs = Dec 10, wk = 41.7% @ Dec 12, cycleStartMs >= recordedAtMs - 5m)
    //    clears cleanly when Dec 8 has a healthy 5h = 5% resetting Dec 8 + 4h (2 days before untilMs).
    const dec8NowMs = Date.parse("2026-12-08T09:00:00.000Z");
    const dec8CheckedAtMs = Date.parse("2026-12-08T08:58:00.000Z");
    const dec5CycleStartMs = Date.parse("2026-12-05T10:00:00.000Z");
    const dec10UntilMs = Date.parse("2026-12-10T10:00:00.000Z");
    const dec12WkResetsAt = formatIso(dec5CycleStartMs + 7 * dayMs);
    const dec8FiveHourResetsAt = formatIso(dec8NowMs + 4 * hourMs);
    for (const ultraRecordedAtMs of [
      Date.parse("2026-12-05T09:30:00.000Z"),
      dec5CycleStartMs + 2 * minuteMs,
    ]) {
      const ultraResult = runPreflight({
        nowMs: dec8NowMs,
        checkedAtMs: dec8CheckedAtMs,
        recordedAtMs: ultraRecordedAtMs,
        untilMs: dec10UntilMs,
        windows: [
          {
            id: "gemini-5h",
            usedPercent: 5,
            resetsAt: dec8FiveHourResetsAt,
            windowDurationMins: 5 * 60,
          },
          {
            id: "gemini-weekly",
            usedPercent: 41.7,
            resetsAt: dec12WkResetsAt,
            windowDurationMins: 7 * 24 * 60,
          },
        ],
      });
      assert.isNull(ultraResult.withCooldown);
    }
  });

  it("fails closed when provider checkedAt jumps ahead of nowMs by more than 60s (backward clock jump)", () => {
    const formatIso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
    const minuteMs = 60_000;
    const hourMs = 60 * minuteMs;
    const dayMs = 24 * hourMs;
    const recordedAtMs = NOW - 2 * hourMs;
    const untilMs = NOW + 2 * dayMs;
    const futureCheckedAtMs = NOW + 10 * minuteMs;

    const backup = makeAntigravityProvider("antigravity_backup", {
      usageLimits: makeLimits(
        [
          {
            id: "gemini-5h",
            usedPercent: 5,
            resetsAt: formatIso(NOW + 4 * hourMs),
            windowDurationMins: 5 * 60,
          },
          {
            id: "gemini-weekly",
            usedPercent: 10,
            resetsAt: formatIso(NOW + 4 * dayMs),
            windowDurationMins: 7 * 24 * 60,
          },
        ],
        formatIso(NOW - minuteMs),
      ),
    });

    const runWithCheckedAt = (checkedAtMs: number, windows: Parameters<typeof makeLimits>[0]) => {
      const current = makeAntigravityProvider("antigravity", {
        checkedAt: formatIso(checkedAtMs),
        usageLimits: makeLimits(windows, formatIso(checkedAtMs)),
      });
      const providers = [current, backup];
      return AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: current.instanceId, model: "gemini-4-neon" },
        providers,
        settings: settingsForProviders(providers),
        nowMs: NOW,
        cooldowns: new Map([
          [
            AntigravityFailover.antigravityCooldownKey(current.instanceId, "gemini-4-neon"),
            { recordedAtMs, untilMs, accountEmail: "antigravity@example.com" },
          ],
        ]),
      });
    };

    const zeroUsedWindows = [
      {
        id: "gemini-5h",
        usedPercent: 0,
        resetsAt: formatIso(futureCheckedAtMs + 5 * hourMs),
        windowDurationMins: 5 * 60,
      },
      {
        id: "gemini-weekly",
        usedPercent: 0,
        resetsAt: formatIso(futureCheckedAtMs + 7 * dayMs),
        windowDurationMins: 7 * 24 * 60,
      },
    ] as const;
    assert.equal(
      runWithCheckedAt(futureCheckedAtMs, zeroUsedWindows)?.toInstanceId,
      backup.instanceId,
    );
    assert.isNull(runWithCheckedAt(NOW - minuteMs, zeroUsedWindows));

    const freshWeeklyWindows = [
      {
        id: "gemini-5h",
        usedPercent: 5,
        resetsAt: formatIso(NOW + 4 * hourMs),
        windowDurationMins: 5 * 60,
      },
      {
        id: "gemini-weekly",
        usedPercent: 15,
        resetsAt: formatIso(recordedAtMs + 2 * minuteMs + 7 * dayMs),
        windowDurationMins: 7 * 24 * 60,
      },
    ] as const;
    assert.equal(
      runWithCheckedAt(futureCheckedAtMs, freshWeeklyWindows)?.toInstanceId,
      backup.instanceId,
    );
    assert.isNull(runWithCheckedAt(NOW - minuteMs, freshWeeklyWindows));
  });

  it("evaluates mixed active and expired windows at checkedAtMs when no fresh probe exists after window expiry", () => {
    const recordedAtMs = Date.parse("2026-11-21T10:50:00.000Z");
    const untilMs = Date.parse("2026-11-21T12:50:00.000Z");
    const checkedAt = "2026-11-21T10:59:10.000Z";
    const weeklyResetsAt = "2026-11-21T11:00:00.000Z";
    const nowMs = Date.parse("2026-11-21T11:00:05.000Z");

    const backup = makeAntigravityProvider("antigravity_backup", {
      checkedAt,
      usageLimits: makeLimits(
        [
          {
            id: "gemini-5h",
            usedPercent: 5,
            resetsAt: "2026-11-21T15:00:00.000Z",
            windowDurationMins: 5 * 60,
          },
          {
            id: "gemini-weekly",
            usedPercent: 10,
            resetsAt: "2026-11-25T11:00:00.000Z",
            windowDurationMins: 7 * 24 * 60,
          },
        ],
        checkedAt,
      ),
    });

    for (const weeklyUsedPercent of [85, 100]) {
      const current = makeAntigravityProvider("antigravity", {
        checkedAt,
        usageLimits: {
          checkedAt,
          windows: [
            {
              id: "gemini-5h",
              kind: "session",
              label: "gemini-5h",
              usedPercent: 0,
            },
            {
              id: "gemini-weekly",
              kind: "weekly",
              label: "gemini-weekly",
              usedPercent: weeklyUsedPercent,
              resetsAt: weeklyResetsAt,
              windowDurationMins: 7 * 24 * 60,
            },
          ],
        },
      });
      const providers = [current, backup];
      const settings = settingsForProviders(providers);

      // Without the cooldown entry, gemini-weekly is already expired at nowMs = 11:00:05.
      assert.isNull(
        AntigravityFailover.selectAntigravityFailoverCandidate({
          mode: "preflight",
          projectId: PROJECT_ID,
          selection: { instanceId: current.instanceId, model: "gemini-4-neon" },
          providers,
          settings,
          nowMs,
        }),
      );

      // With the 2h cooldown entry, evaluation at checkedAtMs (10:59:10) sees active weekly usage
      // and keeps the cooldown locked instead of dropping to 0% after 11:00:00 without a new probe.
      assert.equal(
        AntigravityFailover.selectAntigravityFailoverCandidate({
          mode: "preflight",
          projectId: PROJECT_ID,
          selection: { instanceId: current.instanceId, model: "gemini-4-neon" },
          providers,
          settings,
          nowMs,
          cooldowns: new Map([
            [
              AntigravityFailover.antigravityCooldownKey(current.instanceId, "gemini-4-neon"),
              { recordedAtMs, untilMs, accountEmail: "antigravity@example.com" },
            ],
          ]),
        })?.toInstanceId,
        backup.instanceId,
      );
    }
  });

  it("selects and ranks gemini-4-carbon candidates using umbrella gemini-5h and gemini-weekly windows", () => {
    const models = [
      makeAntigravityModel("gemini-4-neon", ["low", "medium", "high", "xhigh"]),
      makeAntigravityModel("gemini-4-carbon", ["low", "medium", "high"]),
    ];
    const currentExhausted = makeAntigravityProvider("antigravity", {
      models,
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 20 },
        { id: "gemini-weekly", usedPercent: 100 },
      ]),
    });
    const exhaustedWeeklyCandidate = makeAntigravityProvider("antigravity_wk_100", {
      models,
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 0 },
        { id: "gemini-weekly", usedPercent: 100 },
      ]),
    });
    const highWeeklyCandidate = makeAntigravityProvider("antigravity_high_wk", {
      models,
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 0 },
        { id: "gemini-weekly", usedPercent: 92 },
      ]),
    });
    const higher5hCandidate = makeAntigravityProvider("antigravity_high_5h", {
      models,
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 55 },
        { id: "gemini-weekly", usedPercent: 20 },
      ]),
    });
    const lowerUsageCandidate = makeAntigravityProvider("antigravity_low", {
      models,
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 15 },
        { id: "gemini-weekly", usedPercent: 40 },
      ]),
    });
    const providers = [
      currentExhausted,
      exhaustedWeeklyCandidate,
      highWeeklyCandidate,
      higher5hCandidate,
      lowerUsageCandidate,
    ];
    const settings = settingsForProviders(providers);

    // Switches away from 100% weekly account and picks lowest 5h usage within weekly < 90% band.
    const firstPick = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "preflight",
      projectId: PROJECT_ID,
      selection: { instanceId: currentExhausted.instanceId, model: "gemini-4-carbon" },
      providers,
      settings,
      nowMs: NOW,
    });
    assert.equal(firstPick?.toInstanceId, lowerUsageCandidate.instanceId);

    // Next rank within weekly < 90% band beats weekly >= 90% even when 5h is higher.
    const secondPick = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "failover",
      projectId: PROJECT_ID,
      selection: { instanceId: currentExhausted.instanceId, model: "gemini-4-carbon" },
      triedInstanceIds: new Set([lowerUsageCandidate.instanceId]),
      providers,
      settings,
      nowMs: NOW,
    });
    assert.equal(secondPick?.toInstanceId, higher5hCandidate.instanceId);

    // Weekly >= 90% still beats 100%-exhausted weekly (which is excluded).
    const thirdPick = AntigravityFailover.selectAntigravityFailoverCandidate({
      mode: "failover",
      projectId: PROJECT_ID,
      selection: { instanceId: currentExhausted.instanceId, model: "gemini-4-carbon" },
      triedInstanceIds: new Set([lowerUsageCandidate.instanceId, higher5hCandidate.instanceId]),
      providers,
      settings,
      nowMs: NOW,
    });
    assert.equal(thirdPick?.toInstanceId, highWeeklyCandidate.instanceId);

    // Non-exhausted umbrella windows stay on current for gemini-4-carbon.
    const healthyCurrent = makeAntigravityProvider("antigravity", {
      models,
      usageLimits: makeLimits([
        { id: "gemini-5h", usedPercent: 20 },
        { id: "gemini-weekly", usedPercent: 40 },
      ]),
    });
    assert.isNull(
      AntigravityFailover.selectAntigravityFailoverCandidate({
        mode: "preflight",
        projectId: PROJECT_ID,
        selection: { instanceId: healthyCurrent.instanceId, model: "gemini-4-carbon" },
        providers: [healthyCurrent, lowerUsageCandidate],
        settings: settingsForProviders([healthyCurrent, lowerUsageCandidate]),
        nowMs: NOW,
      }),
    );
  });
});

describe("AntigravityFailover layer persistence, load spreading, and LRU", () => {
  const makeRegistryLayer = (providersRef: Ref.Ref<ReadonlyArray<ServerProvider>>) =>
    Layer.succeed(ProviderRegistry.ProviderRegistry, {
      getProviders: Ref.get(providersRef),
      refresh: () => Ref.get(providersRef),
      refreshInstance: () => Ref.get(providersRef),
      reloadSecretsAndRefresh: () => Ref.get(providersRef),
      applySecretAndRefresh: () => Ref.get(providersRef),
      refreshAfterUpdate: () => Ref.get(providersRef),
      refreshWorkspaceSnapshot: () => Ref.get(providersRef),
      invalidateModelCaches: () => Effect.void,
      refreshModelCatalog: Effect.void,
      getProviderMaintenanceCapabilitiesForInstance: () => Effect.die("unused"),
      setProviderMaintenanceActionState: () => Ref.get(providersRef),
      streamChanges: Stream.empty,
    });

  it.effect(
    "persists 7-day cooldowns across simulated restarts, tolerates corrupt JSON, and permanently clears on early-clear or email switch",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const baseDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-agy-failover-persist-",
        });
        const providersRef = yield* Ref.make<ReadonlyArray<ServerProvider>>([
          makeAntigravityProvider("antigravity", {
            auth: { status: "authenticated", type: "oauth-personal", email: "alice@example.com" },
            usageLimits: {
              checkedAt: "2026-11-21T11:55:00.000Z",
              windows: [],
              unavailable: { reason: "probeFailed" },
            },
          }),
          makeAntigravityProvider("antigravity_2", {
            auth: { status: "authenticated", type: "oauth-personal", email: "backup@example.com" },
            usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 10 }]),
          }),
        ]);
        const configLayer = ServerConfig.layerTest(process.cwd(), baseDir).pipe(
          Layer.provideMerge(NodeServices.layer),
        );
        const stateDir = yield* Effect.map(
          ServerConfig.ServerConfig,
          (config) => config.stateDir,
        ).pipe(Effect.provide(configLayer));
        const cooldownsFilePath = path.join(stateDir, "antigravity-quota-cooldowns.json");
        const initialProviders = yield* Ref.get(providersRef);
        const makeFailoverLayer = () =>
          AntigravityFailover.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                makeRegistryLayer(providersRef),
                ServerSettingsService.layerTest(settingsForProviders(initialProviders)),
                configLayer,
              ),
            ),
          );

        const formatIso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
        const tenDaysLater = formatIso(NOW + 10 * 24 * 60 * 60 * 1_000);
        const selection = {
          instanceId: ProviderInstanceId.make("antigravity"),
          model: "claude-opus-5-5",
        };

        // Record a 10-day reset -> clamped to 7 days (168h) and persisted to disk.
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          yield* failover.recordQuotaExhausted({
            instanceId: selection.instanceId,
            model: selection.model,
            resetAt: tenDaysLater,
          });
          assert.isTrue(yield* fs.exists(cooldownsFilePath));
          yield* TestClock.adjust("25 hours");
          assert.equal(
            (yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }))
              ?.toInstanceId,
            ProviderInstanceId.make("antigravity_2"),
          );
          yield* TestClock.adjust("142 hours"); // 167h elapsed: still active
          assert.equal(
            (yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }))
              ?.toInstanceId,
            ProviderInstanceId.make("antigravity_2"),
          );
        }).pipe(Effect.provide(makeFailoverLayer()));

        // Simulated server restart at 167h reloads the persisted 7d cooldown.
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          assert.equal(
            (yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }))
              ?.toInstanceId,
            ProviderInstanceId.make("antigravity_2"),
          );
          // Past 168h (169h total): cooldown clears and is pruned from disk.
          yield* TestClock.adjust("2 hours");
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));
        }).pipe(Effect.provide(makeFailoverLayer()));

        // Early-clear (fresh 0% probe after 60s grace) deletes from RAM + disk so it never resurrects.
        const nowAfterExpiry = yield* Effect.clockWith((clock) => clock.currentTimeMillis);
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          yield* failover.recordQuotaExhausted({
            instanceId: selection.instanceId,
            model: selection.model,
            resetAt: formatIso(nowAfterExpiry + 7 * 24 * 60 * 60 * 1_000),
          });
          yield* TestClock.adjust("2 minutes");
          const freshProbeTime = formatIso(
            yield* Effect.clockWith((clock) => clock.currentTimeMillis),
          );
          yield* Ref.update(providersRef, (providers) =>
            providers.map((provider) =>
              provider.instanceId === selection.instanceId
                ? {
                    ...provider,
                    usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 0 }], freshProbeTime),
                  }
                : provider,
            ),
          );
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));

          // Subsequent usage >0% or probeFailed must NOT resurrect the deleted 7d cooldown.
          yield* Ref.update(providersRef, (providers) =>
            providers.map((provider) =>
              provider.instanceId === selection.instanceId
                ? {
                    ...provider,
                    usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 25 }], freshProbeTime),
                  }
                : provider,
            ),
          );
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));
        }).pipe(Effect.provide(makeFailoverLayer()));

        // Restarting after early-clear also confirms disk file was pruned.
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));
        }).pipe(Effect.provide(makeFailoverLayer()));

        // Account email switch permanently clears the old account's 7d cooldown from RAM + disk.
        const nowBeforeSwitch = yield* Effect.clockWith((clock) => clock.currentTimeMillis);
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          yield* failover.recordQuotaExhausted({
            instanceId: selection.instanceId,
            model: selection.model,
            resetAt: formatIso(nowBeforeSwitch + 7 * 24 * 60 * 60 * 1_000),
          });
          yield* Ref.update(providersRef, (providers) =>
            providers.map((provider) =>
              provider.instanceId === selection.instanceId
                ? {
                    ...provider,
                    auth: {
                      status: "authenticated",
                      type: "oauth-personal",
                      email: "bob@example.com",
                    },
                    usageLimits: {
                      checkedAt: formatIso(nowBeforeSwitch),
                      windows: [],
                      unavailable: { reason: "probeFailed" },
                    },
                  }
                : provider,
            ),
          );
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));
        }).pipe(Effect.provide(makeFailoverLayer()));

        // Restarting with email temporarily omitted must not resurrect Alice's cleared cooldown.
        yield* Ref.update(providersRef, (providers) =>
          providers.map((provider) =>
            provider.instanceId === selection.instanceId
              ? {
                  ...provider,
                  auth: { status: "authenticated", type: "oauth-personal" },
                }
              : provider,
          ),
        );
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));
        }).pipe(Effect.provide(makeFailoverLayer()));

        // Monotonic cooldown: a shorter/null resetAt must never shorten an active longer cooldown,
        // and refreshes recordedAtMs so its immediate refreshInstance probe cannot early-clear it.
        const nowBeforeMonotonic = yield* Effect.clockWith((clock) => clock.currentTimeMillis);
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          yield* failover.recordQuotaExhausted({
            instanceId: selection.instanceId,
            model: selection.model,
            resetAt: formatIso(nowBeforeMonotonic + 4 * 60 * 60 * 1_000),
          });
          yield* TestClock.adjust("2 minutes");
          const nowOnSecondHit = yield* Effect.clockWith((clock) => clock.currentTimeMillis);
          yield* failover.recordQuotaExhausted({
            instanceId: selection.instanceId,
            model: selection.model,
            resetAt: null,
          });
          // A lagging 0% probe stamped >60s after the first hit but <60s after the second hit
          // must not early-clear the preserved 4h cooldown.
          yield* Ref.update(providersRef, (providers) =>
            providers.map((provider) =>
              provider.instanceId === selection.instanceId
                ? {
                    ...provider,
                    usageLimits: makeLimits(
                      [{ id: "3p-5h", usedPercent: 0 }],
                      formatIso(nowOnSecondHit + 5_000),
                    ),
                  }
                : provider,
            ),
          );
          assert.equal(
            (yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }))
              ?.toInstanceId,
            ProviderInstanceId.make("antigravity_2"),
          );
          yield* TestClock.adjust("10 minutes");
          assert.equal(
            (yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }))
              ?.toInstanceId,
            ProviderInstanceId.make("antigravity_2"),
          );
          yield* TestClock.adjust("4 hours");
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));
        }).pipe(Effect.provide(makeFailoverLayer()));

        // Non-oauth-personal instances must never write cooldown entries that could leak across auth switches.
        const nowBeforeNonPersonal = yield* Effect.clockWith((clock) => clock.currentTimeMillis);
        yield* Ref.update(providersRef, (providers) =>
          providers.map((provider) =>
            provider.instanceId === selection.instanceId
              ? {
                  ...provider,
                  auth: { status: "authenticated", type: "gemini-api-key" },
                }
              : provider,
          ),
        );
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          yield* failover.recordQuotaExhausted({
            instanceId: selection.instanceId,
            model: selection.model,
            resetAt: formatIso(nowBeforeNonPersonal + 2 * 60 * 60 * 1_000),
          });
        }).pipe(Effect.provide(makeFailoverLayer()));
        yield* Ref.update(providersRef, (providers) =>
          providers.map((provider) =>
            provider.instanceId === selection.instanceId
              ? {
                  ...provider,
                  auth: {
                    status: "authenticated",
                    type: "oauth-personal",
                    email: "carol@example.com",
                  },
                }
              : provider,
          ),
        );
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));
        }).pipe(Effect.provide(makeFailoverLayer()));

        // Corrupt JSON on disk falls back gracefully to an empty map without failing startup.
        yield* fs.writeFileString(cooldownsFilePath, "{corrupt-json");
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));
        }).pipe(Effect.provide(makeFailoverLayer()));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "propagates fiber interruption instead of swallowing it during cooldown disk reads and writes",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const realFs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const baseDir = yield* realFs.makeTempDirectoryScoped({
          prefix: "t3-agy-failover-interrupt-",
        });
        const providersRef = yield* Ref.make<ReadonlyArray<ServerProvider>>([
          makeAntigravityProvider("antigravity", {
            auth: { status: "authenticated", type: "oauth-personal", email: "alice@example.com" },
          }),
          makeAntigravityProvider("antigravity_2", {
            auth: { status: "authenticated", type: "oauth-personal", email: "backup@example.com" },
          }),
        ]);
        const configLayer = ServerConfig.layerTest(process.cwd(), baseDir).pipe(
          Layer.provideMerge(NodeServices.layer),
        );
        const stateDir = yield* Effect.map(
          ServerConfig.ServerConfig,
          (config) => config.stateDir,
        ).pipe(Effect.provide(configLayer));
        const cooldownsFilePath = path.join(stateDir, "antigravity-quota-cooldowns.json");
        const initialProviders = yield* Ref.get(providersRef);

        const writeEntered = yield* Deferred.make<void>();
        const blockingWriteFs: FileSystem.FileSystem = {
          ...realFs,
          writeFileString: (...args) =>
            args[0].endsWith("contents.tmp")
              ? Deferred.succeed(writeEntered, undefined).pipe(Effect.andThen(Effect.never))
              : realFs.writeFileString(...args),
        };
        const writeLayer = AntigravityFailover.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              makeRegistryLayer(providersRef),
              ServerSettingsService.layerTest(settingsForProviders(initialProviders)),
              configLayer,
              Layer.succeed(FileSystem.FileSystem, blockingWriteFs),
            ),
          ),
        );
        const writeCompleted = yield* Ref.make(false);
        const writeFiber = yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          yield* failover.recordQuotaExhausted({
            instanceId: ProviderInstanceId.make("antigravity"),
            model: "claude-opus-5-5",
            resetAt: FUTURE_RESET,
          });
          yield* Ref.set(writeCompleted, true);
        }).pipe(Effect.provide(writeLayer), Effect.forkChild);
        yield* Deferred.await(writeEntered);
        yield* Fiber.interrupt(writeFiber);
        const writeExit = yield* Fiber.await(writeFiber);
        assert.isTrue(Exit.isFailure(writeExit) && Cause.hasInterruptsOnly(writeExit.cause));
        assert.isFalse(yield* Ref.get(writeCompleted));

        yield* realFs.makeDirectory(stateDir, { recursive: true });
        yield* realFs.writeFileString(cooldownsFilePath, '{"version":1,"entries":{}}');
        const readEntered = yield* Deferred.make<void>();
        const blockingReadFs: FileSystem.FileSystem = {
          ...realFs,
          readFileString: (...args) =>
            args[0] === cooldownsFilePath
              ? Deferred.succeed(readEntered, undefined).pipe(Effect.andThen(Effect.never))
              : realFs.readFileString(...args),
        };
        const readLayer = AntigravityFailover.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              makeRegistryLayer(providersRef),
              ServerSettingsService.layerTest(settingsForProviders(initialProviders)),
              configLayer,
              Layer.succeed(FileSystem.FileSystem, blockingReadFs),
            ),
          ),
        );
        const readCompleted = yield* Ref.make(false);
        const readFiber = yield* Effect.gen(function* () {
          yield* AntigravityFailover.AntigravityFailover;
          yield* Ref.set(readCompleted, true);
        }).pipe(Effect.provide(readLayer), Effect.forkChild);
        yield* Deferred.await(readEntered);
        yield* Fiber.interrupt(readFiber);
        const readExit = yield* Fiber.await(readFiber);
        assert.isTrue(Exit.isFailure(readExit) && Cause.hasInterruptsOnly(readExit.cause));
        assert.isFalse(yield* Ref.get(readCompleted));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "combines SQLite active load, in-flight reservations, seeded monotonic LRU, and side-effect-free inspect mode",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const sql = yield* SqlClient.SqlClient;
        const providersRef = yield* Ref.make<ReadonlyArray<ServerProvider>>([
          makeAntigravityProvider("antigravity", {
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
          }),
          makeAntigravityProvider("antigravity_3", {
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
          }),
          makeAntigravityProvider("antigravity_4", {
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
          }),
        ]);

        // Seed SQLite provider sessions so antigravity_2 looks newer than antigravity_3 at startup,
        // and seed an active run on antigravity_3.
        yield* sql`
          INSERT INTO orchestration_v2_projection_provider_sessions (
            provider_session_id, thread_id, provider, driver, provider_instance_id, status, model, updated_at, payload_json
          ) VALUES
            ('sess-2', 'thread-2', 'antigravity', 'antigravity', 'antigravity_2', 'ready', 'gemini-4-neon', '2026-11-21T11:50:00.000Z', '{}'),
            ('sess-3', 'thread-3', 'antigravity', 'antigravity', 'antigravity_3', 'ready', 'gemini-4-neon', '2026-11-21T10:00:00.000Z', '{}')
        `;
        yield* sql`
          INSERT INTO orchestration_v2_projection_runs (
            run_id, thread_id, ordinal, provider, provider_instance_id, provider_thread_id, status, requested_at, completed_at, payload_json
          ) VALUES
            ('run-3', 'thread-3', 1, 'antigravity', 'antigravity_3', NULL, 'running', '2026-11-21T11:59:00.000Z', NULL, '{}')
        `;

        let sqlQueries = 0;
        const countingSql = new Proxy(sql, {
          apply(target, thisArg, argArray) {
            sqlQueries += 1;
            return Reflect.apply(target, thisArg, argArray);
          },
        });
        const initialProviders = yield* Ref.get(providersRef);
        const failoverLayer = AntigravityFailover.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              makeRegistryLayer(providersRef),
              ServerSettingsService.layerTest(settingsForProviders(initialProviders)),
              Layer.succeed(SqlClient.SqlClient, countingSql),
            ),
          ),
        );

        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          const selection = {
            instanceId: ProviderInstanceId.make("antigravity"),
            model: "gemini-4-neon",
          };

          // Startup ran 1 LRU seed query; healthy preflight executes 0 SQL queries (Option A).
          const queriesAfterStartup = sqlQueries;
          assert.equal(queriesAfterStartup, 1);
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));
          assert.equal(sqlQueries, queriesAfterStartup);

          // Exhaust current -> antigravity_4 has 0 load & no prior session, so it wins first.
          yield* Ref.update(providersRef, (providers) =>
            providers.map((provider) =>
              provider.instanceId === selection.instanceId
                ? { ...provider, usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]) }
                : provider,
            ),
          );
          const pick1 = yield* failover.preflightSelection({ projectId: PROJECT_ID, selection });
          assert.equal(pick1?.toInstanceId, ProviderInstanceId.make("antigravity_4"));
          assert.equal(sqlQueries, queriesAfterStartup + 1);

          // While pick1's reservation is held, antigravity_4 (in-flight load 1) and antigravity_3
          // (DB load 1) are both busy -> pick2 lands on antigravity_2 (load 0).
          const pick2 = yield* failover.preflightSelection({ projectId: PROJECT_ID, selection });
          assert.equal(pick2?.toInstanceId, ProviderInstanceId.make("antigravity_2"));

          yield* pick1?.releaseReservation ?? Effect.void;
          yield* pick2?.releaseReservation ?? Effect.void;
          yield* sql`DELETE FROM orchestration_v2_projection_runs WHERE run_id = 'run-3'`;

          // All 3 now have load 0; LRU order is antigravity_3 (seeded oldest) < antigravity_4 < antigravity_2.
          // `inspect: true` must not query active-load SQL, mutate LRU, or create reservations.
          const queriesBeforeInspect = sqlQueries;
          const inspect1 = yield* failover.nextFailoverSelection({
            projectId: PROJECT_ID,
            selection,
            triedInstanceIds: new Set(),
            inspect: true,
          });
          const inspect2 = yield* failover.nextFailoverSelection({
            projectId: PROJECT_ID,
            selection,
            triedInstanceIds: new Set(),
            inspect: true,
          });
          assert.equal(sqlQueries, queriesBeforeInspect);
          assert.equal(inspect1?.toInstanceId, ProviderInstanceId.make("antigravity_2"));
          assert.equal(inspect2?.toInstanceId, ProviderInstanceId.make("antigravity_2"));
          assert.isUndefined(inspect1?.releaseReservation);

          // Non-inspect selections at the same TestClock instant rotate monotonically via LRU.
          const rot1 = yield* failover.nextFailoverSelection({
            projectId: PROJECT_ID,
            selection,
            triedInstanceIds: new Set(),
          });
          yield* rot1?.releaseReservation ?? Effect.void;
          const rot2 = yield* failover.nextFailoverSelection({
            projectId: PROJECT_ID,
            selection,
            triedInstanceIds: new Set(),
          });
          yield* rot2?.releaseReservation ?? Effect.void;
          const rot3 = yield* failover.nextFailoverSelection({
            projectId: PROJECT_ID,
            selection,
            triedInstanceIds: new Set(),
          });
          yield* rot3?.releaseReservation ?? Effect.void;
          assert.deepEqual(
            [rot1?.toInstanceId, rot2?.toInstanceId, rot3?.toInstanceId],
            [
              ProviderInstanceId.make("antigravity_3"),
              ProviderInstanceId.make("antigravity_4"),
              ProviderInstanceId.make("antigravity_2"),
            ],
          );
        }).pipe(Effect.provide(failoverLayer));
      }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect(
    "auto-clears stale Ultra gemini and gemini-carbon cooldowns on layer startup including warm-ACP races while preserving valid locks on disk",
    () =>
      Effect.gen(function* () {
        const bootNowMs = Date.parse("2026-12-08T09:00:00.000Z");
        yield* TestClock.setTime(bootNowMs);
        const { fs, path, configLayer, cooldownsFilePath } = yield* makeCooldownConfig(
          process.cwd(),
          "t3-agy-failover-boot-sweep-",
        );

        const models = [
          makeAntigravityModel("gemini-4-neon", ["low", "medium", "high", "xhigh"]),
          makeAntigravityModel("gemini-4-carbon", ["low", "medium", "high"]),
          makeAntigravityModel("claude-opus-5-5", ["low", "medium", "high"]),
        ];
        const checkedAt = "2026-12-08T08:58:00.000Z";
        const fiveHourResetsAt = "2026-12-08T13:58:00.000Z";
        const ultraWkResetsAt = "2026-12-12T10:00:00.000Z";
        const ultraCycleStartMs = Date.parse("2026-12-05T10:00:00.000Z");
        const validWkResetsAt = "2026-12-10T10:00:00.000Z";

        const antigravity = makeAntigravityProvider("antigravity", {
          models,
          usageLimits: makeLimits(
            [
              {
                id: "gemini-5h",
                usedPercent: 12,
                resetsAt: fiveHourResetsAt,
                windowDurationMins: 5 * 60,
              },
              {
                id: "gemini-weekly",
                usedPercent: 41.7,
                resetsAt: ultraWkResetsAt,
                windowDurationMins: 7 * 24 * 60,
              },
              {
                id: "3p-5h",
                usedPercent: 0,
                resetsAt: fiveHourResetsAt,
                windowDurationMins: 5 * 60,
              },
              {
                id: "3p-weekly",
                usedPercent: 10,
                resetsAt: ultraWkResetsAt,
                windowDurationMins: 7 * 24 * 60,
              },
            ],
            checkedAt,
          ),
        });
        const antigravity20 = makeAntigravityProvider("antigravity_20", {
          models,
          usageLimits: makeLimits(
            [
              {
                id: "gemini-5h",
                usedPercent: 0,
                resetsAt: fiveHourResetsAt,
                windowDurationMins: 5 * 60,
              },
              {
                id: "gemini-weekly",
                usedPercent: 0.06,
                resetsAt: ultraWkResetsAt,
                windowDurationMins: 7 * 24 * 60,
              },
              {
                id: "3p-5h",
                usedPercent: 0,
                resetsAt: fiveHourResetsAt,
                windowDurationMins: 5 * 60,
              },
              {
                id: "3p-weekly",
                usedPercent: 0,
                resetsAt: ultraWkResetsAt,
                windowDurationMins: 7 * 24 * 60,
              },
            ],
            checkedAt,
          ),
        });
        const antigravity15 = makeAntigravityProvider("antigravity_15", {
          models,
          usageLimits: makeLimits(
            [
              {
                id: "gemini-5h",
                usedPercent: 12.34,
                resetsAt: fiveHourResetsAt,
                windowDurationMins: 5 * 60,
              },
              {
                id: "gemini-weekly",
                usedPercent: 99.49,
                resetsAt: validWkResetsAt,
                windowDurationMins: 7 * 24 * 60,
              },
              {
                id: "3p-5h",
                usedPercent: 12.34,
                resetsAt: fiveHourResetsAt,
                windowDurationMins: 5 * 60,
              },
              {
                id: "3p-weekly",
                usedPercent: 99.49,
                resetsAt: validWkResetsAt,
                windowDurationMins: 7 * 24 * 60,
              },
            ],
            checkedAt,
          ),
        });

        const providers = [antigravity, antigravity20, antigravity15];
        const providersRef = yield* Ref.make<ReadonlyArray<ServerProvider>>(providers);

        const staleUltraEntry = {
          recordedAtMs: Date.parse("2026-12-05T09:30:00.000Z"),
          untilMs: Date.parse("2026-12-10T10:00:00.000Z"),
          accountEmail: "antigravity@example.com",
        };
        const warmAcpRaceEntry = {
          // Recorded ~52s AFTER new weekly cycle started on Dec 5, with old cycle's Dec 8 reset.
          recordedAtMs: ultraCycleStartMs + 52_000,
          untilMs: Date.parse("2026-12-08T18:00:00.000Z"),
          accountEmail: "antigravity_20@example.com",
        };
        const validFractionalEntry = {
          recordedAtMs: Date.parse(checkedAt) - 110 * 60_000,
          untilMs: Date.parse(validWkResetsAt),
          accountEmail: "antigravity_15@example.com",
        };
        const validClaudeEntry = {
          recordedAtMs: Date.parse(checkedAt) - 110 * 60_000,
          untilMs: Date.parse(validWkResetsAt),
          accountEmail: "antigravity_15@example.com",
        };

        const seededEntries = {
          [AntigravityFailover.antigravityCooldownKey(antigravity.instanceId, "gemini-4-neon")]:
            staleUltraEntry,
          [AntigravityFailover.antigravityCooldownKey(antigravity.instanceId, "gemini-4-carbon")]:
            staleUltraEntry,
          [AntigravityFailover.antigravityCooldownKey(antigravity20.instanceId, "gemini-4-neon")]:
            warmAcpRaceEntry,
          [AntigravityFailover.antigravityCooldownKey(antigravity20.instanceId, "gemini-4-carbon")]:
            warmAcpRaceEntry,
          [AntigravityFailover.antigravityCooldownKey(antigravity15.instanceId, "gemini-4-neon")]:
            validFractionalEntry,
          [AntigravityFailover.antigravityCooldownKey(antigravity15.instanceId, "claude-opus-5-5")]:
            validClaudeEntry,
        };
        yield* fs.makeDirectory(path.dirname(cooldownsFilePath), {
          recursive: true,
        });
        yield* fs.writeFileString(
          cooldownsFilePath,
          `${JSON.stringify({ version: 1, entries: seededEntries }, null, 2)}\n`,
        );

        const failoverLayer = AntigravityFailover.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              makeRegistryLayer(providersRef),
              ServerSettingsService.layerTest(settingsForProviders(providers)),
              configLayer,
            ),
          ),
        );

        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;

          // Layer startup alone sweeps stale gemini + gemini-carbon locks and persists removal to disk.
          const persistedOnBoot = yield* readPersistedCooldowns(fs, cooldownsFilePath);
          assert.deepEqual(Object.keys(persistedOnBoot.entries).toSorted(), [
            AntigravityFailover.antigravityCooldownKey(antigravity15.instanceId, "claude-opus-5-5"),
            AntigravityFailover.antigravityCooldownKey(antigravity15.instanceId, "gemini-4-neon"),
          ]);
          assert.deepEqual(
            persistedOnBoot.entries[
              AntigravityFailover.antigravityCooldownKey(antigravity15.instanceId, "gemini-4-neon")
            ],
            validFractionalEntry,
          );
          assert.deepEqual(
            persistedOnBoot.entries[
              AntigravityFailover.antigravityCooldownKey(
                antigravity15.instanceId,
                "claude-opus-5-5",
              )
            ],
            validClaudeEntry,
          );

          // Both cleared Ultra accounts can serve gemini-4-neon and gemini-4-carbon without failover.
          for (const instanceId of [antigravity.instanceId, antigravity20.instanceId]) {
            for (const model of ["gemini-4-neon", "gemini-4-carbon"] as const) {
              assert.isNull(
                yield* failover.preflightSelection({
                  projectId: PROJECT_ID,
                  selection: { instanceId, model },
                }),
              );
            }
          }

          // Valid antigravity_15 locks stay active and fail over to the lowest-usage cleared account.
          assert.equal(
            (yield* failover.preflightSelection({
              projectId: PROJECT_ID,
              selection: { instanceId: antigravity15.instanceId, model: "gemini-4-neon" },
            }))?.toInstanceId,
            antigravity20.instanceId,
          );
          assert.equal(
            (yield* failover.preflightSelection({
              projectId: PROJECT_ID,
              selection: { instanceId: antigravity15.instanceId, model: "claude-opus-5-5" },
            }))?.toInstanceId,
            antigravity20.instanceId,
          );
        }).pipe(Effect.provide(failoverLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "retains initialRecordedAtMs across shorter hits so 7d-clamped cooldowns stay locked on fresh weekly resets",
    () =>
      Effect.gen(function* () {
        const formatIso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
        const minuteMs = 60_000;
        const hourMs = 60 * minuteMs;
        const dayMs = 24 * hourMs;
        const t0 = NOW;
        yield* TestClock.setTime(t0);

        const { fs, configLayer, cooldownsFilePath } = yield* makeCooldownConfig(
          process.cwd(),
          "t3-agy-failover-r1b-monotonic-",
        );
        const providersRef = yield* Ref.make<ReadonlyArray<ServerProvider>>([
          makeAntigravityProvider("antigravity", {
            checkedAt: formatIso(t0 - 5 * minuteMs),
            usageLimits: {
              checkedAt: formatIso(t0 - 5 * minuteMs),
              windows: [],
              unavailable: { reason: "probeFailed" },
            },
          }),
          makeAntigravityProvider("antigravity_2", {
            checkedAt: formatIso(t0 - 5 * minuteMs),
            usageLimits: makeLimits(
              [{ id: "3p-5h", usedPercent: 10 }],
              formatIso(t0 - 5 * minuteMs),
            ),
          }),
        ]);
        const initialProviders = yield* Ref.get(providersRef);
        const makeFailoverLayer = () =>
          AntigravityFailover.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                makeRegistryLayer(providersRef),
                ServerSettingsService.layerTest(settingsForProviders(initialProviders)),
                configLayer,
              ),
            ),
          );

        const selection = {
          instanceId: ProviderInstanceId.make("antigravity"),
          model: "claude-opus-5-5",
        };
        const cooldownKey = AntigravityFailover.antigravityCooldownKey(
          selection.instanceId,
          selection.model,
        );

        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          yield* failover.recordQuotaExhausted({
            instanceId: selection.instanceId,
            model: selection.model,
            resetAt: formatIso(t0 + 10 * dayMs),
          });

          yield* TestClock.adjust("5 seconds");
          yield* failover.recordQuotaExhausted({
            instanceId: selection.instanceId,
            model: selection.model,
            resetAt: null,
          });

          const persistedAfterSecondHit = yield* readPersistedCooldowns(fs, cooldownsFilePath);
          assert.deepEqual(persistedAfterSecondHit.entries[cooldownKey], {
            untilMs: t0 + 7 * dayMs,
            recordedAtMs: t0 + 5_000,
            initialRecordedAtMs: t0,
            accountEmail: "antigravity@example.com",
          });

          yield* TestClock.adjust("2 minutes");
          const freshProbeMs = yield* Effect.clockWith((clock) => clock.currentTimeMillis);
          const freshProbeIso = formatIso(freshProbeMs);
          yield* Ref.update(providersRef, (providers) =>
            providers.map((provider) =>
              provider.instanceId === selection.instanceId
                ? {
                    ...provider,
                    checkedAt: freshProbeIso,
                    usageLimits: makeLimits(
                      [
                        {
                          id: "3p-5h",
                          usedPercent: 10,
                          resetsAt: formatIso(freshProbeMs + 5 * hourMs),
                          windowDurationMins: 5 * 60,
                        },
                        {
                          id: "3p-weekly",
                          usedPercent: 15,
                          resetsAt: formatIso(freshProbeMs + 7 * dayMs),
                          windowDurationMins: 7 * 24 * 60,
                        },
                      ],
                      freshProbeIso,
                    ),
                  }
                : provider,
            ),
          );

          assert.equal(
            (yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }))
              ?.toInstanceId,
            ProviderInstanceId.make("antigravity_2"),
          );
        }).pipe(Effect.provide(makeFailoverLayer()));

        // Restarting also retains initialRecordedAtMs and keeps the 7d-clamped cooldown locked.
        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;
          const persistedAfterRestart = yield* readPersistedCooldowns(fs, cooldownsFilePath);
          assert.equal(persistedAfterRestart.entries[cooldownKey]?.initialRecordedAtMs, t0);
          assert.equal(persistedAfterRestart.entries[cooldownKey]?.recordedAtMs, t0 + 5_000);
          assert.equal(
            (yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }))
              ?.toInstanceId,
            ProviderInstanceId.make("antigravity_2"),
          );
        }).pipe(Effect.provide(makeFailoverLayer()));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "does not merge a new 2h cooldown into a stale pre-upgrade weekly cooldown during recordQuotaExhausted",
    () =>
      Effect.gen(function* () {
        const formatIso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
        const minuteMs = 60_000;
        const hourMs = 60 * minuteMs;
        const bootNowMs = Date.parse("2026-12-08T09:00:00.000Z");
        yield* TestClock.setTime(bootNowMs);

        const { fs, path, configLayer, cooldownsFilePath } = yield* makeCooldownConfig(
          process.cwd(),
          "t3-agy-failover-r1b-stale-merge-",
        );
        const staleRecordedAtMs = Date.parse("2026-12-05T09:30:00.000Z");
        const staleUntilMs = Date.parse("2026-12-10T10:00:00.000Z");
        const bootCheckedAt = "2026-12-08T08:58:00.000Z";
        const fiveHourResetsAt = "2026-12-08T13:00:00.000Z";
        const upgradedWkResetsAt = "2026-12-12T10:00:00.000Z";

        const providersRef = yield* Ref.make<ReadonlyArray<ServerProvider>>([
          makeAntigravityProvider("antigravity", {
            checkedAt: bootCheckedAt,
            usageLimits: makeLimits(
              [
                {
                  id: "gemini-5h",
                  usedPercent: 10,
                  resetsAt: fiveHourResetsAt,
                  windowDurationMins: 5 * 60,
                },
                {
                  id: "gemini-weekly",
                  usedPercent: 100,
                  resetsAt: "2026-12-10T10:00:00.000Z",
                  windowDurationMins: 7 * 24 * 60,
                },
              ],
              bootCheckedAt,
            ),
          }),
          makeAntigravityProvider("antigravity_2", {
            checkedAt: bootCheckedAt,
            usageLimits: makeLimits(
              [
                {
                  id: "gemini-5h",
                  usedPercent: 5,
                  resetsAt: fiveHourResetsAt,
                  windowDurationMins: 5 * 60,
                },
                {
                  id: "gemini-weekly",
                  usedPercent: 10,
                  resetsAt: upgradedWkResetsAt,
                  windowDurationMins: 7 * 24 * 60,
                },
              ],
              bootCheckedAt,
            ),
          }),
        ]);
        const initialProviders = yield* Ref.get(providersRef);
        const selection = {
          instanceId: ProviderInstanceId.make("antigravity"),
          model: "gemini-4-neon",
        };
        const cooldownKey = AntigravityFailover.antigravityCooldownKey(
          selection.instanceId,
          selection.model,
        );

        yield* fs.makeDirectory(path.dirname(cooldownsFilePath), { recursive: true });
        yield* fs.writeFileString(
          cooldownsFilePath,
          `${JSON.stringify(
            {
              version: 1,
              entries: {
                [cooldownKey]: {
                  recordedAtMs: staleRecordedAtMs,
                  untilMs: staleUntilMs,
                  accountEmail: "antigravity@example.com",
                },
              },
            },
            null,
            2,
          )}\n`,
        );

        const failoverLayer = AntigravityFailover.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              makeRegistryLayer(providersRef),
              ServerSettingsService.layerTest(settingsForProviders(initialProviders)),
              configLayer,
            ),
          ),
        );

        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;

          // Pre-upgrade weekly lock survived boot while weekly was 100% @ Dec 10.
          const persistedOnBoot = yield* readPersistedCooldowns(fs, cooldownsFilePath);
          assert.equal(persistedOnBoot.entries[cooldownKey]?.untilMs, staleUntilMs);

          // Simulate background Ultra-upgrade refresh (wk = 20% @ Dec 12, checkedAt > staleRecordedAtMs + 60s).
          const postUpgradeCheckedAt = "2026-12-08T08:59:00.000Z";
          yield* Ref.update(providersRef, (providers) =>
            providers.map((provider) =>
              provider.instanceId === selection.instanceId
                ? {
                    ...provider,
                    checkedAt: postUpgradeCheckedAt,
                    usageLimits: makeLimits(
                      [
                        {
                          id: "gemini-5h",
                          usedPercent: 5,
                          resetsAt: fiveHourResetsAt,
                          windowDurationMins: 5 * 60,
                        },
                        {
                          id: "gemini-weekly",
                          usedPercent: 20,
                          resetsAt: upgradedWkResetsAt,
                          windowDurationMins: 7 * 24 * 60,
                        },
                      ],
                      postUpgradeCheckedAt,
                    ),
                  }
                : provider,
            ),
          );

          // Without calling preflightSelection first, record a brand-new 2h cooldown.
          const expectedNewUntilMs = bootNowMs + 2 * hourMs;
          yield* failover.recordQuotaExhausted({
            instanceId: selection.instanceId,
            model: selection.model,
            resetAt: formatIso(expectedNewUntilMs),
          });

          const persistedAfterRecord = yield* readPersistedCooldowns(fs, cooldownsFilePath);
          assert.deepEqual(persistedAfterRecord.entries[cooldownKey], {
            untilMs: expectedNewUntilMs,
            recordedAtMs: bootNowMs,
            accountEmail: "antigravity@example.com",
          });

          // Past 60s grace with refreshed checkedAt, the new 2h lock stays active.
          yield* TestClock.adjust("2 minutes");
          const afterTwoMinutesIso = formatIso(
            yield* Effect.clockWith((clock) => clock.currentTimeMillis),
          );
          yield* Ref.update(providersRef, (providers) =>
            providers.map((provider) =>
              provider.instanceId === selection.instanceId
                ? {
                    ...provider,
                    checkedAt: afterTwoMinutesIso,
                    usageLimits: makeLimits(
                      [
                        {
                          id: "gemini-5h",
                          usedPercent: 5,
                          resetsAt: fiveHourResetsAt,
                          windowDurationMins: 5 * 60,
                        },
                        {
                          id: "gemini-weekly",
                          usedPercent: 20,
                          resetsAt: upgradedWkResetsAt,
                          windowDurationMins: 7 * 24 * 60,
                        },
                      ],
                      afterTwoMinutesIso,
                    ),
                  }
                : provider,
            ),
          );
          assert.equal(
            (yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }))
              ?.toInstanceId,
            ProviderInstanceId.make("antigravity_2"),
          );

          // Past 2h, the cooldown expires instead of remaining locked until Dec 10.
          yield* TestClock.adjust("2 hours");
          assert.isNull(yield* failover.preflightSelection({ projectId: PROJECT_ID, selection }));
        }).pipe(Effect.provide(failoverLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "preserves wildcard * cooldowns on boot sweep when provider reports an unscoped 0% window alongside a modelIds-scoped 100% window",
    () =>
      Effect.gen(function* () {
        const formatIso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
        const minuteMs = 60_000;
        const hourMs = 60 * minuteMs;
        const dayMs = 24 * hourMs;
        const bootNowMs = Date.parse("2026-12-08T09:00:00.000Z");
        yield* TestClock.setTime(bootNowMs);

        const { fs, path, configLayer, cooldownsFilePath } = yield* makeCooldownConfig(
          process.cwd(),
          "t3-agy-failover-r1e-wildcard-sweep-",
        );
        const checkedAt = formatIso(bootNowMs - minuteMs);
        const fiveHourResetsAt = formatIso(bootNowMs + 5 * hourMs);
        const models = [
          makeAntigravityModel("gemini-4-neon", ["low", "medium", "high", "xhigh"]),
          makeAntigravityModel("custom-model", ["low", "medium", "high"]),
        ];

        const antigravity = makeAntigravityProvider("antigravity", {
          models,
          checkedAt,
          usageLimits: {
            checkedAt,
            windows: [
              {
                id: "gemini-5h",
                kind: "session",
                label: "Gemini 5h",
                usedPercent: 0,
                resetsAt: fiveHourResetsAt,
                windowDurationMins: 5 * 60,
              },
              {
                id: "custom-model-5h",
                kind: "session",
                label: "Custom Model 5h",
                usedPercent: 100,
                resetsAt: fiveHourResetsAt,
                windowDurationMins: 5 * 60,
                modelIds: ["custom-model"],
              },
            ],
          },
        });
        const backup = makeAntigravityProvider("antigravity_2", {
          models,
          checkedAt,
          usageLimits: {
            checkedAt,
            windows: [
              {
                id: "gemini-5h",
                kind: "session",
                label: "Gemini 5h",
                usedPercent: 0,
                resetsAt: fiveHourResetsAt,
                windowDurationMins: 5 * 60,
              },
              {
                id: "custom-model-5h",
                kind: "session",
                label: "Custom Model 5h",
                usedPercent: 0,
                resetsAt: fiveHourResetsAt,
                windowDurationMins: 5 * 60,
                modelIds: ["custom-model"],
              },
            ],
          },
        });
        const providersRef = yield* Ref.make<ReadonlyArray<ServerProvider>>([antigravity, backup]);
        const initialProviders = yield* Ref.get(providersRef);

        const wildcardKey = AntigravityFailover.antigravityCooldownKey(
          antigravity.instanceId,
          "custom-model",
        );
        assert.equal(wildcardKey, `${antigravity.instanceId}\0*`);
        const seededWildcardEntry = {
          recordedAtMs: bootNowMs - 10 * minuteMs,
          untilMs: bootNowMs + 2 * dayMs,
          accountEmail: "antigravity@example.com",
        };

        yield* fs.makeDirectory(path.dirname(cooldownsFilePath), { recursive: true });
        yield* fs.writeFileString(
          cooldownsFilePath,
          `${JSON.stringify({ version: 1, entries: { [wildcardKey]: seededWildcardEntry } }, null, 2)}\n`,
        );

        const failoverLayer = AntigravityFailover.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              makeRegistryLayer(providersRef),
              ServerSettingsService.layerTest(settingsForProviders(initialProviders)),
              configLayer,
            ),
          ),
        );

        yield* Effect.gen(function* () {
          const failover = yield* AntigravityFailover.AntigravityFailover;

          const persistedOnBoot = yield* readPersistedCooldowns(fs, cooldownsFilePath);
          assert.deepEqual(Object.keys(persistedOnBoot.entries), [wildcardKey]);
          assert.deepEqual(persistedOnBoot.entries[wildcardKey], seededWildcardEntry);

          // Confirm the preserved wildcard cooldown also enforces failover in RAM even below 100%.
          yield* Ref.update(providersRef, (providers) =>
            providers.map((provider) =>
              provider.instanceId === antigravity.instanceId
                ? {
                    ...provider,
                    usageLimits: {
                      checkedAt,
                      windows: [
                        {
                          id: "gemini-5h",
                          kind: "session",
                          label: "Gemini 5h",
                          usedPercent: 0,
                          resetsAt: fiveHourResetsAt,
                          windowDurationMins: 5 * 60,
                        },
                        {
                          id: "custom-model-5h",
                          kind: "session",
                          label: "Custom Model 5h",
                          usedPercent: 99,
                          resetsAt: fiveHourResetsAt,
                          windowDurationMins: 5 * 60,
                          modelIds: ["custom-model"],
                        },
                      ],
                    },
                  }
                : provider,
            ),
          );
          assert.equal(
            (yield* failover.preflightSelection({
              projectId: PROJECT_ID,
              selection: { instanceId: antigravity.instanceId, model: "custom-model" },
            }))?.toInstanceId,
            backup.instanceId,
          );
        }).pipe(Effect.provide(failoverLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );
});

interface MockTurnOutcome {
  readonly behavior: "succeed" | "usage_limit" | "validation_required";
  readonly assistantText?: string;
  readonly verificationUrl?: GoogleAccountVerificationUrl;
  readonly pauseBeforeRunning?: {
    readonly onBeforeRunning: Deferred.Deferred<void>;
    readonly releaseRunning: Deferred.Deferred<void>;
  };
  readonly pause?: {
    readonly onStarted: Deferred.Deferred<void>;
    readonly release: Deferred.Deferred<void>;
  };
}

interface RecordedSessionOp {
  readonly op: "openSession" | "ensureThread" | "resumeThread";
  readonly instanceId: ProviderInstanceId;
  readonly initialNativeThreadId?: string | undefined;
  readonly nativeThreadId?: string | null | undefined;
  readonly providerThreadOwnerInstanceId?: ProviderInstanceId | undefined;
}

function makeFakeAntigravityAdapter(input: {
  readonly instanceId: ProviderInstanceId;
  readonly cwd: string;
  readonly outcomeForTurn: (turn: ProviderAdapter.ProviderAdapterV2TurnInput) => MockTurnOutcome;
  readonly recordedTurns: Array<{
    readonly instanceId: ProviderInstanceId;
    readonly threadId: ThreadId;
    readonly text: string;
    readonly model: string;
  }>;
  readonly recordedSessionOps?: Array<RecordedSessionOp>;
}): ProviderAdapter.ProviderAdapterV2["Service"] {
  const { instanceId, cwd, outcomeForTurn, recordedTurns, recordedSessionOps } = input;
  return {
    instanceId,
    driver: ANTIGRAVITY_DRIVER,
    getCapabilities: () => Effect.succeed(antigravityCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (openInput) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const sessionScope = yield* Effect.scope;
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        recordedSessionOps?.push({
          op: "openSession",
          instanceId,
          initialNativeThreadId: openInput.initialNativeThreadId,
        });
        return {
          instanceId,
          driver: ANTIGRAVITY_DRIVER,
          providerSessionId: openInput.providerSessionId,
          providerSession: {
            id: openInput.providerSessionId,
            driver: ANTIGRAVITY_DRIVER,
            providerInstanceId: instanceId,
            status: "ready",
            cwd,
            model: "gemini-4-neon",
            capabilities: antigravityCapabilities,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.fromQueue(events),
          ensureThread: ({ threadId }) =>
            Effect.sync(() => {
              const nativeId = `native:${instanceId}:${threadId}`;
              recordedSessionOps?.push({
                op: "ensureThread",
                instanceId,
                nativeThreadId: nativeId,
              });
              return {
                id: ProviderThreadId.make(`provider-thread:${instanceId}:${threadId}`),
                driver: ANTIGRAVITY_DRIVER,
                providerInstanceId: instanceId,
                providerSessionId: openInput.providerSessionId,
                appThreadId: threadId,
                ownerNodeId: null,
                nativeThreadRef: {
                  driver: ANTIGRAVITY_DRIVER,
                  nativeId,
                  strength: "strong" as const,
                },
                nativeConversationHeadRef: null,
                status: "idle" as const,
                firstRunOrdinal: null,
                lastRunOrdinal: null,
                handoffIds: [],
                forkedFrom: null,
                createdAt: now,
                updatedAt: now,
              };
            }),
          resumeThread: ({ providerThread }) =>
            Effect.sync(() => {
              recordedSessionOps?.push({
                op: "resumeThread",
                instanceId,
                nativeThreadId: providerThread.nativeThreadRef?.nativeId,
                providerThreadOwnerInstanceId: providerThread.providerInstanceId,
              });
              return providerThread;
            }),
          startTurn: (turn) =>
            Effect.gen(function* () {
              recordedTurns.push({
                instanceId,
                threadId: turn.threadId,
                text: turn.message.text,
                model: turn.modelSelection.model,
              });
              const turnId = ProviderTurnId.make(`turn:${instanceId}:${turn.attemptId}`);
              const outcome = outcomeForTurn(turn);
              const emitRunningAndOutcome = Effect.gen(function* () {
                yield* Queue.offer(events, {
                  type: "provider_turn.updated",
                  driver: ANTIGRAVITY_DRIVER,
                  providerTurn: {
                    id: turnId,
                    providerThreadId: turn.providerThread.id,
                    nodeId: turn.rootNodeId,
                    runAttemptId: turn.attemptId,
                    nativeTurnRef: null,
                    ordinal: turn.providerTurnOrdinal,
                    status: "running",
                    startedAt: now,
                    completedAt: null,
                  },
                });
                if (outcome.behavior === "succeed") {
                  const reply = outcome.assistantText ?? `Reply from ${instanceId}`;
                  const emitSuccess = Effect.gen(function* () {
                    yield* Queue.offer(events, {
                      type: "turn_item.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      turnItem: {
                        id: `item:assistant:${instanceId}:${turn.attemptId}` as never,
                        threadId: turn.threadId,
                        runId: turn.runId,
                        nodeId: turn.rootNodeId,
                        providerThreadId: turn.providerThread.id,
                        providerTurnId: turnId,
                        nativeItemRef: null,
                        parentItemId: null,
                        ordinal: turn.runOrdinal * 100 + 2,
                        status: "completed",
                        title: null,
                        startedAt: now,
                        completedAt: now,
                        updatedAt: now,
                        type: "assistant_message",
                        messageId: MessageId.make(`assistant:${instanceId}:${turn.attemptId}`),
                        text: reply,
                        streaming: false,
                      },
                    });
                    yield* Queue.offer(events, {
                      type: "provider_turn.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      providerTurn: {
                        id: turnId,
                        providerThreadId: turn.providerThread.id,
                        nodeId: turn.rootNodeId,
                        runAttemptId: turn.attemptId,
                        nativeTurnRef: null,
                        ordinal: turn.providerTurnOrdinal,
                        status: "completed",
                        startedAt: now,
                        completedAt: now,
                      },
                    });
                    yield* Queue.offer(events, {
                      type: "turn.terminal",
                      driver: ANTIGRAVITY_DRIVER,
                      providerThreadId: turn.providerThread.id,
                      providerTurnId: turnId,
                      runOrdinal: turn.runOrdinal,
                      status: "completed",
                      failure: null,
                      threadDisposition: "reusable",
                    });
                  });
                  if (outcome.pause !== undefined) {
                    const { onStarted, release } = outcome.pause;
                    yield* Deferred.succeed(onStarted, undefined);
                    yield* Deferred.await(release).pipe(
                      Effect.andThen(emitSuccess),
                      Effect.forkIn(sessionScope),
                    );
                  } else {
                    yield* emitSuccess;
                  }
                  return;
                }
                if (outcome.behavior === "usage_limit") {
                  const emitUsageLimit = Effect.gen(function* () {
                    yield* Queue.offer(events, {
                      type: "provider_turn.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      providerTurn: {
                        id: turnId,
                        providerThreadId: turn.providerThread.id,
                        nodeId: turn.rootNodeId,
                        runAttemptId: turn.attemptId,
                        nativeTurnRef: null,
                        ordinal: turn.providerTurnOrdinal,
                        status: "failed",
                        startedAt: now,
                        completedAt: now,
                      },
                    });
                    yield* Queue.offer(events, {
                      type: "turn.terminal",
                      driver: ANTIGRAVITY_DRIVER,
                      providerThreadId: turn.providerThread.id,
                      providerTurnId: turnId,
                      runOrdinal: turn.runOrdinal,
                      status: "failed",
                      threadDisposition: "reusable",
                      failureItemOrdinal: turn.runOrdinal * 100 + 5,
                      failure: makeProviderFailure({
                        class: "usage_limit",
                        message: "Individual quota reached",
                        code: "QUOTA_EXHAUSTED",
                        retryable: true,
                        resetAt: FUTURE_RESET,
                      }),
                    });
                  });
                  if (outcome.pause !== undefined) {
                    const { onStarted, release } = outcome.pause;
                    yield* Deferred.succeed(onStarted, undefined);
                    yield* Deferred.await(release).pipe(
                      Effect.andThen(emitUsageLimit),
                      Effect.forkIn(sessionScope),
                    );
                  } else {
                    yield* emitUsageLimit;
                  }
                  return;
                }
                yield* Queue.offer(events, {
                  type: "provider_turn.updated",
                  driver: ANTIGRAVITY_DRIVER,
                  providerTurn: {
                    id: turnId,
                    providerThreadId: turn.providerThread.id,
                    nodeId: turn.rootNodeId,
                    runAttemptId: turn.attemptId,
                    nativeTurnRef: null,
                    ordinal: turn.providerTurnOrdinal,
                    status: "failed",
                    startedAt: now,
                    completedAt: now,
                  },
                });
                yield* Queue.offer(events, {
                  type: "turn.terminal",
                  driver: ANTIGRAVITY_DRIVER,
                  providerThreadId: turn.providerThread.id,
                  providerTurnId: turnId,
                  runOrdinal: turn.runOrdinal,
                  status: "failed",
                  threadDisposition: "reusable",
                  failureItemOrdinal: turn.runOrdinal * 100 + 5,
                  failure: makeProviderFailure({
                    class: "permission_error",
                    message: "Verify your Google account to continue using Antigravity.",
                    code: "VALIDATION_REQUIRED",
                    retryable: false,
                    ...(outcome.verificationUrl === undefined
                      ? {}
                      : { verificationUrl: outcome.verificationUrl }),
                  }),
                });
              });
              if (outcome.pauseBeforeRunning !== undefined) {
                const { onBeforeRunning, releaseRunning } = outcome.pauseBeforeRunning;
                yield* Deferred.succeed(onBeforeRunning, undefined);
                yield* Deferred.await(releaseRunning).pipe(
                  Effect.andThen(emitRunningAndOutcome),
                  Effect.forkIn(sessionScope),
                );
                return;
              }
              yield* emitRunningAndOutcome;
            }),
          steerTurn: () => Effect.die("unused"),
          interruptTurn: () => Effect.void,
          respondToRuntimeRequest: () => Effect.die("unused"),
          readThreadSnapshot: () => Effect.die("unused"),
          rollbackThread: () => Effect.die("unused"),
          forkThread: () => Effect.die("unused"),
        };
      }),
  };
}

function makeIntegrationLayer(input: {
  readonly name: string;
  readonly cwd: string;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly providersRef?: Ref.Ref<ReadonlyArray<ServerProvider>>;
  readonly settings?: Partial<ServerSettings>;
  readonly outcomeFor: (
    instanceId: ProviderInstanceId,
    turn: ProviderAdapter.ProviderAdapterV2TurnInput,
  ) => MockTurnOutcome;
  readonly recordedTurns: Array<{
    readonly instanceId: ProviderInstanceId;
    readonly threadId: ThreadId;
    readonly text: string;
    readonly model: string;
  }>;
  readonly recordedSessionOps?: Array<RecordedSessionOp>;
  readonly databaseLayer?: NonNullable<
    Parameters<typeof ProviderReplayHarness.layerWithRegistry>[2]
  >["databaseLayer"];
  readonly serverConfigLayer?: Layer.Layer<
    ServerConfig.ServerConfig | FileSystem.FileSystem | Path.Path
  >;
  readonly wrapFailover?: (
    inner: AntigravityFailover.AntigravityFailoverShape,
  ) => AntigravityFailover.AntigravityFailoverShape;
  readonly wrapProjectionStore?: (
    store: ProjectionStore.ProjectionStoreV2Shape,
  ) => ProjectionStore.ProjectionStoreV2Shape;
  readonly runContinuationWorker?: boolean;
  readonly sweeps?: Map<string, Effect.Effect<void>>;
}) {
  const providersRef =
    input.providersRef ?? Ref.makeUnsafe<ReadonlyArray<ServerProvider>>(input.providers);
  const adapterMap = new Map(
    input.providers.map((provider) => [
      provider.instanceId,
      makeFakeAntigravityAdapter({
        instanceId: provider.instanceId,
        cwd: input.cwd,
        outcomeForTurn: (turn) => input.outcomeFor(provider.instanceId, turn),
        recordedTurns: input.recordedTurns,
        ...(input.recordedSessionOps === undefined
          ? {}
          : { recordedSessionOps: input.recordedSessionOps }),
      }),
    ]),
  );
  const layerAdapters = ProviderAdapterRegistry.layerFromAdapters([...adapterMap.values()]);
  const layerProviderRegistry = Layer.succeed(ProviderRegistry.ProviderRegistry, {
    getProviders: Ref.get(providersRef),
    refresh: () => Ref.get(providersRef),
    refreshInstance: () => Ref.get(providersRef),
    reloadSecretsAndRefresh: () => Ref.get(providersRef),
    applySecretAndRefresh: () => Ref.get(providersRef),
    refreshAfterUpdate: () => Ref.get(providersRef),
    refreshWorkspaceSnapshot: () => Ref.get(providersRef),
    invalidateModelCaches: () => Effect.void,
    refreshModelCatalog: Effect.void,
    getProviderMaintenanceCapabilitiesForInstance: () => Effect.die("unused"),
    setProviderMaintenanceActionState: () => Ref.get(providersRef),
    streamChanges: Stream.empty,
  });
  const layerSettings = ServerSettingsService.layerTest(
    settingsForProviders(input.providers, input.settings),
  );
  const layerDatabase = input.databaseLayer ?? SqlitePersistence.layerMemory;
  const baseFailover = AntigravityFailover.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        layerProviderRegistry,
        layerSettings,
        layerDatabase,
        ...(input.serverConfigLayer === undefined ? [] : [input.serverConfigLayer]),
      ),
    ),
  );
  const layerFailover =
    input.wrapFailover === undefined
      ? baseFailover
      : Layer.effect(
          AntigravityFailover.AntigravityFailover,
          Effect.map(AntigravityFailover.AntigravityFailover, input.wrapFailover),
        ).pipe(Layer.provide(baseFailover));
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
    { name: input.name },
    layerAdapters,
    {
      runEffectWorker: true,
      databaseLayer: layerDatabase,
      ...(input.runContinuationWorker === undefined
        ? {}
        : { runContinuationWorker: input.runContinuationWorker }),
      ...(input.wrapProjectionStore === undefined
        ? {}
        : { wrapProjectionStore: input.wrapProjectionStore }),
    },
  ).pipe(Layer.provide(layerFailover));
  const layerThreadMgmt = Layer.merge(
    layerOrchestrator,
    ThreadManagementService.layer.pipe(
      Layer.provide(layerOrchestrator),
      Layer.provide(layerSettings),
      Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
    ),
  );
  const layerMcp = OrchestratorMcpService.layer.pipe(
    Layer.provide(Layer.mock(ThreadLaunchService.ThreadLaunchService)({})),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
    Layer.provideMerge(layerThreadMgmt),
    Layer.provideMerge(layerFailover),
    Layer.provideMerge(layerSettings),
    Layer.provide(
      Layer.mergeAll(
        layerAdapters,
        layerProviderRegistry,
        Layer.mock(ProjectService.ProjectService)({}),
        Layer.mock(SecretRequests.SecretRequests)({}),
        Layer.mock(RemoteDelegation.RemoteDelegation)({}),
        Layer.mock(ScheduledTaskService.ScheduledTaskService)({}),
        NodeServices.layer,
        NodeCrypto.layer,
      ),
    ),
  );
  if (input.sweeps === undefined) {
    return layerMcp;
  }
  const sweeps = input.sweeps;
  const layerScheduler = Layer.succeed(Scheduler.Scheduler, {
    register: <E, R>(name: string, work: Effect.Effect<void, E, R>) =>
      Effect.gen(function* () {
        const context = yield* Effect.context<R>();
        sweeps.set(name, work.pipe(Effect.provideContext(context), Effect.orDie));
      }),
  });
  const layerRecovery = UsageLimitRecoveryWorker.layer.pipe(
    Layer.provide(layerScheduler),
    Layer.provide(ProjectionStore.layer.pipe(Layer.provide(layerDatabase))),
    Layer.provide(layerSettings),
    Layer.provide(layerThreadMgmt),
  );
  return Layer.merge(layerMcp, layerRecovery);
}

function makeCooldownConfig(cwd: string, prefix: string) {
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix });
    const configLayer = ServerConfig.layerTest(cwd, baseDir).pipe(
      Layer.provideMerge(NodeServices.layer),
      Layer.orDie,
    );
    const stateDir = yield* Effect.map(ServerConfig.ServerConfig, (config) => config.stateDir).pipe(
      Effect.provide(configLayer),
    );
    return {
      fs,
      path,
      baseDir,
      configLayer,
      cooldownsFilePath: path.join(stateDir, "antigravity-quota-cooldowns.json"),
    };
  });
}

function readPersistedCooldowns(fs: FileSystem.FileSystem, filePath: string) {
  return fs.readFileString(filePath).pipe(
    Effect.map(
      (raw) =>
        JSON.parse(raw) as {
          readonly version: number;
          readonly entries: Record<
            string,
            {
              readonly untilMs: number;
              readonly recordedAtMs: number;
              readonly initialRecordedAtMs?: number;
              readonly accountEmail?: string;
            }
          >;
        },
    ),
  );
}

describe("Antigravity auto-failover integration", () => {
  it.live(
    "chains multi-account failover on usage_limit with context handoff and without duplicating user messages",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("antigravity-failover-chain");
        const recordedTurns: Array<{
          readonly instanceId: ProviderInstanceId;
          readonly threadId: ThreadId;
          readonly text: string;
          readonly model: string;
        }> = [];
        const providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 40 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 50 }]),
          }),
          makeAntigravityProvider("antigravity_3", {
            displayName: "AGY-3",
            // Idle >1h expired token (`probeFailed`), still a valid failover candidate.
            usageLimits: {
              checkedAt: "2026-11-21T11:55:00.000Z",
              windows: [],
              unavailable: { reason: "probeFailed", message: "Expired access token" },
            },
          }),
        ];
        let turn1Done = false;
        const layer = makeIntegrationLayer({
          name: "antigravity-failover-chain",
          cwd,
          providers,
          recordedTurns,
          outcomeFor: (instanceId) => {
            if (!turn1Done) {
              turn1Done = true;
              return { behavior: "succeed", assistantText: "Initial context established." };
            }
            if (instanceId === ProviderInstanceId.make("antigravity")) {
              return { behavior: "usage_limit" };
            }
            if (instanceId === ProviderInstanceId.make("antigravity_2")) {
              return { behavior: "usage_limit" };
            }
            return { behavior: "succeed", assistantText: "Completed on AGY-3." };
          },
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadId = ThreadId.make("thread:antigravity-chain");

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-chain"),
            threadId,
            projectId: PROJECT_ID,
            title: "Chain test",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });

          const waitForEvent = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            orchestrator.streamDomainEvents.pipe(
              Stream.filter(predicate),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped,
            );

          // Turn 1 succeeds on antigravity so the thread has conversation history.
          const waitRun1 = yield* waitForEvent(
            (event) =>
              event.type === "run.updated" &&
              event.threadId === threadId &&
              event.payload.ordinal === 1 &&
              event.payload.status === "completed",
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-1"),
            threadId,
            messageId: MessageId.make("message:1"),
            text: "Remember the secret keyword PHOENIX.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Fiber.join(waitRun1);

          // Turn 2 hits usage_limit on antigravity -> fails over to antigravity_2 -> hits usage_limit -> succeeds on antigravity_3.
          const waitRun2 = yield* waitForEvent(
            (event) =>
              event.type === "run.updated" &&
              event.threadId === threadId &&
              event.payload.ordinal === 2 &&
              event.payload.status === "completed",
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-2"),
            threadId,
            messageId: MessageId.make("message:2"),
            text: "Continue using the keyword.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Fiber.join(waitRun2);

          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(
            projection.thread.providerInstanceId,
            ProviderInstanceId.make("antigravity_3"),
          );
          const run2 = projection.runs.find((run) => run.ordinal === 2)!;
          assert.equal(run2.status, "completed");
          // User messages were never duplicated: exactly 2 user messages total (msg-1 and msg-2).
          assert.equal(projection.messages.filter((message) => message.role === "user").length, 2);
          // All 3 attempts are recorded persistently on run 2.
          const run2Attempts = projection.attempts
            .filter((attempt) => attempt.runId === run2.id)
            .map((attempt) => attempt.providerInstanceId);
          assert.deepEqual(run2Attempts, [
            ProviderInstanceId.make("antigravity"),
            ProviderInstanceId.make("antigravity_2"),
            ProviderInstanceId.make("antigravity_3"),
          ]);
          // The final turn on antigravity_3 received context handoff containing Turn 1's keyword.
          const finalTurn = recordedTurns.findLast(
            (turn) => turn.instanceId === ProviderInstanceId.make("antigravity_3"),
          );
          assert.isDefined(finalTurn);
          assert.include(finalTurn!.text, "PHOENIX");
          assert.include(finalTurn!.text, "Continue using the keyword.");
          // Earlier attempt's handoff was superseded so attempt 3 does not receive duplicate handoffs.
          const run2Handoffs = projection.contextHandoffs.filter(
            (handoff) => handoff.targetRunId === run2.id,
          );
          assert.isAtLeast(run2Handoffs.length, 2);
          assert.isTrue(run2Handoffs.some((handoff) => handoff.status === "superseded"));
        }).pipe(Effect.provide(layer));
      }),
  );

  it.live(
    "stops cleanly without infinite loop when all accounts exhaust quota or hit VALIDATION_REQUIRED",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("antigravity-failover-bounds");
        const recordedTurns: Array<{
          readonly instanceId: ProviderInstanceId;
          readonly threadId: ThreadId;
          readonly text: string;
          readonly model: string;
        }> = [];
        const providers = [
          makeAntigravityProvider("antigravity", { displayName: "AGY-1" }),
          makeAntigravityProvider("antigravity_2", { displayName: "AGY-2" }),
        ];

        // Case 1: All accounts hit usage_limit -> tries each once, then stops failed with notice.
        const exhaustedLayer = makeIntegrationLayer({
          name: "antigravity-all-exhausted",
          cwd,
          providers,
          recordedTurns,
          outcomeFor: () => ({ behavior: "usage_limit" }),
        });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadId = ThreadId.make("thread:all-exhausted");
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-exhausted"),
            threadId,
            projectId: PROJECT_ID,
            title: "All exhausted",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const waitExhaustedNotice = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "turn-item.updated" &&
                event.threadId === threadId &&
                event.payload.type === "system_notice" &&
                event.payload.message.includes(
                  "All available Antigravity accounts reached quota limits",
                ),
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-exhausted"),
            threadId,
            messageId: MessageId.make("message:exhausted"),
            text: "Do work",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Fiber.join(waitExhaustedNotice);
          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(projection.runs[0]?.status, "failed");
          assert.deepEqual(
            projection.attempts.map((attempt) => attempt.providerInstanceId),
            [ProviderInstanceId.make("antigravity"), ProviderInstanceId.make("antigravity_2")],
          );
          assert.isTrue(
            projection.turnItems.some(
              (item) =>
                item.type === "system_notice" &&
                item.message.includes("All available Antigravity accounts reached quota limits"),
            ),
          );
        }).pipe(Effect.provide(exhaustedLayer));

        // Case 2: Non-quota permanent error (VALIDATION_REQUIRED) -> stops immediately on attempt 1 and surfaces verificationUrl.
        const permanentTurns: typeof recordedTurns = [];
        const verificationUrl = GoogleAccountVerificationUrl.make(
          "https://accounts.google.com/v3/signin/continue?plt=failover-case2",
        );
        const permanentLayer = makeIntegrationLayer({
          name: "antigravity-validation-required",
          cwd,
          providers,
          recordedTurns: permanentTurns,
          outcomeFor: () => ({ behavior: "validation_required", verificationUrl }),
        });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadId = ThreadId.make("thread:validation-required");
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-validation"),
            threadId,
            projectId: PROJECT_ID,
            title: "Validation required",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const waitFailed = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === threadId &&
                event.payload.status === "failed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-validation"),
            threadId,
            messageId: MessageId.make("message:validation"),
            text: "Do work",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Fiber.join(waitFailed);
          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(projection.runs[0]?.status, "failed");
          assert.deepEqual(
            projection.attempts.map((attempt) => attempt.providerInstanceId),
            [ProviderInstanceId.make("antigravity")],
          );
          assert.isFalse(
            projection.turnItems.some(
              (item) =>
                item.type === "system_notice" &&
                item.message.includes("All available Antigravity accounts reached quota limits"),
            ),
          );
          const errorItem = projection.turnItems.find((item) => item.type === "error");
          assert.equal(errorItem?.type, "error");
          if (errorItem?.type === "error") {
            assert.equal(errorItem.title, "Verification required");
            assert.equal(errorItem.failure?.class, "permission_error");
            assert.equal(errorItem.failure?.code, "VALIDATION_REQUIRED");
            assert.equal(errorItem.failure?.retryable, false);
            assert.equal(errorItem.failure?.verificationUrl, verificationUrl);
          }
        }).pipe(Effect.provide(permanentLayer));
      }),
  );

  it.live(
    "applies pre-flight routing and runtime failover to delegated subagents without failing the parent task prematurely",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("antigravity-subagent-failover");
        const recordedTurns: Array<{
          readonly instanceId: ProviderInstanceId;
          readonly threadId: ThreadId;
          readonly text: string;
          readonly model: string;
        }> = [];
        const providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            // 3p (Claude) is 100% exhausted on AGY-1; Gemini is still available.
            usageLimits: makeLimits([
              { id: "3p-5h", usedPercent: 100 },
              { id: "gemini-5h", usedPercent: 10 },
            ]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 20 }]),
          }),
          makeAntigravityProvider("antigravity_3", {
            displayName: "AGY-3",
            usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 50 }]),
          }),
        ];
        const parentThreadId = ThreadId.make("thread:parent-design-failover");
        const layer = makeIntegrationLayer({
          name: "antigravity-subagent-failover",
          cwd,
          providers,
          settings: {
            agentRoleModels: {
              design: {
                instanceId: ProviderInstanceId.make("antigravity"),
                model: "claude-opus-5-5",
              },
            },
          },
          recordedTurns,
          outcomeFor: (instanceId, turn) => {
            if (turn.threadId === parentThreadId) {
              return { behavior: "succeed", assistantText: "Parent running." };
            }
            // Pre-flight should skip exhausted AGY-1 and start on AGY-2; AGY-2 then hits runtime quota -> fails over to AGY-3.
            if (instanceId === ProviderInstanceId.make("antigravity_2")) {
              return { behavior: "usage_limit" };
            }
            return { behavior: "succeed", assistantText: "Design completed on AGY-3." };
          },
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-parent"),
            threadId: parentThreadId,
            projectId: PROJECT_ID,
            title: "Parent",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          // Put parent in an active run so delegateTask can attach to it.
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:parent"),
            text: "Delegate design",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:antigravity-failover"),
            requestNamespace: "provider-session:antigravity-failover",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:antigravity-failover",
              providerInstanceId: ProviderInstanceId.make("antigravity"),
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };
          const waitSubagentDone = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "subagent.updated" &&
                event.threadId === parentThreadId &&
                (event.payload.status === "completed" || event.payload.status === "failed"),
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const delegated = yield* mcp.delegateTask(scope, {
            role: "design",
            task: "Design the failover card.",
            mode: "async",
            clientRequestId: "req-design-1",
          });
          // Pre-flight routed the child directly away from exhausted AGY-1 to AGY-2.
          assert.equal(delegated.providerInstanceId, ProviderInstanceId.make("antigravity_2"));
          assert.isNotNull(delegated.childThreadId);
          const childThreadId = delegated.childThreadId!;

          yield* Fiber.join(waitSubagentDone);

          const childProjection = yield* orchestrator.getThreadProjection(childThreadId);
          assert.equal(childProjection.runs[0]?.status, "completed");
          assert.deepEqual(
            childProjection.attempts.map((attempt) => attempt.providerInstanceId),
            [ProviderInstanceId.make("antigravity_2"), ProviderInstanceId.make("antigravity_3")],
          );
          const parentProjection = yield* orchestrator.getThreadProjection(parentThreadId);
          const subagent = parentProjection.subagents.find((task) => task.id === delegated.taskId);
          assert.equal(subagent?.status, "completed");
          assert.include(subagent?.result ?? "", "Design completed on AGY-3.");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.live(
    "pre-flight routes main thread messages directly to an available Antigravity account when the selected one is 100% exhausted",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("antigravity-main-preflight");
        const recordedTurns: Array<{
          readonly instanceId: ProviderInstanceId;
          readonly threadId: ThreadId;
          readonly text: string;
          readonly model: string;
        }> = [];
        const providers = [
          makeAntigravityProvider("antigravity", {
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 15 }]),
          }),
        ];
        const layer = makeIntegrationLayer({
          name: "antigravity-main-preflight",
          cwd,
          providers,
          recordedTurns,
          outcomeFor: () => ({ behavior: "succeed", assistantText: "Handled on AGY-2." }),
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadId = ThreadId.make("thread:main-preflight");

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-preflight"),
            threadId,
            projectId: PROJECT_ID,
            title: "Main preflight",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const waitCompleted = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === threadId &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-preflight"),
            threadId,
            messageId: MessageId.make("message:preflight"),
            text: "Run immediately on backup",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Fiber.join(waitCompleted);

          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(projection.runs[0]?.status, "completed");
          assert.equal(
            projection.runs[0]?.providerInstanceId,
            ProviderInstanceId.make("antigravity_2"),
          );
          assert.equal(recordedTurns.length, 1);
          assert.equal(recordedTurns[0]?.instanceId, ProviderInstanceId.make("antigravity_2"));
        }).pipe(Effect.provide(layer));
      }),
  );

  it.live(
    "holds delegate_task(mode: wait) open during runtime failover and does not let autoArmLimitRecovery snooze the switched thread",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("antigravity-wait-failover");
        const recordedTurns: Array<{
          readonly instanceId: ProviderInstanceId;
          readonly threadId: ThreadId;
          readonly text: string;
          readonly model: string;
        }> = [];
        const providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 20 }]),
          }),
        ];
        const parentThreadId = ThreadId.make("thread:parent-wait");
        const layer = makeIntegrationLayer({
          name: "antigravity-wait-failover",
          cwd,
          providers,
          recordedTurns,
          outcomeFor: (instanceId, turn) => {
            if (turn.threadId === parentThreadId) {
              return { behavior: "succeed", assistantText: "Parent running." };
            }
            return instanceId === ProviderInstanceId.make("antigravity")
              ? { behavior: "usage_limit" }
              : { behavior: "succeed", assistantText: "Wait-mode child completed on AGY-2." };
          },
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-parent-wait"),
            threadId: parentThreadId,
            projectId: PROJECT_ID,
            title: "Parent wait",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-parent-wait"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:parent-wait"),
            text: "Delegate wait child",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:antigravity-wait-failover"),
            requestNamespace: "provider-session:antigravity-wait-failover",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:antigravity-wait-failover",
              providerInstanceId: ProviderInstanceId.make("antigravity"),
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };

          const waited = yield* mcp.delegateTask(scope, {
            task: "Finish in wait mode across failover.",
            mode: "wait",
            timeoutMs: 15_000,
            clientRequestId: "req-wait-failover",
          });
          assert.equal(waited.status, "completed");
          assert.equal(waited.workState, "result_available");
          assert.include(waited.summary ?? "", "Wait-mode child completed on AGY-2.");
          assert.isNotNull(waited.childThreadId);

          const childProjection = yield* orchestrator.getThreadProjection(waited.childThreadId!);
          const childRun = childProjection.runs[0]!;
          assert.equal(childRun.status, "completed");
          assert.deepEqual(
            childProjection.attempts.map((attempt) => attempt.providerInstanceId),
            [ProviderInstanceId.make("antigravity"), ProviderInstanceId.make("antigravity_2")],
          );

          // A late autoArmLimitRecovery call for the failed-over run must be ignored.
          yield* orchestrator.autoArmLimitRecovery({
            commandId: CommandId.make("late-auto-arm"),
            threadId: waited.childThreadId!,
            limitRecovery: {
              runId: childRun.id,
              resetAt: FUTURE_RESET,
              autoResume: true,
              snooze: true,
            },
          });
          const afterLateArm = yield* orchestrator.getThreadProjection(waited.childThreadId!);
          assert.isNull(afterLateArm.thread.limitRecovery ?? null);
          assert.isNull(afterLateArm.thread.snoozedUntil ?? null);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "keeps healthy explicitly selected Antigravity account during pre-flight and routes exhausted or cooldown accounts to backup",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-explicit-preflight");
        const recordedTurns: Array<{
          readonly instanceId: ProviderInstanceId;
          readonly threadId: ThreadId;
          readonly text: string;
          readonly model: string;
        }> = [];
        const agy1 = ProviderInstanceId.make("antigravity");
        const agy2 = ProviderInstanceId.make("antigravity_2");
        const initialProviders = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([
              { id: "3p-5h", usedPercent: 85 },
              { id: "gemini-5h", usedPercent: 10 },
            ]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 0 }]),
          }),
        ];
        const providersRef = yield* Ref.make<ReadonlyArray<ServerProvider>>(initialProviders);
        const parentThreadId = ThreadId.make("thread:parent-explicit-preflight");
        const parentStarted = yield* Deferred.make<void>();
        const releaseParent = yield* Deferred.make<void>();
        const layer = makeIntegrationLayer({
          name: "antigravity-explicit-preflight",
          cwd,
          providers: initialProviders,
          providersRef,
          settings: {
            agentRoleModels: {
              design: {
                instanceId: agy1,
                model: "claude-opus-5-5",
              },
            },
          },
          recordedTurns,
          outcomeFor: (_instanceId, turn) =>
            turn.threadId === parentThreadId
              ? {
                  behavior: "succeed",
                  assistantText: "Parent running.",
                  pause: { onStarted: parentStarted, release: releaseParent },
                }
              : { behavior: "succeed", assistantText: "Done." },
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
          const failover = yield* AntigravityFailover.AntigravityFailover;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-parent-preflight"),
            threadId: parentThreadId,
            projectId: PROJECT_ID,
            title: "Parent preflight",
            modelSelection: {
              instanceId: agy1,
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-parent-preflight"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:parent-preflight"),
            text: "Start parent",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Deferred.await(parentStarted);
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:antigravity-explicit-preflight"),
            requestNamespace: "provider-session:antigravity-explicit-preflight",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:antigravity-explicit-preflight",
              providerInstanceId: agy1,
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };

          // Healthy explicit target (85% < 100%) stays on AGY-1 even when AGY-2 is at 0%.
          const healthyDelegation = yield* mcp.delegateTask(scope, {
            target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
            task: "Stay on healthy selected instance.",
            mode: "async",
            clientRequestId: "req-healthy-delegate",
          });
          assert.equal(healthyDelegation.providerInstanceId, agy1);

          const healthyThread = yield* mcp.createThreads(scope, {
            threads: [
              {
                title: "Healthy thread",
                prompt: "Stay on healthy selected instance during initial dispatch.",
                target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
              },
            ],
            clientRequestId: "req-healthy-create-thread",
          });
          assert.equal(healthyThread.threads[0]?.providerInstanceId, agy1);
          const healthyThreadProjection = yield* orchestrator.getThreadProjection(
            healthyThread.threads[0]!.threadId,
          );
          assert.equal(healthyThreadProjection.runs[0]?.providerInstanceId, agy1);

          // Exhausted AGY-1 (100%) routes both explicit target and role-routed delegation to AGY-2.
          yield* Ref.set(providersRef, [
            makeAntigravityProvider("antigravity", {
              displayName: "AGY-1",
              usageLimits: makeLimits([
                { id: "3p-5h", usedPercent: 100 },
                { id: "gemini-5h", usedPercent: 10 },
              ]),
            }),
            makeAntigravityProvider("antigravity_2", {
              displayName: "AGY-2",
              usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 0 }]),
            }),
          ]);

          const exhaustedDelegation = yield* mcp.delegateTask(scope, {
            target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
            task: "Preflight routes exhausted explicit target to backup.",
            mode: "async",
            clientRequestId: "req-exhausted-delegate",
          });
          assert.equal(exhaustedDelegation.providerInstanceId, agy2);

          const exhaustedThread = yield* mcp.createThreads(scope, {
            threads: [
              {
                title: "Exhausted thread",
                prompt: "Preflight routes exhausted explicit target to backup.",
                target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
              },
            ],
            clientRequestId: "req-exhausted-create-thread",
          });
          assert.equal(exhaustedThread.threads[0]?.providerInstanceId, agy2);
          const exhaustedThreadProjection = yield* orchestrator.getThreadProjection(
            exhaustedThread.threads[0]!.threadId,
          );
          assert.equal(exhaustedThreadProjection.runs[0]?.providerInstanceId, agy2);

          const roleDelegation = yield* mcp.delegateTask(scope, {
            role: "design",
            task: "Role-routed work also pre-flight fails over.",
            mode: "async",
            clientRequestId: "req-role-delegate",
          });
          assert.equal(roleDelegation.providerInstanceId, agy2);

          // Active runtime cooldown routes explicit target to AGY-2 even when probe shows 85%.
          yield* Ref.set(providersRef, initialProviders);
          yield* failover.recordQuotaExhausted({
            instanceId: agy1,
            model: "claude-opus-5-5",
            resetAt: FUTURE_RESET,
          });

          const cooldownDelegation = yield* mcp.delegateTask(scope, {
            target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
            task: "Preflight routes cooldown explicit target to backup.",
            mode: "async",
            clientRequestId: "req-cooldown-delegate",
          });
          assert.equal(cooldownDelegation.providerInstanceId, agy2);

          const cooldownThread = yield* mcp.createThreads(scope, {
            threads: [
              {
                title: "Cooldown thread",
                prompt: "Preflight routes cooldown explicit target to backup.",
                target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
              },
            ],
            clientRequestId: "req-cooldown-create-thread",
          });
          assert.equal(cooldownThread.threads[0]?.providerInstanceId, agy2);

          // Project-disabled explicit target must still be rejected even when 100% exhausted/cooldown.
          const serverSettings = yield* ServerSettingsService.ServerSettingsService;
          yield* serverSettings.updateSettings({
            projectSettingsOverrides: {
              [PROJECT_ID]: {
                providerInstances: {
                  [agy1]: { enabled: false },
                },
              },
            },
          });
          yield* Ref.set(providersRef, [
            makeAntigravityProvider("antigravity", {
              displayName: "AGY-1",
              usageLimits: makeLimits([
                { id: "3p-5h", usedPercent: 100 },
                { id: "gemini-5h", usedPercent: 10 },
              ]),
            }),
            makeAntigravityProvider("antigravity_2", {
              displayName: "AGY-2",
              usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 0 }]),
            }),
          ]);
          const disabledDelegateExit = yield* Effect.exit(
            mcp.delegateTask(scope, {
              target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
              task: "Disabled explicit target must not bypass via preflight.",
              mode: "async",
              clientRequestId: "req-project-disabled-delegate",
            }),
          );
          assert.isTrue(Exit.isFailure(disabledDelegateExit));
          const disabledCreateExit = yield* Effect.exit(
            mcp.createThreads(scope, {
              threads: [
                {
                  title: "Disabled explicit thread",
                  prompt: "Disabled explicit target must not bypass via preflight.",
                  target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
                },
              ],
              clientRequestId: "req-project-disabled-create-thread",
            }),
          );
          assert.isTrue(Exit.isFailure(disabledCreateExit));

          yield* Deferred.succeed(releaseParent, undefined);
          yield* worker.drain();
        }).pipe(
          Effect.ensuring(Deferred.succeed(releaseParent, undefined).pipe(Effect.ignore)),
          Effect.provide(layer),
        );
      }),
  );

  it.effect(
    "allocates an isolated providerThread and handoff when startNextQueuedRun pre-flight fails over a queued non-fresh follow-up",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-cf06-queued-preflight");
        const recordedTurns: Array<{
          readonly instanceId: ProviderInstanceId;
          readonly threadId: ThreadId;
          readonly text: string;
          readonly model: string;
        }> = [];
        const recordedSessionOps: Array<RecordedSessionOp> = [];
        const initialProviders = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
          }),
        ];
        const providersRef = Ref.makeUnsafe<ReadonlyArray<ServerProvider>>(initialProviders);
        const run1Started = yield* Deferred.make<void>();
        const releaseRun1 = yield* Deferred.make<void>();
        const layer = makeIntegrationLayer({
          name: "antigravity-cf06-queued-preflight",
          cwd,
          providers: initialProviders,
          providersRef,
          recordedTurns,
          recordedSessionOps,
          outcomeFor: (_instanceId, turn) =>
            turn.runOrdinal === 1
              ? {
                  behavior: "succeed",
                  assistantText: "Run 1 context PHOENIX_QUEUED.",
                  pause: { onStarted: run1Started, release: releaseRun1 },
                }
              : {
                  behavior: "succeed",
                  assistantText: "Run 2 completed on AGY-2.",
                },
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadId = ThreadId.make("thread:cf06-queued-preflight");

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-cf06"),
            threadId,
            projectId: PROJECT_ID,
            title: "CF-06 queued preflight",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });

          const waitRun1Running = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === threadId &&
                event.payload.ordinal === 1 &&
                event.payload.status === "running",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-cf06-1"),
            threadId,
            messageId: MessageId.make("message:cf06-1"),
            text: "Remember PHOENIX_QUEUED.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Deferred.await(run1Started);
          yield* Fiber.join(waitRun1Running);

          // Queue Run 2 as a normal non-fresh follow-up while Run 1 is active on Account A.
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-cf06-2"),
            threadId,
            messageId: MessageId.make("message:cf06-2"),
            text: "Follow up on the queued turn.",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });

          // Exhaust Account A before Run 1 completes so startNextQueuedRun pre-flight fails over Run 2.
          yield* Ref.set(providersRef, [
            makeAntigravityProvider("antigravity", {
              displayName: "AGY-1",
              usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
            }),
            makeAntigravityProvider("antigravity_2", {
              displayName: "AGY-2",
              usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
            }),
          ]);

          const waitRun2Completed = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === threadId &&
                event.payload.ordinal === 2 &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* Deferred.succeed(releaseRun1, undefined);
          yield* Fiber.join(waitRun2Completed);

          const agy2 = ProviderInstanceId.make("antigravity_2");
          const agy1 = ProviderInstanceId.make("antigravity");
          const agy2Ops = recordedSessionOps.filter((op) => op.instanceId === agy2);
          assert.isTrue(agy2Ops.some((op) => op.op === "ensureThread"));
          assert.isFalse(agy2Ops.some((op) => op.op === "resumeThread"));
          const agy2OpenOps = agy2Ops.filter((op) => op.op === "openSession");
          assert.isNotEmpty(agy2OpenOps);
          for (const op of agy2OpenOps) {
            assert.isUndefined(op.initialNativeThreadId);
          }

          const projection = yield* orchestrator.getThreadProjection(threadId);
          const run1 = projection.runs.find((run) => run.ordinal === 1)!;
          const run2 = projection.runs.find((run) => run.ordinal === 2)!;
          assert.equal(run2.providerInstanceId, agy2);
          assert.notEqual(run2.providerThreadId, run1.providerThreadId);

          const pt1 = projection.providerThreads.find((pt) => pt.id === run1.providerThreadId);
          const pt2 = projection.providerThreads.find((pt) => pt.id === run2.providerThreadId);
          assert.equal(pt1?.providerInstanceId, agy1);
          assert.equal(pt2?.providerInstanceId, agy2);

          const handoffForRun2 = projection.contextHandoffs.find(
            (handoff) => handoff.targetRunId === run2.id,
          );
          assert.isDefined(handoffForRun2);
          assert.include(handoffForRun2!.fromProviderThreadIds, run1.providerThreadId!);
          assert.equal(handoffForRun2?.toProviderThreadId, run2.providerThreadId);
          assert.isAtMost(handoffForRun2!.coveredRunOrdinals.from, 1);
          assert.isAtLeast(handoffForRun2!.coveredRunOrdinals.to, 1);
          const handoffTurnItem = projection.turnItems.find(
            (item) => item.type === "handoff" && item.contextHandoffId === handoffForRun2?.id,
          );
          assert.isDefined(handoffTurnItem);
          if (handoffTurnItem?.type === "handoff") {
            assert.deepEqual(handoffTurnItem.fromProviderInstanceIds, [agy1]);
            assert.equal(handoffTurnItem.toProviderInstanceId, agy2);
          }
        }).pipe(
          Effect.ensuring(Deferred.succeed(releaseRun1, undefined).pipe(Effect.ignore)),
          Effect.provide(layer),
        );
      }),
  );

  it.effect(
    "does not keep declined Antigravity failover pending across server restarts and lets UsageLimitRecoveryWorker and waitForThread settle",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tempDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-antigravity-cf07-restart-",
        });
        const dbPath = path.join(tempDir, "state.sqlite");
        const cwd = yield* checkpointWorkspace("antigravity-cf07-restart");
        const threadId = ThreadId.make("thread:cf07-restart");

        // Instance 1: Run 1 fails with usage_limit on AGY-1 while AGY-2 is exhausted (100%).
        const instance1Providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
          }),
        ];
        const failoverDeclined = yield* Deferred.make<void>();
        const dbLayer1 = SqlitePersistence.layerFromPath(dbPath).pipe(
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        );
        const layer1 = makeIntegrationLayer({
          name: "antigravity-cf07-instance1",
          cwd,
          providers: instance1Providers,
          recordedTurns: [],
          outcomeFor: () => ({ behavior: "usage_limit" }),
          databaseLayer: dbLayer1,
          wrapFailover: (inner) => ({
            ...inner,
            nextFailoverSelection: (input) =>
              inner
                .nextFailoverSelection(input)
                .pipe(
                  Effect.tap((decision) =>
                    decision === null
                      ? Deferred.succeed(failoverDeclined, undefined).pipe(Effect.asVoid)
                      : Effect.void,
                  ),
                ),
          }),
        });

        const failedRun = yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-cf07-restart"),
            threadId,
            projectId: PROJECT_ID,
            title: "CF-07 restart test",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const waitFailed = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === threadId &&
                event.payload.status === "failed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-cf07-restart"),
            threadId,
            messageId: MessageId.make("message:cf07-restart"),
            text: "Hit quota when backup is exhausted.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Fiber.join(waitFailed);
          yield* Deferred.await(failoverDeclined);
          const projection = yield* orchestrator.getThreadProjection(threadId);
          const run = projection.runs[0]!;
          assert.equal(run.status, "failed");
          assert.isFalse(yield* orchestrator.restartContinuationPending(run));
          return run;
        }).pipe(Effect.provide(layer1));

        // Instance 2: Reboot against the same SQLite DB with AGY-2 now healthy (0%).
        const instance2Providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
          }),
        ];
        const sweeps = new Map<string, Effect.Effect<void>>();
        let nextFailoverSelectionCalls = 0;
        const dbLayer2 = SqlitePersistence.layerFromPath(dbPath).pipe(
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        );
        const layer2 = makeIntegrationLayer({
          name: "antigravity-cf07-instance2",
          cwd,
          providers: instance2Providers,
          settings: { autoResumeLimitedThreads: true },
          recordedTurns: [],
          outcomeFor: () => ({ behavior: "succeed" }),
          databaseLayer: dbLayer2,
          sweeps,
          wrapFailover: (inner) => ({
            ...inner,
            nextFailoverSelection: (input) =>
              Effect.sync(() => {
                nextFailoverSelectionCalls += 1;
              }).pipe(Effect.andThen(inner.nextFailoverSelection(input))),
          }),
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadManagement = yield* ThreadManagementService.ThreadManagementService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const sweep = Effect.andThen(
            Effect.suspend(() => sweeps.get("usage-limit-recovery")!),
            worker.drain(),
          );

          assert.isFalse(yield* orchestrator.restartContinuationPending(failedRun));

          yield* sweep;
          yield* sweep;
          yield* sweep;

          const afterSweeps = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(afterSweeps.thread.limitRecovery?.runId, failedRun.id);
          assert.equal(nextFailoverSelectionCalls, 0);

          const waitFiber = yield* threadManagement
            .waitForThread({
              projectId: PROJECT_ID,
              threadId,
              runId: failedRun.id,
              timeoutMs: 5_000,
            })
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* TestClock.adjust("5 seconds");
          const waited = yield* Fiber.join(waitFiber);
          assert.isFalse(waited.timedOut);
          assert.equal(waited.run?.id, failedRun.id);
        }).pipe(Effect.provide(layer2));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "clears stale Attempt-1 failover state once Attempt 2 completes and handles interrupting a blocked awaitRestartContinuation fiber",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-cf07-stale-waiter");
        const providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
          }),
          makeAntigravityProvider("antigravity_3", {
            displayName: "AGY-3",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
          }),
        ];
        const gateEntered = yield* Deferred.make<void>();
        const releaseGate = yield* Deferred.make<void>();
        let gatedOnce = false;
        const layer = makeIntegrationLayer({
          name: "antigravity-cf07-stale-waiter",
          cwd,
          providers,
          recordedTurns: [],
          outcomeFor: (instanceId) =>
            instanceId === ProviderInstanceId.make("antigravity")
              ? { behavior: "usage_limit" }
              : { behavior: "succeed", assistantText: "Completed on AGY-2." },
          wrapFailover: (inner) => ({
            ...inner,
            recordQuotaExhausted: (input) =>
              Effect.gen(function* () {
                if (!gatedOnce) {
                  gatedOnce = true;
                  yield* Deferred.succeed(gateEntered, undefined);
                  yield* Deferred.await(releaseGate);
                }
                yield* inner.recordQuotaExhausted(input);
              }),
          }),
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadId = ThreadId.make("thread:cf07-stale-waiter");

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-cf07-stale"),
            threadId,
            projectId: PROJECT_ID,
            title: "CF-07 stale waiter",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });

          const waitCompleted = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === threadId &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-cf07-stale"),
            threadId,
            messageId: MessageId.make("message:cf07-stale"),
            text: "Fail over cleanly.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });

          yield* Deferred.await(gateEntered);
          const projectionWhileGated = yield* orchestrator.getThreadProjection(threadId);
          const staleAttempt1Run = projectionWhileGated.runs[0]!;
          assert.equal(staleAttempt1Run.status, "failed");
          assert.equal(staleAttempt1Run.providerInstanceId, ProviderInstanceId.make("antigravity"));

          assert.isTrue(yield* orchestrator.restartContinuationPending(staleAttempt1Run));
          const blockedFiber = yield* orchestrator
            .awaitRestartContinuation(staleAttempt1Run)
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* TestClock.adjust("1 second");
          assert.isTrue(Option.isNone(Option.fromUndefinedOr(blockedFiber.pollUnsafe())));
          yield* Fiber.interrupt(blockedFiber);
          const interruptExit = yield* Fiber.await(blockedFiber);
          assert.isTrue(Exit.isFailure(interruptExit));
          if (Exit.isFailure(interruptExit)) {
            assert.isTrue(Cause.hasInterruptsOnly(interruptExit.cause));
          }

          yield* Deferred.succeed(releaseGate, undefined);
          yield* Fiber.join(waitCompleted);

          const finished = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(finished.runs[0]?.status, "completed");
          assert.deepEqual(
            finished.attempts.map((attempt) => attempt.providerInstanceId),
            [ProviderInstanceId.make("antigravity"), ProviderInstanceId.make("antigravity_2")],
          );

          assert.isFalse(yield* orchestrator.restartContinuationPending(staleAttempt1Run));
          const staleAwaitFiber = yield* orchestrator
            .awaitRestartContinuation(staleAttempt1Run)
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* TestClock.adjust("1 second");
          const stalePolled = Option.fromUndefinedOr(staleAwaitFiber.pollUnsafe());
          assert.isTrue(Option.isSome(stalePolled));
          if (Option.isSome(stalePolled)) {
            assert.isTrue(Exit.isSuccess(stalePolled.value));
          }
        }).pipe(
          Effect.ensuring(Deferred.succeed(releaseGate, undefined).pipe(Effect.ignore)),
          Effect.provide(layer),
        );
      }),
  );

  it.effect(
    "does not prematurely fail a delegated subagent via recoverDelegatedTask while Antigravity failover is gated",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-cf08-recover-race");
        const providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 20 }]),
          }),
        ];
        const parentThreadId = ThreadId.make("thread:parent-cf08-recover");
        const gateEntered = yield* Deferred.make<void>();
        const releaseGate = yield* Deferred.make<void>();
        let gatedOnce = false;
        const layer = makeIntegrationLayer({
          name: "antigravity-cf08-recover-race",
          cwd,
          providers,
          recordedTurns: [],
          outcomeFor: (instanceId, turn) => {
            if (turn.threadId === parentThreadId) {
              return { behavior: "succeed", assistantText: "Parent running." };
            }
            return instanceId === ProviderInstanceId.make("antigravity")
              ? { behavior: "usage_limit" }
              : { behavior: "succeed", assistantText: "AUTHORITATIVE_RESULT_FROM_AGY2" };
          },
          wrapFailover: (inner) => ({
            ...inner,
            recordQuotaExhausted: (input) =>
              Effect.gen(function* () {
                if (!gatedOnce && input.instanceId === ProviderInstanceId.make("antigravity")) {
                  gatedOnce = true;
                  yield* Deferred.succeed(gateEntered, undefined);
                  yield* Deferred.await(releaseGate);
                }
                yield* inner.recordQuotaExhausted(input);
              }),
          }),
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-parent-cf08-recover"),
            threadId: parentThreadId,
            projectId: PROJECT_ID,
            title: "Parent CF-08 recover",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-parent-cf08-recover"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:parent-cf08-recover"),
            text: "Delegate task",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:antigravity-cf08-recover"),
            requestNamespace: "provider-session:antigravity-cf08-recover",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:antigravity-cf08-recover",
              providerInstanceId: ProviderInstanceId.make("antigravity"),
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };

          const delegated = yield* mcp.delegateTask(scope, {
            task: "Complete on backup after quota failure.",
            mode: "async",
            clientRequestId: "req-cf08-recover",
          });
          const childThreadId = delegated.childThreadId!;

          yield* Deferred.await(gateEntered);
          // Same parent-locked finalizeAppOwnedSubagent path as settlesChildWork.
          const recoverFiber = yield* orchestrator
            .recoverDelegatedTask(childThreadId)
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* TestClock.adjust("1 second");

          const gatedParent = yield* orchestrator.getThreadProjection(parentThreadId);
          const gatedTask = gatedParent.subagents.find((task) => task.id === delegated.taskId);
          assert.isDefined(gatedTask);
          assert.notEqual(gatedTask?.status, "failed");
          assert.isNull(gatedTask?.result ?? null);
          assert.isDefined(recoverFiber.pollUnsafe());
          yield* Fiber.join(recoverFiber);

          const waitSubagentDone = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "subagent.updated" &&
                event.threadId === parentThreadId &&
                event.payload.id === delegated.taskId &&
                (event.payload.status === "completed" || event.payload.status === "failed"),
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* Deferred.succeed(releaseGate, undefined);
          yield* Fiber.join(waitSubagentDone);

          const parentProjection = yield* orchestrator.getThreadProjection(parentThreadId);
          const subagent = parentProjection.subagents.find((task) => task.id === delegated.taskId);
          assert.equal(subagent?.status, "completed");
          assert.include(subagent?.result ?? "", "AUTHORITATIVE_RESULT_FROM_AGY2");

          const status = yield* mcp.taskStatus(scope, delegated.taskId);
          assert.equal(status.status, "completed");
          assert.include(status.summary ?? "", "AUTHORITATIVE_RESULT_FROM_AGY2");
        }).pipe(
          Effect.ensuring(Deferred.succeed(releaseGate, undefined).pipe(Effect.ignore)),
          Effect.provide(layer),
        );
      }),
  );

  it.effect(
    "aborts pending child Antigravity failover when cancelDelegatedTask is invoked while failover is gated",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-cf08-cancel-race");
        const recordedTurns: Array<{
          readonly instanceId: ProviderInstanceId;
          readonly threadId: ThreadId;
          readonly text: string;
          readonly model: string;
        }> = [];
        const providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 20 }]),
          }),
        ];
        const parentThreadId = ThreadId.make("thread:parent-cf08-cancel");
        const gateEntered = yield* Deferred.make<void>();
        const releaseGate = yield* Deferred.make<void>();
        const cancelEntered = yield* Deferred.make<void>();
        let gatedOnce = false;
        let cancelGateArmed = false;
        const layer = makeIntegrationLayer({
          name: "antigravity-cf08-cancel-race",
          cwd,
          providers,
          recordedTurns,
          outcomeFor: (instanceId, turn) => {
            if (turn.threadId === parentThreadId) {
              return { behavior: "succeed", assistantText: "Parent running." };
            }
            return instanceId === ProviderInstanceId.make("antigravity")
              ? { behavior: "usage_limit" }
              : { behavior: "succeed", assistantText: "Should never start on AGY-2." };
          },
          wrapFailover: (inner) => ({
            ...inner,
            recordQuotaExhausted: (input) =>
              Effect.gen(function* () {
                if (!gatedOnce && input.instanceId === ProviderInstanceId.make("antigravity")) {
                  gatedOnce = true;
                  yield* Deferred.succeed(gateEntered, undefined);
                  yield* Deferred.await(releaseGate);
                }
                yield* inner.recordQuotaExhausted(input);
              }),
          }),
          wrapProjectionStore: (store) => ({
            ...store,
            getThreadRecords: ((
              threadId: ThreadId,
              fields: ReadonlyArray<string>,
              filter?: unknown,
            ) =>
              store
                .getThreadRecords(threadId, fields as never, filter as never)
                .pipe(
                  Effect.tap(() =>
                    cancelGateArmed && threadId === parentThreadId && fields.includes("subagents")
                      ? Deferred.succeed(cancelEntered, undefined).pipe(Effect.asVoid)
                      : Effect.void,
                  ),
                )) as typeof store.getThreadRecords,
          }),
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-parent-cf08-cancel"),
            threadId: parentThreadId,
            projectId: PROJECT_ID,
            title: "Parent CF-08 cancel",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-parent-cf08-cancel"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:parent-cf08-cancel"),
            text: "Delegate and cancel",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:antigravity-cf08-cancel"),
            requestNamespace: "provider-session:antigravity-cf08-cancel",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:antigravity-cf08-cancel",
              providerInstanceId: ProviderInstanceId.make("antigravity"),
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };

          const delegated = yield* mcp.delegateTask(scope, {
            task: "Cancel while failover is gated.",
            mode: "async",
            clientRequestId: "req-cf08-cancel",
          });
          const childThreadId = delegated.childThreadId!;

          yield* Deferred.await(gateEntered);
          cancelGateArmed = true;
          const cancelFiber = yield* orchestrator
            .cancelDelegatedTask({
              parentThreadId,
              taskId: delegated.taskId,
              command: {
                type: "thread.stop",
                commandId: CommandId.make("stop-cf08-cancel"),
                threadId: childThreadId,
                stopDelegatedTasks: false,
                reason: "Cancelled while failover was pending.",
              },
              stopDescendants: () => Effect.void,
            })
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* Deferred.await(cancelEntered);
          yield* Deferred.succeed(releaseGate, undefined);
          yield* Fiber.join(cancelFiber);
          yield* worker.drain();

          const childTurns = recordedTurns.filter((turn) => turn.threadId === childThreadId);
          assert.deepEqual(
            childTurns.map((turn) => turn.instanceId),
            [ProviderInstanceId.make("antigravity")],
          );
          const childProjection = yield* orchestrator.getThreadProjection(childThreadId);
          assert.equal(childProjection.attempts.length, 1);
          assert.equal(
            childProjection.attempts[0]?.providerInstanceId,
            ProviderInstanceId.make("antigravity"),
          );

          const parentProjection = yield* orchestrator.getThreadProjection(parentThreadId);
          const subagent = parentProjection.subagents.find((task) => task.id === delegated.taskId);
          assert.isDefined(subagent);
          assert.equal(subagent?.status, "interrupted");
          assert.equal(subagent?.completionDelivery?.state, "disposed");
        }).pipe(
          Effect.ensuring(Deferred.succeed(releaseGate, undefined).pipe(Effect.ignore)),
          Effect.provide(layer),
        );
      }),
  );

  it.effect(
    "R2-CF-06: explicit healthy Antigravity selection across delegate_task, create_threads, thread.create, provider.switch, and thread.model-selection.set records cooldown and reactively fails over on usage_limit",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-r2-cf06-reactive");
        const agy1 = ProviderInstanceId.make("antigravity");
        const agy2 = ProviderInstanceId.make("antigravity_2");
        const cooldownKey = AntigravityFailover.antigravityCooldownKey(agy1, "claude-opus-5-5");

        const runReactiveCase = <E, R>(
          caseName: string,
          execute: (ctx: {
            readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
            readonly mcp: OrchestratorMcpService.OrchestratorMcpService["Service"];
            readonly worker: EffectWorker.OrchestrationEffectWorkerV2["Service"];
            readonly scope: McpInvocationScope;
            readonly recordedTurns: ReadonlyArray<{
              readonly instanceId: ProviderInstanceId;
              readonly threadId: ThreadId;
              readonly text: string;
              readonly model: string;
            }>;
          }) => Effect.Effect<ThreadId, E, R>,
        ) =>
          Effect.gen(function* () {
            const { fs, configLayer, cooldownsFilePath } = yield* makeCooldownConfig(
              cwd,
              `t3-agy-r2-cf06-${caseName}-`,
            );
            const recordedTurns: Array<{
              readonly instanceId: ProviderInstanceId;
              readonly threadId: ThreadId;
              readonly text: string;
              readonly model: string;
            }> = [];
            const providers = [
              makeAntigravityProvider("antigravity", {
                displayName: "AGY-1",
                usageLimits: makeLimits([
                  { id: "3p-5h", usedPercent: 85 },
                  { id: "gemini-5h", usedPercent: 10 },
                ]),
              }),
              makeAntigravityProvider("antigravity_2", {
                displayName: "AGY-2",
                usageLimits: makeLimits([
                  { id: "3p-5h", usedPercent: 15 },
                  { id: "gemini-5h", usedPercent: 15 },
                ]),
              }),
            ];
            const parentThreadId = ThreadId.make(`thread:parent-${caseName}`);
            const parentStarted = yield* Deferred.make<void>();
            const releaseParent = yield* Deferred.make<void>();
            const layer = makeIntegrationLayer({
              name: `antigravity-r2-cf06-${caseName}`,
              cwd,
              providers,
              serverConfigLayer: configLayer,
              recordedTurns,
              outcomeFor: (instanceId, turn) => {
                if (turn.threadId === parentThreadId) {
                  return {
                    behavior: "succeed",
                    assistantText: "Parent running.",
                    pause: { onStarted: parentStarted, release: releaseParent },
                  };
                }
                return instanceId === agy1
                  ? { behavior: "usage_limit" }
                  : { behavior: "succeed", assistantText: "BACKUP_AGY2_RESULT" };
              },
            });

            yield* Effect.gen(function* () {
              const orchestrator = yield* Orchestrator.OrchestratorV2;
              const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
              const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make(`create-parent-${caseName}`),
                threadId: parentThreadId,
                projectId: PROJECT_ID,
                title: `Parent ${caseName}`,
                modelSelection: { instanceId: agy1, model: "gemini-4-neon" },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: cwd,
                createdBy: "user",
                creationSource: "web",
              });
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`start-parent-${caseName}`),
                threadId: parentThreadId,
                messageId: MessageId.make(`message:parent-${caseName}`),
                text: "Keep parent active.",
                attachments: [],
                dispatchMode: { type: "start_immediately" },
                createdBy: "user",
                creationSource: "web",
              });
              yield* Deferred.await(parentStarted);
              const scope: McpInvocationScope = {
                environmentId: EnvironmentId.make(`environment:${caseName}`),
                requestNamespace: `provider-session:${caseName}`,
                thread: {
                  threadId: parentThreadId,
                  providerSessionId: `provider-session:${caseName}`,
                  providerInstanceId: agy1,
                },
                client: undefined,
                capabilities: new Set(["orchestration"]),
                issuedAt: 1,
              };

              const targetThreadId = yield* execute({
                orchestrator,
                mcp,
                worker,
                scope,
                recordedTurns,
              });
              const projection = yield* orchestrator.getThreadProjection(targetThreadId);
              assert.equal(projection.thread.providerInstanceId, agy2);
              assert.equal(projection.runs[0]?.status, "completed");
              assert.deepEqual(
                projection.attempts.map((attempt) => attempt.providerInstanceId),
                [agy1, agy2],
              );
              assert.deepEqual(
                recordedTurns
                  .filter((turn) => turn.threadId === targetThreadId)
                  .map((turn) => turn.instanceId),
                [agy1, agy2],
              );
              assert.isTrue(yield* fs.exists(cooldownsFilePath));
              const persisted = yield* readPersistedCooldowns(fs, cooldownsFilePath);
              assert.isDefined(persisted.entries[cooldownKey]);
              assert.isAbove(persisted.entries[cooldownKey]!.untilMs, NOW);
            }).pipe(
              Effect.ensuring(Deferred.succeed(releaseParent, undefined).pipe(Effect.ignore)),
              Effect.provide(layer),
            );
          }).pipe(Effect.provide(NodeServices.layer));

        yield* runReactiveCase("delegate-async", ({ orchestrator, mcp, worker, scope }) =>
          Effect.gen(function* () {
            const waitCompleted = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "subagent.updated" &&
                  event.threadId === scope.thread!.threadId &&
                  event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            const delegated = yield* mcp.delegateTask(scope, {
              target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
              task: "ASYNC_REACTIVE_TASK",
              mode: "async",
              clientRequestId: "r2-cf06-async",
            });
            assert.equal(delegated.providerInstanceId, agy1);
            yield* Fiber.join(waitCompleted);
            yield* worker.drain();
            return delegated.childThreadId!;
          }),
        );

        yield* runReactiveCase("delegate-wait", ({ mcp, scope }) =>
          Effect.gen(function* () {
            const waited = yield* mcp.delegateTask(scope, {
              target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
              task: "WAIT_REACTIVE_TASK",
              mode: "wait",
              timeoutMs: 10_000,
              clientRequestId: "r2-cf06-wait",
            });
            assert.equal(waited.status, "completed");
            assert.equal(waited.providerInstanceId, agy2);
            assert.include(waited.summary ?? "", "BACKUP_AGY2_RESULT");
            return waited.childThreadId!;
          }),
        );

        yield* runReactiveCase("create-threads", ({ orchestrator, mcp, worker, scope }) =>
          Effect.gen(function* () {
            const parentThreadId = scope.thread!.threadId;
            const waitCompleted = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.threadId !== parentThreadId &&
                  event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runHead,
              Effect.forkScoped({ startImmediately: true }),
            );
            const created = yield* mcp.createThreads(scope, {
              threads: [
                {
                  title: "Create threads explicit",
                  prompt: "CREATE_THREADS_REACTIVE",
                  target: { providerInstanceId: agy1, model: "claude-opus-5-5" },
                },
              ],
              clientRequestId: "r2-cf06-create-threads",
            });
            assert.equal(created.threads[0]?.providerInstanceId, agy1);
            const threadId = created.threads[0]!.threadId;
            const completedEvent = yield* Fiber.join(waitCompleted);
            assert.isTrue(Option.isSome(completedEvent));
            if (Option.isSome(completedEvent)) {
              assert.equal(completedEvent.value.threadId, threadId);
            }
            yield* worker.drain();
            return threadId;
          }),
        );

        yield* runReactiveCase("thread-create-launch", ({ orchestrator, worker }) =>
          Effect.gen(function* () {
            const threadId = ThreadId.make("thread:r2-cf06-launch");
            const waitCompleted = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.threadId === threadId &&
                  event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make("create-r2-cf06-launch"),
              threadId,
              projectId: PROJECT_ID,
              title: "Launch explicit instance",
              modelSelection: { instanceId: agy1, model: "claude-opus-5-5" },
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
              createdBy: "agent",
              creationSource: "mcp",
              initialMessage: {
                messageId: MessageId.make("message:r2-cf06-launch"),
                text: "LAUNCH_REACTIVE_TASK",
                attachments: [],
              },
            });
            yield* Fiber.join(waitCompleted);
            yield* worker.drain();
            return threadId;
          }),
        );

        yield* runReactiveCase(
          "provider-switch-configure",
          ({ orchestrator, mcp, worker, scope }) =>
            Effect.gen(function* () {
              const threadId = ThreadId.make("thread:r2-cf06-provider-switch");
              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make("create-r2-cf06-provider-switch"),
                threadId,
                projectId: PROJECT_ID,
                title: "Provider switch configure",
                modelSelection: { instanceId: agy2, model: "gemini-4-neon" },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: cwd,
                createdBy: "agent",
                creationSource: "mcp",
              });
              yield* orchestrator.dispatch({
                type: "provider.switch",
                commandId: CommandId.make("switch-r2-cf06-provider"),
                threadId,
                modelSelection: { instanceId: agy1, model: "claude-opus-5-5" },
              });
              const waitCompleted = yield* orchestrator.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "run.updated" &&
                    event.threadId === threadId &&
                    event.payload.status === "completed",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              );
              yield* mcp.sendToThread(scope, {
                threadId,
                message: "AFTER_PROVIDER_SWITCH",
                clientRequestId: "r2-cf06-send-after-switch",
              });
              yield* Fiber.join(waitCompleted);
              yield* worker.drain();
              return threadId;
            }),
        );

        yield* runReactiveCase(
          "model-selection-set-configure",
          ({ orchestrator, mcp, worker, scope }) =>
            Effect.gen(function* () {
              const threadId = ThreadId.make("thread:r2-cf06-model-set");
              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make("create-r2-cf06-model-set"),
                threadId,
                projectId: PROJECT_ID,
                title: "Model selection configure",
                modelSelection: { instanceId: agy1, model: "gemini-4-neon" },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: cwd,
                createdBy: "agent",
                creationSource: "mcp",
              });
              yield* orchestrator.dispatch({
                type: "thread.model-selection.set",
                commandId: CommandId.make("set-r2-cf06-model"),
                threadId,
                modelSelection: { instanceId: agy1, model: "claude-opus-5-5" },
              });
              const waitCompleted = yield* orchestrator.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "run.updated" &&
                    event.threadId === threadId &&
                    event.payload.status === "completed",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              );
              yield* mcp.sendToThread(scope, {
                threadId,
                message: "AFTER_MODEL_SELECTION_SET",
                clientRequestId: "r2-cf06-send-after-model-set",
              });
              yield* Fiber.join(waitCompleted);
              yield* worker.drain();
              return threadId;
            }),
        );
      }),
  );

  it.effect(
    "decodes legacy SQLite rows carrying antigravityFailoverPinned and reactively fails over with cooldown persistence",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-legacy-pin-sqlite");
        const { fs, path, baseDir, configLayer, cooldownsFilePath } = yield* makeCooldownConfig(
          cwd,
          "t3-agy-legacy-pin-",
        );
        const dbPath = path.join(baseDir, "legacy-state.sqlite");
        const threadId = ThreadId.make("thread:legacy-pin-compat");
        const agy1 = ProviderInstanceId.make("antigravity");
        const agy2 = ProviderInstanceId.make("antigravity_2");
        const providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 20 }]),
          }),
        ];

        // Phase 1: create persisted thread, run, and v2 orchestration_events rows.
        const dbLayer1 = SqlitePersistence.layerFromPath(dbPath).pipe(
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        );
        const layer1 = makeIntegrationLayer({
          name: "antigravity-legacy-phase1",
          cwd,
          providers,
          databaseLayer: dbLayer1,
          recordedTurns: [],
          outcomeFor: () => ({ behavior: "succeed", assistantText: "Legacy turn 1 context." }),
        });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const outbox = yield* EffectOutbox.EffectOutboxV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-legacy-compat"),
            threadId,
            projectId: PROJECT_ID,
            title: "Legacy pinned thread",
            modelSelection: { instanceId: agy1, model: "gemini-4-neon" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const waitRun1 = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === threadId &&
                event.payload.ordinal === 1 &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-legacy-1"),
            threadId,
            messageId: MessageId.make("message:legacy-1"),
            text: "Remember LEGACY_CONTEXT.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Fiber.join(waitRun1);
          // Let background post-run effects (e.g. checkpoint.capture) settle before closing layer1
          // so SQLite outbox rows are not left running across the simulated restart.
          const phase1RunId = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!.id;
          yield* outbox.awaitSettled(`effect:checkpoint.capture:${phase1RunId}`);
          yield* worker.drain();
        }).pipe(Effect.provide(layer1));

        // Phase 2: inject legacy `antigravityFailoverPinned: true` into SQLite JSON rows and verify store decoding.
        const dbLayerInspect = SqlitePersistence.layerFromPath(dbPath).pipe(
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        );
        const storeDecodeLayer = Layer.mergeAll(
          dbLayerInspect,
          ProjectionStore.layer.pipe(Layer.provide(dbLayerInspect)),
          OrchestrationEventStore.layer.pipe(Layer.provide(dbLayerInspect)),
        );
        yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
          const eventStore = yield* OrchestrationEventStore.OrchestrationEventStore;

          const injectPinField = (rawJson: string) =>
            JSON.stringify({
              ...(JSON.parse(rawJson) as Record<string, unknown>),
              antigravityFailoverPinned: true,
            });

          const threadRows = yield* sql<{ readonly payload_json: string }>`
            SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = ${threadId}
          `;
          assert.lengthOf(threadRows, 1);
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = ${injectPinField(threadRows[0]!.payload_json)}
            WHERE thread_id = ${threadId}
          `;

          const runRows = yield* sql<{ readonly run_id: string; readonly payload_json: string }>`
            SELECT run_id, payload_json FROM orchestration_v2_projection_runs WHERE thread_id = ${threadId}
          `;
          assert.lengthOf(runRows, 1);
          yield* sql`
            UPDATE orchestration_v2_projection_runs
            SET payload_json = ${injectPinField(runRows[0]!.payload_json)}
            WHERE run_id = ${runRows[0]!.run_id}
          `;

          const eventTables = yield* sql<{ readonly name: string }>`
            SELECT name FROM sqlite_schema WHERE type = 'table' AND name = 'orchestration_events'
          `;
          assert.lengthOf(eventTables, 1);
          const eventRows = yield* sql<{
            readonly sequence: number;
            readonly payload_json: string;
          }>`
            SELECT sequence, payload_json
            FROM orchestration_events
            WHERE aggregate_kind = 'thread'
              AND stream_id = ${threadId}
              AND application_event_version = 2
              AND event_type IN ('thread.created', 'run.created', 'run.updated')
          `;
          assert.isNotEmpty(eventRows);
          for (const row of eventRows) {
            yield* sql`
              UPDATE orchestration_events
              SET payload_json = ${injectPinField(row.payload_json)}
              WHERE sequence = ${row.sequence}
            `;
          }

          const shell = yield* projectionStore.getThreadShell(threadId);
          assert.equal(shell?.id, threadId);
          const decodedProjection = yield* projectionStore.getThreadProjection(threadId);
          assert.equal(decodedProjection.runs.length, 1);
          const agentEvents = yield* eventStore
            .readAgentEvents({ threadId })
            .pipe(Stream.runCollect);
          assert.isNotEmpty(agentEvents);
          const maxSeq = yield* eventStore.latestApplicationSequence;
          const appEvents = yield* eventStore
            .readApplicationEvents({ afterSequence: 0, throughSequence: maxSeq })
            .pipe(Stream.runCollect);
          assert.isNotEmpty(appEvents);
        }).pipe(Effect.provide(storeDecodeLayer));

        // Phase 3: reboot against legacy DB and verify usage_limit records cooldown and fails over to AGY-2.
        const recordedTurns2: Array<{
          readonly instanceId: ProviderInstanceId;
          readonly threadId: ThreadId;
          readonly text: string;
          readonly model: string;
        }> = [];
        const dbLayer2 = SqlitePersistence.layerFromPath(dbPath).pipe(
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        );
        const layer2 = makeIntegrationLayer({
          name: "antigravity-legacy-phase3",
          cwd,
          providers,
          databaseLayer: dbLayer2,
          serverConfigLayer: configLayer,
          recordedTurns: recordedTurns2,
          outcomeFor: (instanceId) =>
            instanceId === agy1
              ? { behavior: "usage_limit" }
              : { behavior: "succeed", assistantText: "Recovered legacy thread on AGY-2." },
        });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const waitRun2 = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === threadId &&
                event.payload.ordinal === 2 &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("msg-legacy-2"),
            threadId,
            messageId: MessageId.make("message:legacy-2"),
            text: "Continue legacy thread.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Fiber.join(waitRun2);
          yield* worker.drain();

          const finalProjection = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(finalProjection.thread.providerInstanceId, agy2);
          const run2 = finalProjection.runs.find((run) => run.ordinal === 2)!;
          assert.equal(run2.status, "completed");
          assert.deepEqual(
            finalProjection.attempts
              .filter((attempt) => attempt.runId === run2.id)
              .map((attempt) => attempt.providerInstanceId),
            [agy1, agy2],
          );
          assert.deepEqual(
            recordedTurns2.map((turn) => turn.instanceId),
            [agy1, agy2],
          );
          assert.include(recordedTurns2[1]?.text ?? "", "LEGACY_CONTEXT");
          assert.isTrue(yield* fs.exists(cooldownsFilePath));
          const persisted = yield* readPersistedCooldowns(fs, cooldownsFilePath);
          const cooldownKey = AntigravityFailover.antigravityCooldownKey(agy1, "gemini-4-neon");
          assert.isDefined(persisted.entries[cooldownKey]);
          assert.isAbove(persisted.entries[cooldownKey]!.untilMs, NOW);
        }).pipe(Effect.provide(layer2));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "recordQuotaExhausted still persists cooldown to antigravity-quota-cooldowns.json when a live run hits usage_limit on a failover-ineligible thread",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-ineligible-cooldown");
        const agy1 = ProviderInstanceId.make("antigravity");
        const cooldownKey = AntigravityFailover.antigravityCooldownKey(agy1, "gemini-4-neon");

        const runIneligibleScenario = <E, R>(
          name: string,
          runScenario: (ctx: {
            readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
            readonly worker: EffectWorker.OrchestrationEffectWorkerV2["Service"];
            readonly threadId: ThreadId;
            readonly runId: RunId;
            readonly runStarted: Deferred.Deferred<void>;
            readonly releaseRun: Deferred.Deferred<void>;
            readonly armFinalizeGate: (
              entered: Deferred.Deferred<void>,
              release: Deferred.Deferred<void>,
            ) => void;
            readonly armPinGate: (
              entered: Deferred.Deferred<void>,
              release: Deferred.Deferred<void>,
            ) => void;
            readonly armFailoverGate: (
              entered: Deferred.Deferred<void>,
              release: Deferred.Deferred<void>,
            ) => void;
          }) => Effect.Effect<void, E, R>,
        ) =>
          Effect.gen(function* () {
            const { fs, configLayer, cooldownsFilePath } = yield* makeCooldownConfig(
              cwd,
              `t3-agy-ineligible-${name}-`,
            );
            const recordedTurns: Array<{
              readonly instanceId: ProviderInstanceId;
              readonly threadId: ThreadId;
              readonly text: string;
              readonly model: string;
            }> = [];
            const providers = [
              makeAntigravityProvider("antigravity", {
                displayName: "AGY-1",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
              }),
              makeAntigravityProvider("antigravity_2", {
                displayName: "AGY-2",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
              }),
            ];
            const threadId = ThreadId.make(`thread:ineligible-${name}`);
            const runStarted = yield* Deferred.make<void>();
            const releaseRun = yield* Deferred.make<void>();
            const cooldownRecorded = yield* Deferred.make<void>();
            let finalizeGate:
              | {
                  skipRemaining: number;
                  readonly entered: Deferred.Deferred<void>;
                  readonly release: Deferred.Deferred<void>;
                }
              | undefined;
            let pinGate:
              | {
                  readonly entered: Deferred.Deferred<void>;
                  readonly release: Deferred.Deferred<void>;
                }
              | undefined;
            let failoverGate:
              | {
                  readonly entered: Deferred.Deferred<void>;
                  readonly release: Deferred.Deferred<void>;
                }
              | undefined;

            const layer = makeIntegrationLayer({
              name: `antigravity-ineligible-${name}`,
              cwd,
              providers,
              serverConfigLayer: configLayer,
              recordedTurns,
              outcomeFor: () => ({
                behavior: "usage_limit",
                pause: { onStarted: runStarted, release: releaseRun },
              }),
              wrapProjectionStore: (store) => ({
                ...store,
                getRun: (id, rid) => {
                  const gate = finalizeGate;
                  if (gate !== undefined && id === threadId) {
                    if (gate.skipRemaining > 0) {
                      gate.skipRemaining -= 1;
                      return store.getRun(id, rid);
                    }
                    finalizeGate = undefined;
                    return Deferred.succeed(gate.entered, undefined).pipe(
                      Effect.andThen(Deferred.await(gate.release)),
                      Effect.andThen(store.getRun(id, rid)),
                    );
                  }
                  return store.getRun(id, rid);
                },
                getThread: (id) => {
                  const gate = pinGate;
                  if (gate !== undefined && id === threadId) {
                    pinGate = undefined;
                    return Deferred.succeed(gate.entered, undefined).pipe(
                      Effect.andThen(Deferred.await(gate.release)),
                      Effect.andThen(store.getThread(id)),
                    );
                  }
                  return store.getThread(id);
                },
              }),
              wrapFailover: (inner) => ({
                ...inner,
                recordQuotaExhausted: (input) =>
                  inner
                    .recordQuotaExhausted(input)
                    .pipe(
                      Effect.ensuring(
                        input.instanceId === agy1
                          ? Deferred.succeed(cooldownRecorded, undefined).pipe(Effect.ignore)
                          : Effect.void,
                      ),
                    ),
                isAntigravityInstance: (instanceId) => {
                  const gate = failoverGate;
                  if (gate !== undefined && instanceId === agy1) {
                    failoverGate = undefined;
                    return Deferred.succeed(gate.entered, undefined).pipe(
                      Effect.andThen(Deferred.await(gate.release)),
                      Effect.andThen(inner.isAntigravityInstance(instanceId)),
                    );
                  }
                  return inner.isAntigravityInstance(instanceId);
                },
              }),
            });

            yield* Effect.gen(function* () {
              const orchestrator = yield* Orchestrator.OrchestratorV2;
              const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make(`create-ineligible-${name}`),
                threadId,
                projectId: PROJECT_ID,
                title: `Ineligible ${name}`,
                modelSelection: { instanceId: agy1, model: "gemini-4-neon" },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: cwd,
                createdBy: "user",
                creationSource: "web",
              });
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`msg-ineligible-${name}`),
                threadId,
                messageId: MessageId.make(`message:ineligible-${name}`),
                text: `Run ${name}`,
                attachments: [],
                dispatchMode: { type: "start_immediately" },
                createdBy: "user",
                creationSource: "web",
              });
              yield* Deferred.await(runStarted);
              const runId = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!.id;

              yield* runScenario({
                orchestrator,
                worker,
                threadId,
                runId,
                runStarted,
                releaseRun,
                armFinalizeGate: (entered, release) => {
                  finalizeGate = { skipRemaining: 1, entered, release };
                },
                armPinGate: (entered, release) => {
                  pinGate = { entered, release };
                },
                armFailoverGate: (entered, release) => {
                  failoverGate = { entered, release };
                },
              });

              yield* Deferred.await(cooldownRecorded);

              const projection = yield* orchestrator.getThreadProjection(threadId);
              assert.equal(projection.thread.providerInstanceId, agy1);
              assert.deepEqual(
                projection.attempts.map((attempt) => attempt.providerInstanceId),
                [agy1],
              );
              assert.deepEqual(
                recordedTurns.map((turn) => turn.instanceId),
                [agy1],
              );
              assert.isTrue(yield* fs.exists(cooldownsFilePath));
              const persisted = yield* readPersistedCooldowns(fs, cooldownsFilePath);
              assert.isDefined(persisted.entries[cooldownKey]);
              assert.isAbove(persisted.entries[cooldownKey]!.untilMs, NOW);
            }).pipe(
              Effect.ensuring(Deferred.succeed(releaseRun, undefined).pipe(Effect.ignore)),
              Effect.provide(layer),
            );
          }).pipe(Effect.provide(NodeServices.layer));

        // 1. Settled thread (`settledOverride: "settled"`): settle wins the thread lock ahead of failover.
        yield* runIneligibleScenario("settled", (ctx) =>
          Effect.gen(function* () {
            const finalizeEntered = yield* Deferred.make<void>();
            const releaseFinalize = yield* Deferred.make<void>();
            const pinEntered = yield* Deferred.make<void>();
            const releasePin = yield* Deferred.make<void>();
            yield* Effect.gen(function* () {
              // Pause shouldFinalizeRun after RunExecutionService releases threadDispatch.withLock on turn start.
              ctx.armFinalizeGate(finalizeEntered, releaseFinalize);
              yield* Deferred.succeed(ctx.releaseRun, undefined);
              yield* Deferred.await(finalizeEntered);

              ctx.armPinGate(pinEntered, releasePin);
              const pinFiber = yield* ctx.orchestrator
                .dispatch({
                  type: "thread.pin",
                  commandId: CommandId.make("pin-hold-settle"),
                  threadId: ctx.threadId,
                })
                .pipe(Effect.forkChild({ startImmediately: true }));
              yield* Deferred.await(pinEntered);

              // Queues behind thread.pin on threadDispatch.withLock before run.updated(failed) commits.
              const settleFiber = yield* ctx.orchestrator
                .dispatch({
                  type: "thread.settle",
                  commandId: CommandId.make("settle-before-failover"),
                  threadId: ctx.threadId,
                })
                .pipe(Effect.forkChild({ startImmediately: true }));

              const waitFailed = yield* ctx.orchestrator.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "run.updated" &&
                    event.threadId === ctx.threadId &&
                    event.payload.id === ctx.runId &&
                    event.payload.status === "failed",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              );
              yield* Deferred.succeed(releaseFinalize, undefined);
              yield* Fiber.join(waitFailed);
              yield* Deferred.succeed(releasePin, undefined);
              yield* Fiber.join(pinFiber);
              yield* Fiber.join(settleFiber);
              yield* ctx.worker.drain();

              const after = yield* ctx.orchestrator.getThreadProjection(ctx.threadId);
              assert.equal(after.thread.settledOverride, "settled");
              assert.equal(after.runs[0]?.status, "failed");
            }).pipe(
              Effect.ensuring(
                Effect.all([
                  Deferred.succeed(releaseFinalize, undefined).pipe(Effect.ignore),
                  Deferred.succeed(releasePin, undefined).pipe(Effect.ignore),
                ]),
              ),
            );
          }),
        );

        // 2. Archived thread (`archivedAt !== null`): archive wins the thread lock ahead of failover.
        yield* runIneligibleScenario("archived", (ctx) =>
          Effect.gen(function* () {
            const finalizeEntered = yield* Deferred.make<void>();
            const releaseFinalize = yield* Deferred.make<void>();
            const pinEntered = yield* Deferred.make<void>();
            const releasePin = yield* Deferred.make<void>();
            yield* Effect.gen(function* () {
              ctx.armFinalizeGate(finalizeEntered, releaseFinalize);
              yield* Deferred.succeed(ctx.releaseRun, undefined);
              yield* Deferred.await(finalizeEntered);

              ctx.armPinGate(pinEntered, releasePin);
              const pinFiber = yield* ctx.orchestrator
                .dispatch({
                  type: "thread.pin",
                  commandId: CommandId.make("pin-hold-archive"),
                  threadId: ctx.threadId,
                })
                .pipe(Effect.forkChild({ startImmediately: true }));
              yield* Deferred.await(pinEntered);

              const archiveFiber = yield* ctx.orchestrator
                .dispatch({
                  type: "thread.archive",
                  commandId: CommandId.make("archive-before-failover"),
                  threadId: ctx.threadId,
                })
                .pipe(Effect.forkChild({ startImmediately: true }));

              const waitFailed = yield* ctx.orchestrator.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "run.updated" &&
                    event.threadId === ctx.threadId &&
                    event.payload.id === ctx.runId &&
                    event.payload.status === "failed",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              );
              yield* Deferred.succeed(releaseFinalize, undefined);
              yield* Fiber.join(waitFailed);
              yield* Deferred.succeed(releasePin, undefined);
              yield* Fiber.join(pinFiber);
              yield* Fiber.join(archiveFiber);
              yield* ctx.worker.drain();

              const after = yield* ctx.orchestrator.getThreadProjection(ctx.threadId);
              assert.isNotNull(after.thread.archivedAt);
              assert.equal(after.runs[0]?.status, "failed");
            }).pipe(
              Effect.ensuring(
                Effect.all([
                  Deferred.succeed(releaseFinalize, undefined).pipe(Effect.ignore),
                  Deferred.succeed(releasePin, undefined).pipe(Effect.ignore),
                ]),
              ),
            );
          }),
        );

        // 3. Interrupted run (`run_interrupt_request`): interrupt committed before run.updated(failed) commits.
        yield* runIneligibleScenario("run-interrupt-request", (ctx) =>
          Effect.gen(function* () {
            const finalizeEntered = yield* Deferred.make<void>();
            const releaseFinalize = yield* Deferred.make<void>();
            yield* Effect.gen(function* () {
              ctx.armFinalizeGate(finalizeEntered, releaseFinalize);
              yield* Deferred.succeed(ctx.releaseRun, undefined);
              yield* Deferred.await(finalizeEntered);

              yield* ctx.orchestrator.dispatch({
                type: "run.interrupt",
                commandId: CommandId.make("interrupt-before-usage-limit"),
                threadId: ctx.threadId,
                runId: ctx.runId,
                reason: "User interrupted turn",
              });
              const waitFailed = yield* ctx.orchestrator.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "run.updated" &&
                    event.threadId === ctx.threadId &&
                    event.payload.id === ctx.runId &&
                    event.payload.status === "failed",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              );
              yield* Deferred.succeed(releaseFinalize, undefined);
              yield* Fiber.join(waitFailed);
              yield* ctx.worker.drain();

              const after = yield* ctx.orchestrator.getThreadProjection(ctx.threadId);
              assert.isTrue(after.turnItems.some((item) => item.type === "run_interrupt_request"));
              assert.equal(after.runs[0]?.status, "failed");
            }).pipe(
              Effect.ensuring(Deferred.succeed(releaseFinalize, undefined).pipe(Effect.ignore)),
            );
          }),
        );

        // 4. Pending stop (`abortForPendingStop`): concurrent thread.stop aborts failover after entry.
        yield* runIneligibleScenario("pending-stop", (ctx) =>
          Effect.gen(function* () {
            const failoverEntered = yield* Deferred.make<void>();
            const releaseFailover = yield* Deferred.make<void>();
            ctx.armFailoverGate(failoverEntered, releaseFailover);

            yield* Deferred.succeed(ctx.releaseRun, undefined);
            yield* Deferred.await(failoverEntered);
            const stopFiber = yield* ctx.orchestrator
              .dispatch({
                type: "thread.stop",
                commandId: CommandId.make("stop-during-failover"),
                threadId: ctx.threadId,
                reason: "User stopped during failover",
              })
              .pipe(Effect.forkChild({ startImmediately: true }));
            yield* Deferred.succeed(releaseFailover, undefined);
            yield* Fiber.join(stopFiber);
            yield* ctx.worker.drain();
          }),
        );
      }),
  );

  it.effect(
    "stale post-terminal run.updated(failed) from cohort disposal never re-records cooldown or poisons a healthy account",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const cwd = yield* checkpointWorkspace("antigravity-stale-post-terminal-cooldown");
        const agy1 = ProviderInstanceId.make("antigravity");
        const baseDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-agy-stale-post-terminal-",
        });
        const configLayer = ServerConfig.layerTest(cwd, baseDir).pipe(
          Layer.provideMerge(NodeServices.layer),
          Layer.orDie,
        );
        const stateDir = yield* Effect.map(
          ServerConfig.ServerConfig,
          (config) => config.stateDir,
        ).pipe(Effect.provide(configLayer));
        const cooldownsFilePath = path.join(stateDir, "antigravity-quota-cooldowns.json");
        const dbPath = path.join(stateDir, "stale-state.sqlite");
        const makeDatabaseLayer = () =>
          SqlitePersistence.layerFromPath(dbPath).pipe(
            Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          );
        const providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
          }),
        ];
        const providersRef = yield* Ref.make<ReadonlyArray<ServerProvider>>(providers);
        const parentThreadId = ThreadId.make("thread:stale-post-terminal-parent");
        const parentStarted = yield* Deferred.make<void>();
        const releaseParent = yield* Deferred.make<void>();
        const childStarted = yield* Deferred.make<void>();
        const releaseChild = yield* Deferred.make<void>();
        const cooldownKey = AntigravityFailover.antigravityCooldownKey(agy1, "gemini-4-neon");
        const recordCalls = yield* Ref.make(0);
        const firstCooldownRecorded = yield* Deferred.make<void>();
        const reactionDone = [
          yield* Deferred.make<void>(),
          yield* Deferred.make<void>(),
          yield* Deferred.make<void>(),
        ] as const;
        const parentRunReactionCount = yield* Ref.make(0);
        let parentRunId: RunId | undefined;
        let firstCooldownEntry:
          | {
              readonly untilMs: number;
              readonly recordedAtMs: number;
              readonly accountEmail?: string;
            }
          | undefined;

        const makeStaleLayer = (name: string) =>
          makeIntegrationLayer({
            name,
            cwd,
            providers,
            providersRef,
            databaseLayer: makeDatabaseLayer(),
            serverConfigLayer: configLayer,
            recordedTurns: [],
            outcomeFor: (_instanceId, turn) =>
              turn.threadId === parentThreadId
                ? {
                    behavior: "usage_limit",
                    pause: { onStarted: parentStarted, release: releaseParent },
                  }
                : {
                    behavior: "succeed",
                    assistantText: "Child done.",
                    pause: { onStarted: childStarted, release: releaseChild },
                  },
            wrapFailover: (inner) => ({
              ...inner,
              recordQuotaExhausted: (input) =>
                Ref.update(recordCalls, (count) => count + 1).pipe(
                  Effect.andThen(inner.recordQuotaExhausted(input)),
                  Effect.ensuring(
                    Deferred.succeed(firstCooldownRecorded, undefined).pipe(Effect.ignore),
                  ),
                ),
            }),
            wrapProjectionStore: (inner) => ({
              ...inner,
              getRunMessage: (threadId, runId) =>
                inner.getRunMessage(threadId, runId).pipe(
                  Effect.ensuring(
                    Effect.gen(function* () {
                      if (threadId !== parentThreadId || runId !== parentRunId) return;
                      const index = yield* Ref.getAndUpdate(
                        parentRunReactionCount,
                        (count) => count + 1,
                      );
                      const deferred = reactionDone[index];
                      if (deferred !== undefined) {
                        yield* Deferred.succeed(deferred, undefined).pipe(Effect.ignore);
                      }
                    }),
                  ),
                ),
            }),
          });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-stale-parent"),
            threadId: parentThreadId,
            projectId: PROJECT_ID,
            title: "Stale post-terminal parent",
            modelSelection: { instanceId: agy1, model: "gemini-4-neon" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-stale-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:stale-parent"),
            text: "Start parent and delegate.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Deferred.await(parentStarted);

          const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
          parentRunId = parentRun.id;
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:antigravity-stale-post-terminal"),
            requestNamespace: "provider-session:antigravity-stale-post-terminal",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:antigravity-stale-post-terminal",
              providerInstanceId: agy1,
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };
          yield* mcp.delegateTask(scope, {
            target: { providerInstanceId: agy1, model: "gemini-4-neon" },
            task: "Hold delegated cohort open on failed parent.",
            mode: "async",
            clientRequestId: "req-stale-child",
          });
          yield* Deferred.await(childStarted);

          const waitParentFailed = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === parentThreadId &&
                event.payload.id === parentRun.id &&
                event.payload.status === "failed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* Deferred.succeed(releaseParent, undefined);
          yield* Fiber.join(waitParentFailed);
          yield* Deferred.await(firstCooldownRecorded);
          yield* Deferred.await(reactionDone[0]);
          assert.equal(yield* Ref.get(recordCalls), 1);
          const persistedAfterFirst = yield* readPersistedCooldowns(fs, cooldownsFilePath);
          firstCooldownEntry = persistedAfterFirst.entries[cooldownKey];
          assert.isDefined(firstCooldownEntry);
          assert.equal(firstCooldownEntry.recordedAtMs, NOW);
          assert.isAtMost(firstCooldownEntry.untilMs, NOW + 7 * 24 * 60 * 60 * 1_000);

          // Same-tick post-terminal cohort disposal (`thread.stop`) re-emits `run.updated(failed)`
          // at the same timestamp; deduplication must prevent a second `recordQuotaExhausted`.
          const waitStopPostTerminal = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === parentThreadId &&
                event.payload.id === parentRun.id &&
                event.payload.status === "failed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* orchestrator.dispatch({
            type: "thread.stop",
            commandId: CommandId.make("stop-stale-same-tick"),
            threadId: parentThreadId,
            reason: "Stop parent thread on same tick",
          });
          yield* Fiber.join(waitStopPostTerminal);
          yield* Deferred.await(reactionDone[1]);
          yield* Deferred.succeed(releaseChild, undefined);
          yield* worker.drain();
          assert.equal(yield* Ref.get(recordCalls), 1);
        }).pipe(
          Effect.ensuring(
            Effect.all([
              Deferred.succeed(releaseParent, undefined).pipe(Effect.ignore),
              Deferred.succeed(releaseChild, undefined).pipe(Effect.ignore),
            ]),
          ),
          Effect.provide(makeStaleLayer("antigravity-stale-post-terminal-1")),
        );

        // Simulated restart (empty in-memory dedup set) 8 days later after the 7d-clamped cooldown expired:
        // `thread.delete` re-emits `run.updated(failed)` with a later `occurredAt` and must NOT
        // re-record cooldown or poison the now-healthy AGY-1 account.
        yield* TestClock.adjust("8 days");
        yield* Ref.set(providersRef, [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 0 }]),
          }),
        ]);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const failover = yield* AntigravityFailover.AntigravityFailover;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

          assert.isNull(
            yield* failover.preflightSelection({
              projectId: PROJECT_ID,
              selection: { instanceId: agy1, model: "gemini-4-neon" },
            }),
          );

          const waitDeletePostTerminal = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === parentThreadId &&
                event.payload.id === parentRunId &&
                event.payload.status === "failed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* orchestrator.dispatch({
            type: "thread.delete",
            commandId: CommandId.make("delete-stale-after-restart"),
            threadId: parentThreadId,
          });
          yield* Fiber.join(waitDeletePostTerminal);
          yield* Deferred.await(reactionDone[2]);
          yield* worker.drain();

          assert.equal(yield* Ref.get(recordCalls), 1);
          assert.isNull(
            yield* failover.preflightSelection({
              projectId: PROJECT_ID,
              selection: { instanceId: agy1, model: "gemini-4-neon" },
            }),
          );
          const persisted = yield* readPersistedCooldowns(fs, cooldownsFilePath);
          assert.deepEqual(persisted.entries[cooldownKey], firstCooldownEntry);
        }).pipe(Effect.provide(makeStaleLayer("antigravity-stale-post-terminal-2")));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "R2-CF-07: preserves Attempt 2 authoritative result and parent wake across TOCTOU races in recoverDelegatedTask, taskStatus, and delegateTask(mode=wait)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-r2-cf07-toctou");
        const isInspectFailoverRead = (fields: ReadonlyArray<string>) =>
          fields.length === 6 &&
          fields.includes("runs") &&
          fields.includes("attempts") &&
          fields.includes("providerSessions") &&
          fields.includes("providerThreads") &&
          fields.includes("runtimeRequests") &&
          fields.includes("turnItems");

        const runToctouScenario = <E, R>(
          name: string,
          scenario: (ctx: {
            readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
            readonly mcp: OrchestratorMcpService.OrchestratorMcpService["Service"];
            readonly worker: EffectWorker.OrchestrationEffectWorkerV2["Service"];
            readonly parentThreadId: ThreadId;
            readonly scope: McpInvocationScope;
            readonly releaseParent: Deferred.Deferred<void>;
            readonly failoverEntered: Deferred.Deferred<void>;
            readonly releaseFailover: Deferred.Deferred<void>;
            readonly attempt2Started: Deferred.Deferred<void>;
            readonly releaseAttempt2: Deferred.Deferred<void>;
            readonly arm: (childThreadId: ThreadId | "*") => void;
            readonly wasTriggered: () => boolean;
          }) => Effect.Effect<void, E, R>,
        ) =>
          Effect.gen(function* () {
            const providers = [
              makeAntigravityProvider("antigravity", {
                displayName: "AGY-1",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
              }),
              makeAntigravityProvider("antigravity_2", {
                displayName: "AGY-2",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 15 }]),
              }),
            ];
            const parentThreadId = ThreadId.make(`thread:parent-${name}`);
            const parentStarted = yield* Deferred.make<void>();
            const releaseParent = yield* Deferred.make<void>();
            const failoverEntered = yield* Deferred.make<void>();
            const releaseFailover = yield* Deferred.make<void>();
            const attempt2Started = yield* Deferred.make<void>();
            const releaseAttempt2 = yield* Deferred.make<void>();
            let armedChildThreadId: ThreadId | "*" | null = null;
            let triggered = false;
            let failoverGated = false;

            const layer = makeIntegrationLayer({
              name,
              cwd,
              providers,
              recordedTurns: [],
              runContinuationWorker: true,
              outcomeFor: (instanceId, turn) => {
                if (turn.threadId === parentThreadId) {
                  if (turn.runOrdinal === 1) {
                    return {
                      behavior: "succeed",
                      assistantText: "Parent turn 1 done.",
                      pause: { onStarted: parentStarted, release: releaseParent },
                    };
                  }
                  return { behavior: "succeed", assistantText: "Parent woke on Attempt 2." };
                }
                if (instanceId === ProviderInstanceId.make("antigravity")) {
                  return { behavior: "usage_limit" };
                }
                return {
                  behavior: "succeed",
                  assistantText: "AUTHORITATIVE_RESULT_FROM_AGY2",
                  pause: { onStarted: attempt2Started, release: releaseAttempt2 },
                };
              },
              wrapFailover: (inner) => ({
                ...inner,
                recordQuotaExhausted: (input) =>
                  Effect.gen(function* () {
                    if (
                      !failoverGated &&
                      input.instanceId === ProviderInstanceId.make("antigravity")
                    ) {
                      failoverGated = true;
                      yield* Deferred.succeed(failoverEntered, undefined);
                      yield* Deferred.await(releaseFailover);
                    }
                    yield* inner.recordQuotaExhausted(input);
                  }),
              }),
              wrapProjectionStore: (store) => ({
                ...store,
                getThreadRecords: ((
                  threadId: ThreadId,
                  fields: ReadonlyArray<string>,
                  filter?: unknown,
                ) =>
                  Effect.gen(function* () {
                    const matchesTarget =
                      armedChildThreadId === "*"
                        ? threadId !== parentThreadId
                        : armedChildThreadId !== null && threadId === armedChildThreadId;
                    if (matchesTarget && !triggered && isInspectFailoverRead(fields)) {
                      triggered = true;
                      yield* Deferred.await(failoverEntered);
                      yield* Deferred.succeed(releaseFailover, undefined);
                      yield* Deferred.await(attempt2Started);
                    }
                    return yield* store.getThreadRecords(
                      threadId,
                      fields as never,
                      filter as never,
                    );
                  })) as typeof store.getThreadRecords,
              }),
            });

            yield* Effect.gen(function* () {
              const orchestrator = yield* Orchestrator.OrchestratorV2;
              const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
              const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make(`create-${name}`),
                threadId: parentThreadId,
                projectId: PROJECT_ID,
                title: name,
                modelSelection: {
                  instanceId: ProviderInstanceId.make("antigravity"),
                  model: "gemini-4-neon",
                },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: cwd,
                createdBy: "user",
                creationSource: "web",
              });
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`start-${name}`),
                threadId: parentThreadId,
                messageId: MessageId.make(`message:${name}`),
                text: "Run TOCTOU check.",
                attachments: [],
                dispatchMode: { type: "start_immediately" },
                createdBy: "user",
                creationSource: "web",
              });
              yield* Deferred.await(parentStarted);

              const scope: McpInvocationScope = {
                environmentId: EnvironmentId.make(`environment:${name}`),
                requestNamespace: `provider-session:${name}`,
                thread: {
                  threadId: parentThreadId,
                  providerSessionId: `provider-session:${name}`,
                  providerInstanceId: ProviderInstanceId.make("antigravity"),
                },
                client: undefined,
                capabilities: new Set(["orchestration"]),
                issuedAt: 1,
              };

              yield* scenario({
                orchestrator,
                mcp,
                worker,
                parentThreadId,
                scope,
                releaseParent,
                failoverEntered,
                releaseFailover,
                attempt2Started,
                releaseAttempt2,
                arm: (childThreadId) => {
                  armedChildThreadId = childThreadId;
                },
                wasTriggered: () => triggered,
              });
            }).pipe(
              Effect.ensuring(
                Effect.all([
                  Deferred.succeed(releaseParent, undefined).pipe(Effect.ignore),
                  Deferred.succeed(releaseFailover, undefined).pipe(Effect.ignore),
                  Deferred.succeed(releaseAttempt2, undefined).pipe(Effect.ignore),
                ]),
              ),
              Effect.provide(layer),
            );
          });

        // Path 1A: recoverDelegatedTask -> finalizeAppOwnedSubagent racing Attempt 2 commit.
        yield* runToctouScenario("r2-cf07-1a", (ctx) =>
          Effect.gen(function* () {
            const task1A = yield* ctx.mcp.delegateTask(ctx.scope, {
              task: "Check 1A recoverDelegatedTask TOCTOU.",
              mode: "async",
              clientRequestId: "r2-cf07-1a",
            });
            yield* Deferred.await(ctx.failoverEntered);
            ctx.arm(task1A.childThreadId!);
            yield* ctx.orchestrator.recoverDelegatedTask(task1A.childThreadId!);
            assert.isTrue(ctx.wasTriggered());

            const parentMid1A = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
            const subagentMid1A = parentMid1A.subagents.find((task) => task.id === task1A.taskId);
            assert.equal(subagentMid1A?.status, "running");
            assert.isNull(subagentMid1A?.result ?? null);

            const wait1ADone = yield* ctx.orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "subagent.updated" &&
                  event.threadId === ctx.parentThreadId &&
                  event.payload.id === task1A.taskId &&
                  (event.payload.status === "completed" || event.payload.status === "failed"),
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            yield* Effect.yieldNow;
            yield* Deferred.succeed(ctx.releaseAttempt2, undefined);
            yield* Fiber.join(wait1ADone);
            yield* ctx.orchestrator.recoverDelegatedTask(task1A.childThreadId!);

            const parentFinal1A = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
            const subagentFinal1A = parentFinal1A.subagents.find(
              (task) => task.id === task1A.taskId,
            );
            assert.equal(subagentFinal1A?.status, "completed");
            assert.include(subagentFinal1A?.result ?? "", "AUTHORITATIVE_RESULT_FROM_AGY2");
          }),
        );

        // Path 1B: mcp.taskStatus + defense-in-depth acknowledge guard racing Attempt 2 commit,
        // then verify parent wakes when Attempt 2 completes.
        yield* runToctouScenario("r2-cf07-1b", (ctx) =>
          Effect.gen(function* () {
            const task1B = yield* ctx.mcp.delegateTask(ctx.scope, {
              task: "Check 1B taskStatus TOCTOU and parent wake.",
              mode: "async",
              clientRequestId: "r2-cf07-1b",
            });
            yield* Deferred.await(ctx.failoverEntered);
            ctx.arm(task1B.childThreadId!);
            const statusDuringRace = yield* ctx.mcp.taskStatus(ctx.scope, task1B.taskId);
            assert.isTrue(ctx.wasTriggered());
            assert.notEqual(statusDuringRace.status, "failed");
            assert.equal(statusDuringRace.workState, "working");

            // Defense-in-depth: even a direct acknowledge command while Attempt 2 runs must not write acknowledged.
            const parentRun1 = (yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId))
              .runs[0]!;
            yield* ctx.orchestrator.dispatch({
              type: "delegated_task.completion-delivery.acknowledge",
              commandId: CommandId.make("ack-r2-cf07-1b-premature"),
              parentThreadId: ctx.parentThreadId,
              taskId: task1B.taskId,
              observedByRunId: parentRun1.id,
            });
            const parentMid1B = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
            const subagentMid1B = parentMid1B.subagents.find((task) => task.id === task1B.taskId);
            assert.notEqual(subagentMid1B?.completionDelivery?.state, "acknowledged");

            const waitParentRun1Done = yield* ctx.orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.threadId === ctx.parentThreadId &&
                  event.payload.id === parentRun1.id &&
                  event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            yield* Effect.yieldNow;
            yield* Deferred.succeed(ctx.releaseParent, undefined);
            yield* Fiber.join(waitParentRun1Done);

            const waitParentWake = yield* ctx.orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.threadId === ctx.parentThreadId &&
                  event.payload.ordinal === 2 &&
                  event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            yield* Effect.yieldNow;
            yield* Deferred.succeed(ctx.releaseAttempt2, undefined);
            yield* Fiber.join(waitParentWake);
            yield* ctx.worker.drain();

            const parentAfterWake = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
            assert.isAtLeast(parentAfterWake.runs.length, 2);
            const final1B = parentAfterWake.subagents.find((task) => task.id === task1B.taskId);
            assert.equal(final1B?.status, "completed");
            assert.include(final1B?.result ?? "", "AUTHORITATIVE_RESULT_FROM_AGY2");
          }),
        );

        // Path 1C: delegateTask(mode="wait") racing Attempt 2 commit on waitForTask's automatic readTask.
        yield* runToctouScenario("r2-cf07-1c", (ctx) =>
          Effect.gen(function* () {
            ctx.arm("*");
            const waitTaskFiber = yield* ctx.mcp
              .delegateTask(ctx.scope, {
                task: "Check 1C delegate_task(mode=wait) TOCTOU.",
                mode: "wait",
                timeoutMs: 10_000,
                clientRequestId: "r2-cf07-1c",
              })
              .pipe(Effect.forkChild({ startImmediately: true }));
            yield* Deferred.await(ctx.attempt2Started);
            yield* Effect.yieldNow;
            assert.isTrue(ctx.wasTriggered());
            assert.isUndefined(waitTaskFiber.pollUnsafe());
            yield* Deferred.succeed(ctx.releaseAttempt2, undefined);
            const result1C = yield* Fiber.join(waitTaskFiber);
            assert.equal(result1C.status, "completed");
            assert.equal(result1C.providerInstanceId, ProviderInstanceId.make("antigravity_2"));
            assert.include(result1C.summary ?? "", "AUTHORITATIVE_RESULT_FROM_AGY2");
          }),
        );
      }),
  );

  it.effect(
    "R2-CF-08: waitForThread started during a running turn wakes promptly on mid-wait declined failover (backup exhaustion, >10s failover, and mid-failover thread.stop)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-r2-cf08-midwait");
        const runMidWaitScenario = <E, R>(
          name: string,
          decline: (ctx: {
            readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
            readonly providersRef: Ref.Ref<ReadonlyArray<ServerProvider>>;
            readonly threadId: ThreadId;
            readonly waitFiber: Fiber.Fiber<
              ThreadManagementService.ThreadManagementWaitResult,
              ThreadManagementService.ThreadManagementError
            >;
            readonly releaseFailover: Deferred.Deferred<void>;
          }) => Effect.Effect<void, E, R>,
        ) =>
          Effect.gen(function* () {
            const initialProviders = [
              makeAntigravityProvider("antigravity", {
                displayName: "AGY-1",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
              }),
              makeAntigravityProvider("antigravity_2", {
                displayName: "AGY-2",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
              }),
            ];
            const providersRef = yield* Ref.make<ReadonlyArray<ServerProvider>>(initialProviders);
            const threadId = ThreadId.make(`thread:${name}`);
            const runStarted = yield* Deferred.make<void>();
            const releaseRun = yield* Deferred.make<void>();
            const failoverEntered = yield* Deferred.make<void>();
            const releaseFailover = yield* Deferred.make<void>();
            let gated = false;

            const layer = makeIntegrationLayer({
              name,
              cwd,
              providers: initialProviders,
              providersRef,
              recordedTurns: [],
              outcomeFor: () => ({
                behavior: "usage_limit",
                pause: { onStarted: runStarted, release: releaseRun },
              }),
              wrapFailover: (inner) => ({
                ...inner,
                recordQuotaExhausted: (input) =>
                  Effect.gen(function* () {
                    if (!gated) {
                      gated = true;
                      yield* Deferred.succeed(failoverEntered, undefined);
                      yield* Deferred.await(releaseFailover);
                    }
                    yield* inner.recordQuotaExhausted(input);
                  }),
              }),
            });

            yield* Effect.gen(function* () {
              const orchestrator = yield* Orchestrator.OrchestratorV2;
              const threadManagement = yield* ThreadManagementService.ThreadManagementService;

              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make(`${name}-create`),
                threadId,
                projectId: PROJECT_ID,
                title: name,
                modelSelection: {
                  instanceId: ProviderInstanceId.make("antigravity"),
                  model: "gemini-4-neon",
                },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: cwd,
                createdBy: "user",
                creationSource: "web",
              });
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`${name}-msg`),
                threadId,
                messageId: MessageId.make(`message:${name}`),
                text: "Start running then fail with usage_limit.",
                attachments: [],
                dispatchMode: { type: "start_immediately" },
                createdBy: "user",
                creationSource: "web",
              });
              yield* Deferred.await(runStarted);
              const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;

              // Start waitForThread while the run is actively running (initial.pending === false).
              const waitFiber = yield* threadManagement
                .waitForThread({
                  projectId: PROJECT_ID,
                  threadId,
                  runId: run.id,
                  timeoutMs: 24 * 60 * 60 * 1_000,
                })
                .pipe(Effect.forkChild({ startImmediately: true }));
              yield* Effect.yieldNow;
              yield* Deferred.succeed(releaseRun, undefined);
              yield* Deferred.await(failoverEntered);
              // Give waitForThread a turn to observe run.updated(failed) and register on awaitRestartContinuation.
              yield* Effect.yieldNow;
              yield* Effect.yieldNow;

              yield* decline({
                orchestrator,
                providersRef,
                threadId,
                waitFiber,
                releaseFailover,
              });

              const result = yield* Fiber.join(waitFiber);
              assert.isFalse(result.timedOut);
              assert.equal(result.run?.id, run.id);
              assert.equal(result.run?.status, "failed");
            }).pipe(
              Effect.ensuring(
                Effect.all([
                  Deferred.succeed(releaseRun, undefined).pipe(Effect.ignore),
                  Deferred.succeed(releaseFailover, undefined).pipe(Effect.ignore),
                ]),
              ),
              Effect.provide(layer),
            );
          });

        // Scenario 1: Mid-wait backup exhaustion declines failover without run.updated.
        yield* runMidWaitScenario("r2-cf08-exhaust", (ctx) =>
          Effect.gen(function* () {
            yield* Ref.set(ctx.providersRef, [
              makeAntigravityProvider("antigravity", {
                displayName: "AGY-1",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
              }),
              makeAntigravityProvider("antigravity_2", {
                displayName: "AGY-2",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
              }),
            ]);
            yield* Deferred.succeed(ctx.releaseFailover, undefined);
          }),
        );

        // Scenario 2: Mid-wait failover takes >10s (past awaitRestartContinuation's 10s cap) before declining.
        yield* runMidWaitScenario("r2-cf08-slow", (ctx) =>
          Effect.gen(function* () {
            yield* TestClock.adjust("15 seconds");
            yield* Effect.yieldNow;
            assert.isUndefined(ctx.waitFiber.pollUnsafe());
            yield* Ref.set(ctx.providersRef, [
              makeAntigravityProvider("antigravity", {
                displayName: "AGY-1",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
              }),
              makeAntigravityProvider("antigravity_2", {
                displayName: "AGY-2",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 100 }]),
              }),
            ]);
            yield* Deferred.succeed(ctx.releaseFailover, undefined);
          }),
        );

        // Scenario 3: Mid-failover thread.stop aborts failover without run.updated.
        yield* runMidWaitScenario("r2-cf08-stop", (ctx) =>
          Effect.gen(function* () {
            const stopFiber = yield* ctx.orchestrator
              .dispatch({
                type: "thread.stop",
                commandId: CommandId.make("r2-cf08-stop-cmd"),
                threadId: ctx.threadId,
                reason: "User stopped during failover",
              })
              .pipe(Effect.forkChild({ startImmediately: true }));
            yield* Effect.yieldNow;
            yield* Deferred.succeed(ctx.releaseFailover, undefined);
            yield* Fiber.join(stopFiber);
          }),
        );
      }),
  );

  it.effect(
    "R3-CF-07: post-selection pre-commit sibling cooldown keeps inspectAntigravityFailoverState pending while still allowing pre-commit thread.stop",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-r3-cf07-selected-window");
        const isContextHandoffsRead = (fields: ReadonlyArray<string>) =>
          fields.length === 1 && fields[0] === "contextHandoffs";

        // Scenario 1: Sibling thread exhausts antigravity_2 strictly after candidate selection
        // and before Attempt 2 commit -> taskStatus, waitForThread, and recoverDelegatedTask
        // observe pending (no premature failure / no premature acknowledged), then Attempt 2
        // completes and wakes the parent with the authoritative result.
        const providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
          }),
        ];
        const parentThreadId = ThreadId.make("thread:r3-cf07-parent");
        const siblingThreadId = ThreadId.make("thread:r3-cf07-sibling");
        const stopThreadId = ThreadId.make("thread:r3-cf07-stop");

        const parentStarted = yield* Deferred.make<void>();
        const releaseParent = yield* Deferred.make<void>();
        const handoffWindowEntered = yield* Deferred.make<void>();
        const releaseHandoffWindow = yield* Deferred.make<void>();
        const siblingCooldownRecorded = yield* Deferred.make<void>();
        const stopHandoffWindowEntered = yield* Deferred.make<void>();
        const releaseStopHandoffWindow = yield* Deferred.make<void>();
        let gatedChild = false;
        let gatedStop = false;

        const layer = makeIntegrationLayer({
          name: "antigravity-r3-cf07",
          cwd,
          providers,
          recordedTurns: [],
          runContinuationWorker: true,
          outcomeFor: (instanceId, turn) => {
            if (turn.threadId === parentThreadId) {
              if (turn.runOrdinal === 1) {
                return {
                  behavior: "succeed",
                  assistantText: "Parent turn 1 done.",
                  pause: { onStarted: parentStarted, release: releaseParent },
                };
              }
              return { behavior: "succeed", assistantText: "Parent woke on Attempt 2." };
            }
            if (turn.threadId === siblingThreadId) {
              return { behavior: "usage_limit" };
            }
            if (instanceId === ProviderInstanceId.make("antigravity")) {
              return { behavior: "usage_limit" };
            }
            return {
              behavior: "succeed",
              assistantText: "AUTHORITATIVE_RESULT_FROM_AGY2",
            };
          },
          wrapFailover: (inner) => ({
            ...inner,
            recordQuotaExhausted: (input) =>
              Effect.gen(function* () {
                yield* inner.recordQuotaExhausted(input);
                if (input.instanceId === ProviderInstanceId.make("antigravity_2")) {
                  yield* Deferred.succeed(siblingCooldownRecorded, undefined).pipe(Effect.ignore);
                }
              }),
          }),
          wrapProjectionStore: (store) => ({
            ...store,
            getThreadRecords: ((
              threadId: ThreadId,
              fields: ReadonlyArray<string>,
              filter?: unknown,
            ) =>
              Effect.gen(function* () {
                if (
                  threadId !== parentThreadId &&
                  threadId !== siblingThreadId &&
                  threadId !== stopThreadId &&
                  !gatedChild &&
                  isContextHandoffsRead(fields)
                ) {
                  gatedChild = true;
                  yield* Deferred.succeed(handoffWindowEntered, undefined);
                  yield* Deferred.await(releaseHandoffWindow);
                }
                if (threadId === stopThreadId && !gatedStop && isContextHandoffsRead(fields)) {
                  gatedStop = true;
                  yield* Deferred.succeed(stopHandoffWindowEntered, undefined);
                  yield* Deferred.await(releaseStopHandoffWindow);
                }
                return yield* store.getThreadRecords(threadId, fields as never, filter as never);
              })) as typeof store.getThreadRecords,
          }),
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadManagement = yield* ThreadManagementService.ThreadManagementService;
          const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("r3-cf07-create-parent"),
            threadId: parentThreadId,
            projectId: PROJECT_ID,
            title: "R3-CF-07 Parent",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("r3-cf07-start-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:r3-cf07-parent-1"),
            text: "Start parent for R3-CF-07.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Deferred.await(parentStarted);

          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:r3-cf07"),
            requestNamespace: "provider-session:r3-cf07",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:r3-cf07",
              providerInstanceId: ProviderInstanceId.make("antigravity"),
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };

          const task = yield* mcp.delegateTask(scope, {
            task: "Child task hitting post-selection pre-commit window.",
            mode: "async",
            clientRequestId: "r3-cf07-child",
          });
          yield* Deferred.await(handoffWindowEntered);

          // Concurrent sibling thread organically exhausts antigravity_2 while child is inside
          // the post-selection pre-commit window.
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("r3-cf07-create-sibling"),
            threadId: siblingThreadId,
            projectId: PROJECT_ID,
            title: "R3-CF-07 Sibling",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity_2"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("r3-cf07-start-sibling"),
            threadId: siblingThreadId,
            messageId: MessageId.make("message:r3-cf07-sibling-1"),
            text: "Exhaust AGY-2.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Deferred.await(siblingCooldownRecorded);

          // All three observers must see pending during the window (no premature failure / ack).
          const statusDuringWindow = yield* mcp.taskStatus(scope, task.taskId);
          assert.equal(statusDuringWindow.status, "running");
          assert.equal(statusDuringWindow.workState, "working");
          assert.isNull(statusDuringWindow.summary);

          const waitFiber = yield* threadManagement
            .waitForThread({
              projectId: PROJECT_ID,
              threadId: task.childThreadId!,
              timeoutMs: 25,
            })
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* Effect.yieldNow;
          yield* TestClock.adjust("50 millis");
          const waitDuringWindow = yield* Fiber.join(waitFiber);
          assert.isTrue(waitDuringWindow.timedOut);

          yield* orchestrator.recoverDelegatedTask(task.childThreadId!);
          const parentMid = yield* orchestrator.getThreadProjection(parentThreadId);
          const subagentMid = parentMid.subagents.find((entry) => entry.id === task.taskId);
          assert.equal(subagentMid?.status, "running");
          assert.isNull(subagentMid?.result ?? null);
          assert.notEqual(subagentMid?.completionDelivery?.state, "acknowledged");

          // Finish parent Run 1, then release the child's handoff window so Attempt 2 commits,
          // completes on antigravity_2, and wakes the parent.
          const parentRun1Id = parentMid.runs[0]!.id;
          const waitParentRun1Done = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === parentThreadId &&
                event.payload.id === parentRun1Id &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* Effect.yieldNow;
          yield* Deferred.succeed(releaseParent, undefined);
          yield* Fiber.join(waitParentRun1Done);

          const waitParentWake = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === parentThreadId &&
                event.payload.ordinal === 2 &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          const waitSubagentDelivered = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "subagent.updated" &&
                event.threadId === parentThreadId &&
                event.payload.id === task.taskId &&
                event.payload.completionDelivery?.state === "delivered",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* Effect.yieldNow;
          yield* Deferred.succeed(releaseHandoffWindow, undefined);
          yield* Fiber.join(waitParentWake);
          yield* Fiber.join(waitSubagentDelivered);
          yield* worker.drain();

          const parentFinal = yield* orchestrator.getThreadProjection(parentThreadId);
          assert.isAtLeast(parentFinal.runs.length, 2);
          const subagentFinal = parentFinal.subagents.find((entry) => entry.id === task.taskId);
          assert.equal(subagentFinal?.status, "completed");
          assert.include(subagentFinal?.result ?? "", "AUTHORITATIVE_RESULT_FROM_AGY2");
          assert.equal(subagentFinal?.completionDelivery?.state, "delivered");

          // Control: pre-commit thread.stop during selectedAntigravityFailoverAttempts still aborts failover.
          // Advance clock past the 168h max cooldown (FUTURE_RESET) so antigravity and antigravity_2 are selectable again.
          yield* TestClock.adjust("169 hours");
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("r3-cf07-create-stop"),
            threadId: stopThreadId,
            projectId: PROJECT_ID,
            title: "R3-CF-07 Stop Control",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("r3-cf07-start-stop"),
            threadId: stopThreadId,
            messageId: MessageId.make("message:r3-cf07-stop-1"),
            text: "Trigger failover then stop pre-commit.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Deferred.await(stopHandoffWindowEntered);

          const stopFiber = yield* orchestrator
            .dispatch({
              type: "thread.stop",
              commandId: CommandId.make("r3-cf07-stop-cmd"),
              threadId: stopThreadId,
              reason: "User stopped during post-selection window",
            })
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* Effect.yieldNow;
          yield* Deferred.succeed(releaseStopHandoffWindow, undefined);
          yield* Fiber.join(stopFiber);
          yield* worker.drain();

          const stopFinal = yield* orchestrator.getThreadProjection(stopThreadId);
          assert.equal(stopFinal.runs[0]?.status, "failed");
          assert.equal(stopFinal.attempts.length, 1);
          assert.equal(stopFinal.thread.providerInstanceId, ProviderInstanceId.make("antigravity"));
        }).pipe(
          Effect.ensuring(
            Effect.all([
              Deferred.succeed(releaseParent, undefined).pipe(Effect.ignore),
              Deferred.succeed(releaseHandoffWindow, undefined).pipe(Effect.ignore),
              Deferred.succeed(releaseStopHandoffWindow, undefined).pipe(Effect.ignore),
            ]),
          ),
          Effect.provide(layer),
        );
      }),
  );

  it.effect(
    "R4-CF-07: stale pre-commit WAL read overlap in inspectAntigravityFailoverState does not prematurely fail or acknowledge mid-Attempt-2 while exhausted failover still settles cleanly",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-r4-cf07-stale-wal-toctou");
        const isInspectFailoverRead = (fields: ReadonlyArray<string>) =>
          fields.includes("runs") &&
          fields.includes("attempts") &&
          fields.includes("providerSessions") &&
          fields.includes("providerThreads") &&
          fields.includes("runtimeRequests") &&
          fields.includes("turnItems");
        const isRunsRecheckRead = (fields: ReadonlyArray<string>) =>
          fields.length === 1 && fields[0] === "runs";

        const runStaleSnapshotScenario = <E, R>(
          name: string,
          options: { readonly exhaustAllAccounts?: boolean },
          scenario: (ctx: {
            readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
            readonly mcp: OrchestratorMcpService.OrchestratorMcpService["Service"];
            readonly worker: EffectWorker.OrchestrationEffectWorkerV2["Service"];
            readonly parentThreadId: ThreadId;
            readonly scope: McpInvocationScope;
            readonly releaseParent: Deferred.Deferred<void>;
            readonly failoverEntered: Deferred.Deferred<void>;
            readonly releaseFailover: Deferred.Deferred<void>;
            readonly attempt2Started: Deferred.Deferred<void>;
            readonly releaseAttempt2: Deferred.Deferred<void>;
            readonly arm: (childThreadId: ThreadId) => void;
            readonly wasTriggered: () => boolean;
            readonly recheckCount: () => number;
          }) => Effect.Effect<void, E, R>,
        ) =>
          Effect.gen(function* () {
            const providers = [
              makeAntigravityProvider("antigravity", {
                displayName: "AGY-1",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
              }),
              makeAntigravityProvider("antigravity_2", {
                displayName: "AGY-2",
                usageLimits: makeLimits([{ id: "gemini-5h", usedPercent: 10 }]),
              }),
            ];
            const parentThreadId = ThreadId.make(`thread:${name}-parent`);
            const parentStarted = yield* Deferred.make<void>();
            const releaseParent = yield* Deferred.make<void>();
            const failoverEntered = yield* Deferred.make<void>();
            const releaseFailover = yield* Deferred.make<void>();
            const attempt2Started = yield* Deferred.make<void>();
            const releaseAttempt2 = yield* Deferred.make<void>();
            let failoverGated = false;
            let armedChildThreadId: ThreadId | null = null;
            let triggered = false;
            let runsRecheckCount = 0;

            const layer = makeIntegrationLayer({
              name,
              cwd,
              providers,
              recordedTurns: [],
              runContinuationWorker: true,
              outcomeFor: (instanceId, turn) => {
                if (turn.threadId === parentThreadId) {
                  if (turn.runOrdinal === 1) {
                    return {
                      behavior: "succeed",
                      assistantText: "Parent turn 1 done.",
                      pause: { onStarted: parentStarted, release: releaseParent },
                    };
                  }
                  return { behavior: "succeed", assistantText: "Parent woke after child settled." };
                }
                if (options.exhaustAllAccounts === true) {
                  return { behavior: "usage_limit" };
                }
                if (instanceId === ProviderInstanceId.make("antigravity")) {
                  return { behavior: "usage_limit" };
                }
                return {
                  behavior: "succeed",
                  assistantText: "AUTHORITATIVE_RESULT_FROM_AGY2",
                  pause: { onStarted: attempt2Started, release: releaseAttempt2 },
                };
              },
              wrapFailover: (inner) => ({
                ...inner,
                recordQuotaExhausted: (input) =>
                  Effect.gen(function* () {
                    if (
                      options.exhaustAllAccounts !== true &&
                      !failoverGated &&
                      input.instanceId === ProviderInstanceId.make("antigravity")
                    ) {
                      failoverGated = true;
                      yield* Deferred.succeed(failoverEntered, undefined);
                      yield* Deferred.await(releaseFailover);
                    }
                    yield* inner.recordQuotaExhausted(input);
                  }),
              }),
              wrapProjectionStore: (store) => ({
                ...store,
                getThreadRecords: ((
                  threadId: ThreadId,
                  fields: ReadonlyArray<string>,
                  filter?: unknown,
                ) =>
                  Effect.gen(function* () {
                    const matchesTarget =
                      armedChildThreadId !== null && threadId === armedChildThreadId;
                    if (matchesTarget && triggered && isRunsRecheckRead(fields)) {
                      runsRecheckCount += 1;
                    }
                    if (matchesTarget && !triggered && isInspectFailoverRead(fields)) {
                      triggered = true;
                      yield* Deferred.await(failoverEntered);
                      // Capture the pre-commit Attempt 1 snapshot (simulating an unlocked WAL read)
                      // BEFORE Attempt 2 commits and clears all in-memory tracking sets.
                      const stalePreCommitSnapshot = yield* store.getThreadRecords(
                        threadId,
                        fields as never,
                        filter as never,
                      );
                      yield* Deferred.succeed(releaseFailover, undefined);
                      yield* Deferred.await(attempt2Started);
                      yield* Effect.yieldNow;
                      yield* Effect.yieldNow;
                      return stalePreCommitSnapshot;
                    }
                    return yield* store.getThreadRecords(
                      threadId,
                      fields as never,
                      filter as never,
                    );
                  })) as typeof store.getThreadRecords,
              }),
            });

            yield* Effect.gen(function* () {
              const orchestrator = yield* Orchestrator.OrchestratorV2;
              const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
              const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make(`create-${name}`),
                threadId: parentThreadId,
                projectId: PROJECT_ID,
                title: name,
                modelSelection: {
                  instanceId: ProviderInstanceId.make("antigravity"),
                  model: "gemini-4-neon",
                },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: cwd,
                createdBy: "user",
                creationSource: "web",
              });
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`start-${name}`),
                threadId: parentThreadId,
                messageId: MessageId.make(`message:${name}`),
                text: "Run R4-CF-07 stale WAL TOCTOU check.",
                attachments: [],
                dispatchMode: { type: "start_immediately" },
                createdBy: "user",
                creationSource: "web",
              });
              yield* Deferred.await(parentStarted);

              const scope: McpInvocationScope = {
                environmentId: EnvironmentId.make(`environment:${name}`),
                requestNamespace: `provider-session:${name}`,
                thread: {
                  threadId: parentThreadId,
                  providerSessionId: `provider-session:${name}`,
                  providerInstanceId: ProviderInstanceId.make("antigravity"),
                },
                client: undefined,
                capabilities: new Set(["orchestration"]),
                issuedAt: 1,
              };

              yield* scenario({
                orchestrator,
                mcp,
                worker,
                parentThreadId,
                scope,
                releaseParent,
                failoverEntered,
                releaseFailover,
                attempt2Started,
                releaseAttempt2,
                arm: (childThreadId) => {
                  armedChildThreadId = childThreadId;
                },
                wasTriggered: () => triggered,
                recheckCount: () => runsRecheckCount,
              });
            }).pipe(
              Effect.ensuring(
                Effect.all([
                  Deferred.succeed(releaseParent, undefined).pipe(Effect.ignore),
                  Deferred.succeed(releaseFailover, undefined).pipe(Effect.ignore),
                  Deferred.succeed(releaseAttempt2, undefined).pipe(Effect.ignore),
                ]),
              ),
              Effect.provide(layer),
            );
          });

        // Path 1: recoverDelegatedTask / finalizeAppOwnedSubagentTask with stale pre-commit
        // snapshot overlapping Attempt 2 writeSystemEvents + Effect.ensuring + releasePendingOnce
        // (zero sibling threads) -> Attempt 1 is NOT finalized as failed, Attempt 2 delivers.
        yield* runStaleSnapshotScenario("r4-cf07-path1-recover", {}, (ctx) =>
          Effect.gen(function* () {
            const task = yield* ctx.mcp.delegateTask(ctx.scope, {
              task: "Path 1 stale WAL snapshot during recoverDelegatedTask.",
              mode: "async",
              clientRequestId: "r4-cf07-path1",
            });
            const childThreadId = task.childThreadId!;
            yield* Deferred.await(ctx.failoverEntered);
            ctx.arm(childThreadId);

            yield* ctx.orchestrator.recoverDelegatedTask(childThreadId);
            assert.isTrue(ctx.wasTriggered());
            assert.isAtLeast(ctx.recheckCount(), 1);

            const parentMid = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
            const subagentMid = parentMid.subagents.find((entry) => entry.id === task.taskId);
            assert.equal(subagentMid?.status, "running");
            assert.isNull(subagentMid?.result ?? null);

            const parentRun1Id = parentMid.runs[0]!.id;
            const waitParentRun1Done = yield* ctx.orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.threadId === ctx.parentThreadId &&
                  event.payload.id === parentRun1Id &&
                  event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            yield* Effect.yieldNow;
            yield* Deferred.succeed(ctx.releaseParent, undefined);
            yield* Fiber.join(waitParentRun1Done);

            const waitParentWake = yield* ctx.orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.threadId === ctx.parentThreadId &&
                  event.payload.ordinal === 2 &&
                  event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            const waitDelivered = yield* ctx.orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "subagent.updated" &&
                  event.threadId === ctx.parentThreadId &&
                  event.payload.id === task.taskId &&
                  event.payload.completionDelivery?.state === "delivered",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            yield* Effect.yieldNow;
            yield* Deferred.succeed(ctx.releaseAttempt2, undefined);
            yield* Fiber.join(waitParentWake);
            yield* Fiber.join(waitDelivered);
            yield* ctx.worker.drain();

            const parentFinal = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
            assert.isAtLeast(parentFinal.runs.length, 2);
            const subagentFinal = parentFinal.subagents.find((entry) => entry.id === task.taskId);
            assert.equal(subagentFinal?.status, "completed");
            assert.include(subagentFinal?.result ?? "", "AUTHORITATIVE_RESULT_FROM_AGY2");
            assert.equal(subagentFinal?.completionDelivery?.state, "delivered");
          }),
        );

        // Path 2: delegated_task.completion-delivery.acknowledge with identical stale pre-commit
        // WAL snapshot overlap -> delegatedTaskResultPending sees "superseded", does NOT commit
        // acknowledged mid-Attempt-2, and parent wakes when Attempt 2 completes.
        yield* runStaleSnapshotScenario("r4-cf07-path2-ack", {}, (ctx) =>
          Effect.gen(function* () {
            const task = yield* ctx.mcp.delegateTask(ctx.scope, {
              task: "Path 2 stale WAL snapshot during acknowledge.",
              mode: "async",
              clientRequestId: "r4-cf07-path2",
            });
            const childThreadId = task.childThreadId!;
            yield* Deferred.await(ctx.failoverEntered);
            ctx.arm(childThreadId);

            const parentBeforeAck = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
            const parentRun1Id = parentBeforeAck.runs[0]!.id;
            yield* ctx.orchestrator.dispatch({
              type: "delegated_task.completion-delivery.acknowledge",
              commandId: CommandId.make("r4-cf07-path2-ack-cmd"),
              parentThreadId: ctx.parentThreadId,
              taskId: task.taskId,
              observedByRunId: parentRun1Id,
            });
            assert.isTrue(ctx.wasTriggered());
            assert.isAtLeast(ctx.recheckCount(), 1);

            const parentMid = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
            const subagentMid = parentMid.subagents.find((entry) => entry.id === task.taskId);
            assert.equal(subagentMid?.status, "running");
            assert.notEqual(subagentMid?.completionDelivery?.state, "acknowledged");

            const waitParentRun1Done = yield* ctx.orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.threadId === ctx.parentThreadId &&
                  event.payload.id === parentRun1Id &&
                  event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            yield* Effect.yieldNow;
            yield* Deferred.succeed(ctx.releaseParent, undefined);
            yield* Fiber.join(waitParentRun1Done);

            const waitParentWake = yield* ctx.orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.threadId === ctx.parentThreadId &&
                  event.payload.ordinal === 2 &&
                  event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            const waitDelivered = yield* ctx.orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "subagent.updated" &&
                  event.threadId === ctx.parentThreadId &&
                  event.payload.id === task.taskId &&
                  event.payload.completionDelivery?.state === "delivered",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
            yield* Effect.yieldNow;
            yield* Deferred.succeed(ctx.releaseAttempt2, undefined);
            yield* Fiber.join(waitParentWake);
            yield* Fiber.join(waitDelivered);
            yield* ctx.worker.drain();

            const parentFinal = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
            assert.isAtLeast(parentFinal.runs.length, 2);
            const subagentFinal = parentFinal.subagents.find((entry) => entry.id === task.taskId);
            assert.equal(subagentFinal?.status, "completed");
            assert.include(subagentFinal?.result ?? "", "AUTHORITATIVE_RESULT_FROM_AGY2");
            assert.equal(subagentFinal?.completionDelivery?.state, "delivered");
          }),
        );

        // Path 3 (control): genuinely exhausted failover across all accounts still returns
        // "settled" and finalizes cleanly.
        yield* runStaleSnapshotScenario(
          "r4-cf07-path3-exhausted",
          { exhaustAllAccounts: true },
          (ctx) =>
            Effect.gen(function* () {
              const waitSubagentFailed = yield* ctx.orchestrator.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "subagent.updated" &&
                    event.threadId === ctx.parentThreadId &&
                    event.payload.status === "failed",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              );
              yield* Effect.yieldNow;
              const task = yield* ctx.mcp.delegateTask(ctx.scope, {
                task: "Path 3 control: all Antigravity accounts exhausted.",
                mode: "async",
                clientRequestId: "r4-cf07-path3",
              });
              const childThreadId = task.childThreadId!;
              yield* Fiber.join(waitSubagentFailed);
              yield* ctx.worker.drain();

              const pendingAfterExhaustion =
                yield* ctx.orchestrator.delegatedTaskResultPending(childThreadId);
              assert.isFalse(pendingAfterExhaustion);

              const parentMid = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
              const parentRun1Id = parentMid.runs[0]!.id;
              const waitParentWake = yield* ctx.orchestrator.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "run.updated" &&
                    event.threadId === ctx.parentThreadId &&
                    event.payload.ordinal === 2 &&
                    event.payload.status === "completed",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              );
              const waitDelivered = yield* ctx.orchestrator.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "subagent.updated" &&
                    event.threadId === ctx.parentThreadId &&
                    event.payload.id === task.taskId &&
                    event.payload.completionDelivery?.state === "delivered",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              );
              const waitParentRun1Done = yield* ctx.orchestrator.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "run.updated" &&
                    event.threadId === ctx.parentThreadId &&
                    event.payload.id === parentRun1Id &&
                    event.payload.status === "completed",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              );
              yield* Effect.yieldNow;
              yield* Deferred.succeed(ctx.releaseParent, undefined);
              yield* Fiber.join(waitParentRun1Done);
              yield* Fiber.join(waitParentWake);
              yield* Fiber.join(waitDelivered);
              yield* ctx.worker.drain();

              const childFinal = yield* ctx.orchestrator.getThreadProjection(childThreadId);
              assert.equal(childFinal.attempts.length, 2);
              assert.equal(childFinal.runs[0]?.status, "failed");

              const parentFinal = yield* ctx.orchestrator.getThreadProjection(ctx.parentThreadId);
              const subagentFinal = parentFinal.subagents.find((entry) => entry.id === task.taskId);
              assert.equal(subagentFinal?.status, "failed");
              assert.equal(subagentFinal?.completionDelivery?.state, "delivered");
            }),
        );
      }),
  );

  it.effect(
    "spreads a parallel delegate_task burst across distinct equal Antigravity accounts without double-counting after commit",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const cwd = yield* checkpointWorkspace("antigravity-parallel-burst");
        const recordedTurns: Array<{
          readonly instanceId: ProviderInstanceId;
          readonly threadId: ThreadId;
          readonly text: string;
          readonly model: string;
        }> = [];
        const providers = [
          makeAntigravityProvider("antigravity", {
            displayName: "AGY-1",
            usageLimits: makeLimits([
              { id: "3p-5h", usedPercent: 100 },
              { id: "gemini-5h", usedPercent: 10 },
            ]),
          }),
          makeAntigravityProvider("antigravity_2", {
            displayName: "AGY-2",
            usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 0 }]),
          }),
          makeAntigravityProvider("antigravity_3", {
            displayName: "AGY-3",
            usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 0 }]),
          }),
          makeAntigravityProvider("antigravity_4", {
            displayName: "AGY-4",
            usageLimits: makeLimits([{ id: "3p-5h", usedPercent: 0 }]),
          }),
        ];
        const parentThreadId = ThreadId.make("thread:antigravity-parallel-parent");
        const parentStarted = yield* Deferred.make<void>();
        const parentRelease = yield* Deferred.make<void>();
        const childIds = [
          ProviderInstanceId.make("antigravity_2"),
          ProviderInstanceId.make("antigravity_3"),
          ProviderInstanceId.make("antigravity_4"),
        ] as const;
        const childStarted = new Map<ProviderInstanceId, Deferred.Deferred<void>>();
        const childRelease = new Map<ProviderInstanceId, Deferred.Deferred<void>>();
        const childTurnCounts = new Map<ProviderInstanceId, number>();
        for (const id of childIds) {
          childStarted.set(id, yield* Deferred.make<void>());
          childRelease.set(id, yield* Deferred.make<void>());
          childTurnCounts.set(id, 0);
        }

        const layer = makeIntegrationLayer({
          name: "antigravity-parallel-burst",
          cwd,
          providers,
          settings: {
            agentRoleModels: {
              design: {
                instanceId: ProviderInstanceId.make("antigravity"),
                model: "claude-opus-5-5",
              },
            },
          },
          recordedTurns,
          outcomeFor: (instanceId, turn) => {
            if (turn.threadId === parentThreadId) {
              return {
                behavior: "succeed",
                assistantText: "Parent done.",
                pause: { onStarted: parentStarted, release: parentRelease },
              };
            }
            const nextCount = (childTurnCounts.get(instanceId) ?? 0) + 1;
            childTurnCounts.set(instanceId, nextCount);
            if (nextCount === 1) {
              const onStarted = childStarted.get(instanceId);
              const release = childRelease.get(instanceId);
              if (onStarted !== undefined && release !== undefined) {
                return {
                  behavior: "succeed",
                  assistantText: `Completed on ${instanceId}`,
                  pause: { onStarted, release },
                };
              }
            }
            return { behavior: "succeed", assistantText: `Follow-up on ${instanceId}` };
          },
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("parallel-create-parent"),
            threadId: parentThreadId,
            projectId: PROJECT_ID,
            title: "Parallel burst parent",
            modelSelection: {
              instanceId: ProviderInstanceId.make("antigravity"),
              model: "gemini-4-neon",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("parallel-start-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:parallel-parent"),
            text: "Start parallel burst",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* Deferred.await(parentStarted);

          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:antigravity-parallel"),
            requestNamespace: "provider-session:antigravity-parallel",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:antigravity-parallel",
              providerInstanceId: ProviderInstanceId.make("antigravity"),
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };

          const burst = yield* Effect.forEach(
            [1, 2, 3],
            (index) =>
              mcp.delegateTask(scope, {
                role: "design",
                task: `Parallel task ${index}`,
                mode: "async",
                clientRequestId: `parallel-burst-${index}`,
              }),
            { concurrency: "unbounded" },
          );
          const assignedInstances = burst.map((entry) => entry.providerInstanceId);
          assert.equal(new Set(assignedInstances).size, 3);
          assert.sameMembers(assignedInstances, [...childIds]);

          // Wait until all 3 children are running concurrently in SQLite.
          yield* Effect.forEach(childIds, (id) => Deferred.await(childStarted.get(id)!), {
            concurrency: "unbounded",
          });

          // Complete only antigravity_2 so it returns to 0 active runs while 3 and 4 stay busy.
          const agy2ChildThreadId = burst.find(
            (entry) => entry.providerInstanceId === ProviderInstanceId.make("antigravity_2"),
          )?.childThreadId;
          assert.isNotNull(agy2ChildThreadId);
          const waitAgy2Complete = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.threadId === agy2ChildThreadId &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* Deferred.succeed(
            childRelease.get(ProviderInstanceId.make("antigravity_2"))!,
            undefined,
          );
          yield* Fiber.join(waitAgy2Complete);

          // The 4th delegation must pick idle antigravity_2 (proving earlier reservation did not double-count).
          const fourth = yield* mcp.delegateTask(scope, {
            role: "design",
            task: "Parallel task 4",
            mode: "async",
            clientRequestId: "parallel-burst-4",
          });
          assert.equal(fourth.providerInstanceId, ProviderInstanceId.make("antigravity_2"));

          yield* Deferred.succeed(
            childRelease.get(ProviderInstanceId.make("antigravity_3"))!,
            undefined,
          );
          yield* Deferred.succeed(
            childRelease.get(ProviderInstanceId.make("antigravity_4"))!,
            undefined,
          );
          yield* Deferred.succeed(parentRelease, undefined);
          yield* worker.drain();
        }).pipe(Effect.provide(layer));
      }),
  );
});
