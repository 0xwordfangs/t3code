import {
  isProviderAvailable,
  OrchestratorMcpFailure,
  type ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderOptionSelections,
  resolveProjectProviderInstanceEnabled,
  type ServerSettings,
  TrimmedNonEmptyString,
  type ModelSelection,
  type ServerProvider,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SchemaTransformation from "effect/SchemaTransformation";

const McpModelSelectionWire = Schema.Struct({
  instanceId: Schema.optionalKey(ProviderInstanceId),
  provider: Schema.optionalKey(ProviderDriverKind),
  model: TrimmedNonEmptyString,
  options: Schema.optionalKey(ProviderOptionSelections),
});

const McpModelSelectionSource = Schema.Struct({
  provider: Schema.optional(Schema.Unknown),
  instanceId: Schema.optional(Schema.Unknown),
  model: Schema.Unknown,
  options: Schema.optional(Schema.Unknown),
});

/**
 * MCP input schema for `t3_thread_launch` and `t3_thread_configure` `modelSelection`.
 * Unlike contract `ModelSelection`, keeps `instanceId` and `provider` distinct so
 * callers can target a provider family or model without pinning a specific account.
 */
export const McpModelSelectionInput = McpModelSelectionSource.pipe(
  Schema.decodeTo(
    McpModelSelectionWire,
    SchemaTransformation.transformEffect({
      decode: (raw) => {
        const base: Record<string, unknown> = {
          model: raw.model,
        };
        if (raw.instanceId !== undefined && raw.instanceId !== null) {
          base.instanceId = raw.instanceId;
        }
        if (raw.provider !== undefined && raw.provider !== null) {
          base.provider = raw.provider;
        }
        if (raw.options !== undefined && raw.options !== null) {
          base.options = raw.options;
        }
        return Effect.succeed(base as typeof McpModelSelectionWire.Encoded);
      },
      encode: (value) => {
        const base: Record<string, unknown> = {
          model: value.model,
        };
        if (value.instanceId !== undefined) base.instanceId = value.instanceId;
        if (value.provider !== undefined) base.provider = value.provider;
        if (value.options !== undefined) base.options = value.options;
        return Effect.succeed(base as typeof McpModelSelectionSource.Encoded);
      },
    }),
  ),
);
export type McpModelSelectionInput = typeof McpModelSelectionInput.Type;

export interface ResolvedMcpModelSelection {
  readonly modelSelection: ModelSelection;
  readonly explicitInstanceId: boolean;
  readonly provider: ServerProvider | undefined;
}

function isHealthyProvider(provider: ServerProvider): boolean {
  return (
    provider.enabled &&
    provider.installed &&
    isProviderAvailable(provider) &&
    provider.status !== "error" &&
    provider.status !== "disabled" &&
    provider.auth.status !== "unauthenticated"
  );
}

function explicitlyAdvertisesModel(provider: ServerProvider, model: string): boolean {
  return (
    provider.models.some((candidate) => candidate.slug === model) ||
    provider.models.some((candidate) =>
      candidate.aliases?.some((alias) => alias.toLowerCase() === model.toLowerCase()),
    )
  );
}

function advertisesModel(provider: ServerProvider, model: string): boolean {
  return provider.models.length === 0 || explicitlyAdvertisesModel(provider, model);
}

function pickBestProviderCandidate(input: {
  readonly candidates: ReadonlyArray<ServerProvider>;
  readonly requestedProvider?: string | undefined;
  readonly preferredInstanceId?: ProviderInstanceId | undefined;
  readonly model: string;
  readonly isEnabledForProject?: ((instanceId: ProviderInstanceId) => boolean) | undefined;
}): ServerProvider | undefined {
  const { candidates, requestedProvider, preferredInstanceId, model, isEnabledForProject } = input;
  if (candidates.length === 0) return undefined;
  const projectEnabled = (candidate: ServerProvider) =>
    isEnabledForProject === undefined ? true : isEnabledForProject(candidate.instanceId);

  const tiers: ReadonlyArray<ReadonlyArray<ServerProvider>> = [
    candidates.filter((candidate) => isHealthyProvider(candidate) && projectEnabled(candidate)),
    candidates.filter((candidate) => candidate.enabled && projectEnabled(candidate)),
    candidates.filter((candidate) => candidate.enabled),
    candidates,
  ];
  const tier = tiers.find((entries) => entries.length > 0)!;
  const explicitlyAdvertisedInTier = tier.filter((candidate) =>
    explicitlyAdvertisesModel(candidate, model),
  );
  const advertisedInTier =
    explicitlyAdvertisedInTier.length > 0
      ? explicitlyAdvertisedInTier
      : tier.filter((candidate) => advertisesModel(candidate, model));
  const pool = advertisedInTier.length > 0 ? advertisedInTier : tier;

  if (preferredInstanceId !== undefined) {
    const preferred = pool.find((candidate) => candidate.instanceId === preferredInstanceId);
    if (preferred !== undefined) return preferred;
  }
  if (requestedProvider !== undefined) {
    const exact = pool.find((candidate) => candidate.instanceId === requestedProvider);
    if (exact !== undefined) return exact;
  }
  return pool[0];
}

function toModelSelection(
  instanceId: ProviderInstanceId,
  selection: McpModelSelectionInput,
): ModelSelection {
  return {
    instanceId,
    model: selection.model,
    ...(selection.options === undefined ? {} : { options: selection.options }),
  };
}

export function isProviderInstanceEnabledForProject(
  serverSettings: Pick<ServerSettings, "providerInstances" | "projectSettingsOverrides">,
  projectId: ProjectId,
  instanceId: ProviderInstanceId,
): boolean {
  const override =
    serverSettings.projectSettingsOverrides[projectId]?.providerInstances?.[instanceId]?.enabled;
  if (override !== undefined) return override;
  if (Object.hasOwn(serverSettings.providerInstances, instanceId)) {
    return resolveProjectProviderInstanceEnabled(serverSettings, projectId, instanceId);
  }
  const enabledInAnotherProject = Object.values(serverSettings.projectSettingsOverrides).some(
    (projectOverride) => projectOverride?.providerInstances?.[instanceId]?.enabled === true,
  );
  return enabledInAnotherProject
    ? resolveProjectProviderInstanceEnabled(serverSettings, projectId, instanceId)
    : true;
}

export function resolveMcpModelSelection(input: {
  readonly selection: McpModelSelectionInput;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly inheritedInstanceId?: ProviderInstanceId | undefined;
  readonly preferredInstanceId?: ProviderInstanceId | undefined;
  readonly isEnabledForProject?: ((instanceId: ProviderInstanceId) => boolean) | undefined;
  readonly missingProviderMessage: string;
}): Effect.Effect<ResolvedMcpModelSelection, OrchestratorMcpFailure> {
  const { selection, providers } = input;

  if (selection.instanceId !== undefined) {
    const provider = providers.find((candidate) => candidate.instanceId === selection.instanceId);
    const requestedProvider: string | undefined = selection.provider;
    if (
      provider !== undefined &&
      requestedProvider !== undefined &&
      provider.driver !== selection.provider &&
      (provider.instanceId as string) !== requestedProvider
    ) {
      return Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `Provider instance ${selection.instanceId} uses driver ${provider.driver}, not ${selection.provider}.`,
        }),
      );
    }
    return Effect.succeed({
      modelSelection: toModelSelection(selection.instanceId, selection),
      explicitInstanceId: true,
      provider,
    });
  }

  if (selection.provider !== undefined) {
    const requestedProvider: string = selection.provider;
    const candidates = providers.filter(
      (candidate) =>
        candidate.driver === selection.provider ||
        (candidate.instanceId as string) === requestedProvider,
    );
    const provider = pickBestProviderCandidate({
      candidates,
      requestedProvider,
      preferredInstanceId: input.preferredInstanceId ?? input.inheritedInstanceId,
      model: selection.model,
      isEnabledForProject: input.isEnabledForProject,
    });
    const instanceId = provider?.instanceId ?? ProviderInstanceId.make(requestedProvider);
    const explicitInstanceId =
      provider !== undefined &&
      provider.driver !== selection.provider &&
      (provider.instanceId as string) === requestedProvider;
    return Effect.succeed({
      modelSelection: toModelSelection(instanceId, selection),
      explicitInstanceId,
      provider,
    });
  }

  const projectEnabled = (candidate: ServerProvider) =>
    input.isEnabledForProject === undefined
      ? true
      : input.isEnabledForProject(candidate.instanceId);

  const inheritedProvider =
    input.inheritedInstanceId === undefined
      ? undefined
      : providers.find((candidate) => candidate.instanceId === input.inheritedInstanceId);

  if (input.inheritedInstanceId !== undefined && inheritedProvider === undefined) {
    return Effect.succeed({
      modelSelection: toModelSelection(input.inheritedInstanceId, selection),
      explicitInstanceId: false,
      provider: undefined,
    });
  }

  if (inheritedProvider !== undefined) {
    if (
      inheritedProvider.enabled &&
      projectEnabled(inheritedProvider) &&
      explicitlyAdvertisesModel(inheritedProvider, selection.model)
    ) {
      return Effect.succeed({
        modelSelection: toModelSelection(inheritedProvider.instanceId, selection),
        explicitInstanceId: false,
        provider: inheritedProvider,
      });
    }
    if (!inheritedProvider.enabled || !projectEnabled(inheritedProvider)) {
      const enabledSiblings = providers.filter(
        (candidate) =>
          candidate.driver === inheritedProvider.driver &&
          candidate.enabled &&
          projectEnabled(candidate) &&
          explicitlyAdvertisesModel(candidate, selection.model),
      );
      const sibling = pickBestProviderCandidate({
        candidates: enabledSiblings,
        requestedProvider: inheritedProvider.driver,
        preferredInstanceId: input.preferredInstanceId,
        model: selection.model,
        isEnabledForProject: input.isEnabledForProject,
      });
      if (sibling !== undefined) {
        return Effect.succeed({
          modelSelection: toModelSelection(sibling.instanceId, selection),
          explicitInstanceId: false,
          provider: sibling,
        });
      }
    }
  }

  const matchingProviders = providers.filter(
    (candidate) =>
      candidate.enabled &&
      projectEnabled(candidate) &&
      explicitlyAdvertisesModel(candidate, selection.model),
  );
  const matchingDrivers = new Set(matchingProviders.map((candidate) => candidate.driver));
  if (matchingDrivers.size === 1) {
    const [driver] = matchingDrivers;
    const provider = pickBestProviderCandidate({
      candidates: matchingProviders,
      requestedProvider: driver,
      preferredInstanceId: input.preferredInstanceId,
      model: selection.model,
      isEnabledForProject: input.isEnabledForProject,
    });
    if (provider !== undefined) {
      return Effect.succeed({
        modelSelection: toModelSelection(provider.instanceId, selection),
        explicitInstanceId: false,
        provider,
      });
    }
  }
  if (matchingDrivers.size > 1) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `Model ${selection.model} is advertised by multiple providers (${[...matchingDrivers].join(", ")}). Pass modelSelection.provider or modelSelection.instanceId.`,
      }),
    );
  }

  const anyAdvertising = providers.some((candidate) =>
    explicitlyAdvertisesModel(candidate, selection.model),
  );
  if (inheritedProvider !== undefined && !anyAdvertising) {
    return Effect.succeed({
      modelSelection: toModelSelection(inheritedProvider.instanceId, selection),
      explicitInstanceId: false,
      provider: inheritedProvider,
    });
  }
  if (anyAdvertising) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `Model ${selection.model} is not available on any enabled provider for this project. Pass modelSelection.provider or modelSelection.instanceId.`,
      }),
    );
  }

  return Effect.fail(
    new OrchestratorMcpFailure({
      code: "invalid_request",
      message: input.missingProviderMessage,
    }),
  );
}
