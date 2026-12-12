using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk;

namespace JobMaster.Engine.Abstractions.Exceptions;

internal class KnownExceptionIdentifier : IKnownExceptionIdentifier
{
    private readonly IReadOnlyDictionary<string, IStorageExceptionClassifier> byRepoType;

    public JobMasterClusterConnectionConfig ClusterConnConfig { get; }

    IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

    public KnownExceptionIdentifier(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IEnumerable<IStorageExceptionClassifier> strategies)
    {
        this.ClusterConnConfig = clusterConnConfig;
        // The same repo type can be registered more than once (e.g. it's used for both the
        // cluster's master connection and one of its agent connections) — keep the first
        // registration per repo type instead of throwing, since every registration for a given
        // repo type is the same stateless strategy implementation anyway.
        this.byRepoType = strategies
            .GroupBy(s => s.RepoType, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(g => g.Key, g => g.First(), StringComparer.OrdinalIgnoreCase);
    }

    public StorageErrorKind? Identify(string repoType, Exception ex)
    {
        switch (ex)
        {
            case StorageDuplicateException:
                return StorageErrorKind.DuplicateKey;
            case StorageVersionConflictException:
                return StorageErrorKind.VersionConflict;
        }

        if (byRepoType.TryGetValue(repoType, out var strategy))
        {
            return strategy.Classify(ex);
        }

        return null;
    }

    public StorageErrorKind? Identify(Exception ex)
    {
        switch (ex)
        {
            case StorageDuplicateException:
                return StorageErrorKind.DuplicateKey;
            case StorageVersionConflictException:
                return StorageErrorKind.VersionConflict;
        }
        
        foreach (var strategy in byRepoType.Values)
        {
            var result = strategy.Classify(ex);
            if (result is not null) return result;
        }

        return null;
    }
}
