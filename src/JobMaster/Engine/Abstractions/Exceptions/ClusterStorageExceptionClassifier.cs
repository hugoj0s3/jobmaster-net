using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk;

namespace JobMaster.Engine.Abstractions.Exceptions;

internal class ClusterStorageExceptionClassifier : IClusterStorageExceptionClassifier
{
    private readonly IReadOnlyDictionary<string, IStorageExceptionClassifier> byRepoType;

    public JobMasterClusterConnectionConfig ClusterConnConfig { get; }

    IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

    public ClusterStorageExceptionClassifier(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IEnumerable<IStorageExceptionClassifier> classifiers)
    {
        this.ClusterConnConfig = clusterConnConfig;
        // The same repo type can be registered more than once (e.g. it's used for both the
        // cluster's master connection and one of its agent connections) — keep the first
        // registration per repo type instead of throwing, since every registration for a given
        // repo type is the same stateless classifier anyway.
        this.byRepoType = classifiers
            .GroupBy(s => s.RepoType, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(g => g.Key, g => g.First(), StringComparer.OrdinalIgnoreCase);
    }

    public StorageErrorKind? Classify(string repoType, Exception ex)
    {
        switch (ex)
        {
            case StorageDuplicateException:
                return StorageErrorKind.DuplicateKey;
            case StorageVersionConflictException:
                return StorageErrorKind.VersionConflict;
        }

        if (byRepoType.TryGetValue(repoType, out var classifier))
        {
            return classifier.Classify(ex);
        }

        return null;
    }

    public StorageErrorKind? Classify(Exception ex)
    {
        switch (ex)
        {
            case StorageDuplicateException:
                return StorageErrorKind.DuplicateKey;
            case StorageVersionConflictException:
                return StorageErrorKind.VersionConflict;
        }
        
        foreach (var classifier in byRepoType.Values)
        {
            var result = classifier.Classify(ex);
            if (result is not null) return result;
        }

        return null;
    }
}
