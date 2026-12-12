namespace JobMaster.RavenDB;

internal static class RavenDbRepositoryConstants
{
    public const string RepoType = "RavenDB";

    /// <summary>Most items per storage call; also given to the engine for its own batching.</summary>
    public const int MaxBatchSize = 250;
}
