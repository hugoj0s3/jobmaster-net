namespace JobMaster.SqlBase;

internal static class SqlRepositoryConstants
{
    /// <summary>Most items per storage call, for every SQL provider; also given to the engine for its own batching.</summary>
    public const int MaxBatchSize = 50;
}
