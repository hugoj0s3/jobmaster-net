using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Sdk;
using JobMaster.Sdk.Services;

namespace JobMaster.Engine.Cache;

/// <summary>
/// Creates <see cref="SentinelRefreshedSnapshot{T}"/>s for one cluster: it holds the cache, the sentinel service and
/// the logger, so a service only gives what it loads and how often.
/// </summary>
internal sealed class SentinelRefreshedSnapshotFactory
{
    private readonly SentinelCachedReader sentinelCachedReader;
    private readonly IJobMasterLogWriter logger;

    public SentinelRefreshedSnapshotFactory(
        IJobMasterInMemoryCache cache,
        IMasterChangesSentinelService sentinelService,
        IJobMasterLogWriter logger)
    {
        if (cache == null) throw new ArgumentNullException(nameof(cache));
        if (sentinelService == null) throw new ArgumentNullException(nameof(sentinelService));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        sentinelCachedReader = new SentinelCachedReader(cache, sentinelService);
    }

    /// <param name="cacheKey">Where the loaded value is cached.</param>
    /// <param name="sentinelKey">The sentinel that writers of this data notify.</param>
    /// <param name="load">The database call.</param>
    /// <param name="checkInterval">How often the sentinel is checked; also how old a sentinel read may be.</param>
    /// <param name="maxAge">The value is reloaded after this even without a change.</param>
    public SentinelRefreshedSnapshot<T> Create<T>(
        string cacheKey,
        string sentinelKey,
        Func<Task<T>> load,
        TimeSpan checkInterval,
        TimeSpan maxAge)
    {
        return new SentinelRefreshedSnapshot<T>(
            sentinelCachedReader, cacheKey, sentinelKey, load, checkInterval, maxAge, logger);
    }
}
