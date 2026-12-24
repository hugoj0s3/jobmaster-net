using System.Collections.Concurrent;
using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Services;

namespace JobMaster.Engine.Cache;

/// <summary>
/// Creates <see cref="SentinelRefreshedSnapshot{T}"/>s for one cluster (registered once per cluster): it holds the
/// cache, the sentinel service and the logger, so a service only gives what it loads and how often. Disposing it stops
/// the loops of every snapshot it created; the runtime does that when it's disposed.
/// </summary>
internal sealed class SentinelRefreshedSnapshotFactory : IDisposable
{
    private readonly SentinelCachedReader sentinelCachedReader;
    private readonly IJobMasterLogWriter logger;
    private readonly ConcurrentBag<IDisposable> created = new();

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

    /// <param name="cacheKey">Where the loaded list is cached.</param>
    /// <param name="sentinelKey">The sentinel that writers of this data notify.</param>
    /// <param name="load">The database call.</param>
    /// <param name="checkInterval">How often the sentinel is checked; also how old a sentinel read may be.</param>
    /// <param name="maxAge">The list is reloaded after this even without a change.</param>
    public SentinelRefreshedSnapshot<T> Create<T>(
        string cacheKey,
        string sentinelKey,
        Func<Task<List<T>>> load,
        TimeSpan checkInterval,
        TimeSpan maxAge) where T : IJobMasterCloneable<T>
    {
        var snapshot = new SentinelRefreshedSnapshot<T>(
            sentinelCachedReader, cacheKey, sentinelKey, load, checkInterval, maxAge, logger);
        created.Add(snapshot);
        return snapshot;
    }

    public void Dispose()
    {
        foreach (var snapshot in created)
        {
            snapshot.Dispose();
        }
    }
}
