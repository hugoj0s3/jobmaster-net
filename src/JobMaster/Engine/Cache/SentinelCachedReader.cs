using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Engine.Abstractions.Services.Master;

namespace JobMaster.Engine.Cache;

/// <summary>
/// Reads a value through the in-memory cache, using a change sentinel to decide
/// when the cached entry is still fresh and falling back to a user-supplied factory
/// (with singleflight coalescing) on miss or staleness.
/// </summary>
/// <remarks>
/// <para>
/// The fetch flow on every call is:
/// <list type="number">
///   <item><description>Look up <c>cacheKey</c> in the cache.</description></item>
///   <item><description>If the entry exists and the sentinel reports no changes after the entry was
///   created (within <c>allowedDiscrepancy</c>), return the cached value — even if that value is
///   <see langword="null"/>. This preserves negative caching: a factory that returned <see langword="null"/>
///   keeps short-circuiting subsequent reads until the sentinel fires or the entry expires.</description></item>
///   <item><description>If the entry exists but the sentinel reports newer changes, evict it from the
///   cache so the next step does not see a stale singleflight winner.</description></item>
///   <item><description>Call <c>IJobMasterInMemoryCache.GetOrSetAsync</c>, which coalesces concurrent callers onto a single execution of
///   <paramref>factory</paramref> and stores the result.</description></item>
/// </list>
/// </para>
/// <para>
/// This type does NOT retry on transient database errors: put <c>RetryDeadlockPolicy</c> inside the
/// factory when the query may surface provider-specific deadlock exceptions (as the services' snapshot loads do).
/// </para>
/// <para>
/// Factory exceptions propagate untouched. The singleflight semaphore inside
/// <c>GetOrSetAsync</c> is released via <c>try/finally</c>, so a thrown factory does not poison
/// the lock or cache a failure value.
/// </para>
/// </remarks>
internal class SentinelCachedReader
{
    private readonly IJobMasterInMemoryCache cache;
    private readonly IMasterChangesSentinelService sentinelService;

    /// <summary>
    /// Creates a reader bound to a specific cache and sentinel service. Both collaborators
    /// are expected to be cluster-scoped — instances of this reader should not cross
    /// cluster boundaries.
    /// </summary>
    public SentinelCachedReader(
        IJobMasterInMemoryCache cache,
        IMasterChangesSentinelService sentinelService)
    {
        this.cache = cache;
        this.sentinelService = sentinelService;
    }

    /// <summary>
    /// Returns the cached value when fresh; otherwise invokes <paramref name="factory"/> under singleflight and
    /// returns the produced value.
    /// </summary>
    /// <param name="cacheKey">Key the value is stored under in the in-memory cache.</param>
    /// <param name="sentinelKey">Sentinel key consulted to decide whether the cached entry is still fresh. Producers
    /// of changes to the underlying data must call <c>IMasterChangesSentinelService.NotifyChanges</c> with this same
    /// key.</param>
    /// <param name="factory">Invoked once per cache miss/staleness across concurrent callers. May return
    /// <see langword="null"/>; the result is cached either way.</param>
    /// <param name="allowedDiscrepancy">Forwarded to <see cref="IMasterChangesSentinelService.HasChangesAfter"/>:
    /// how old a sentinel read may be. <see langword="null"/> means strict comparison.</param>
    /// <param name="valueFactoryLockDuration">How long a contending caller waits on the singleflight semaphore before
    /// invoking the factory itself.</param>
    /// <param name="durationToExpire">TTL applied to the cache entry. Sentinel invalidation is the primary freshness
    /// mechanism; this is the safety net.</param>
    public async Task<T> GetOrFetchAsync<T>(
        string cacheKey,
        string sentinelKey,
        Func<Task<T>> factory,
        TimeSpan? allowedDiscrepancy = null,
        TimeSpan? valueFactoryLockDuration = null,
        TimeSpan? durationToExpire = null)
    {
        var (found, freshValue) = TryReadFresh<T>(cacheKey, sentinelKey, allowedDiscrepancy);
        if (found)
        {
            return freshValue;
        }

        var cacheItem = await cache.GetOrSetAsync(
            cacheKey,
            factory,
            valueFactoryLockDuration: valueFactoryLockDuration,
            durationToExpire: durationToExpire);

        return cacheItem.Value!;
    }

    /// <summary>
    /// Removes the cached value, so the next <see cref="GetOrFetchAsync{T}"/> for
    /// <paramref name="cacheKey"/> calls its factory.
    /// </summary>
    public void Invalidate(string cacheKey)
    {
        cache.Remove(cacheKey);
    }

    /// <summary>
    /// Inspects the cache and sentinel to decide whether a fresh value is already available.
    /// Returns <c>(true, value)</c> when the cached entry is still fresh; returns
    /// <c>(false, default)</c> when the entry is missing or stale. Stale entries are removed
    /// here so the subsequent <c>GetOrSetAsync</c> call does not short-circuit on the stale value.
    /// </summary>
    private (bool Found, T Value) TryReadFresh<T>(string cacheKey, string sentinelKey, TimeSpan? allowedDiscrepancy)
    {
        var cached = cache.Get<T>(cacheKey);
        if (cached is null)
        {
            return (false, default!);
        }

        if (!sentinelService.HasChangesAfter(sentinelKey, cached.CreatedAt, allowedDiscrepancy))
        {
            return (true, cached.Value!);
        }

        cache.Remove(cacheKey);
        return (false, default!);
    }
}
