namespace JobMaster.Engine.Abstractions.LocalCache;

/// <summary>
/// A plain in-memory store: values are kept and returned as they are, never copied. Don't change a value after
/// <c>Set</c> or <c>Get</c>; a caller that hands values on copies them itself (as <c>SentinelRefreshedSnapshot</c> does).
/// </summary>
internal interface IJobMasterInMemoryCache
{
    JobMasterInMemoryCacheItem<T>? Get<T>(string key);
    JobMasterInMemoryCacheItem<T> Set<T>(string key, T value, TimeSpan? durationToExpire = null);

    public JobMasterInMemoryCacheItem<T> GetOrSet<T>(
        string key,
        Func<T> valueFactory,
        TimeSpan? valueFactoryLockDuration = null,
        TimeSpan? durationToExpire = null);

    public Task<JobMasterInMemoryCacheItem<T>> GetOrSetAsync<T>(
        string key,
        Func<Task<T>> valueFactory,
        TimeSpan? valueFactoryLockDuration = null,
        TimeSpan? durationToExpire = null);

    bool Exists(string key);
    void Remove(string key);
}