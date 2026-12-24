using JobMaster.Sdk;
using System.Collections.Concurrent;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Utils.Extensions;

namespace JobMaster.Engine.Cache;

internal class JobMasterInMemoryCache : IJobMasterInMemoryCache
{
    private static readonly ConcurrentDictionary<string, JobMasterInMemoryCacheItem> memoryCache = new();
    private static readonly Timer CleanupTimer;
    
    static JobMasterInMemoryCache()
    {
        // Run cleanup every 5 minutes
        CleanupTimer = new Timer(CleanupExpiredItems, null, TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(5));
    }

    public JobMasterInMemoryCache()
    {
    }

    public JobMasterInMemoryCacheItem<T>? Get<T>(string key)
    {
        var cacheItem = memoryCache.GetOrDefault(key);
        if (cacheItem is null) return null;
        if (cacheItem.ExpiresAt < DateTime.UtcNow)
        {
            memoryCache.TryRemove(key, out _);
            return null;
        }

        var typedItem = cacheItem as JobMasterInMemoryCacheItem<T>;
        if (typedItem is null) return null;

        var clone = typedItem.Value.DeepCloneViaGenericEntry();
        return new JobMasterInMemoryCacheItem<T>(typedItem.CreatedAt, typedItem.ExpiresAt, clone);
    }

    public JobMasterInMemoryCacheItem<T> Set<T>(string key, T value, TimeSpan? durationToExpire = null)
        => SetCore(key, value, DateTime.UtcNow, durationToExpire);

    // createdAt is when the value was read: for a loaded value, before the load started, so a change saved during
    // the load is newer than the entry and the sentinel catches it.
    private JobMasterInMemoryCacheItem<T> SetCore<T>(string key, T value, DateTime createdAt, TimeSpan? durationToExpire)
    {
        var expiresAt = createdAt.Add(ResolveExpiry(durationToExpire));

        var snapshot = value.DeepCloneViaGenericEntry();
        var cacheItem = new JobMasterInMemoryCacheItem<T>(createdAt, expiresAt, snapshot);

        memoryCache[key] = cacheItem;

        return cacheItem;
    }

    private static ConcurrentDictionary<string, SemaphoreSlim> valueFactoryLocks = new ConcurrentDictionary<string, SemaphoreSlim>();
    public JobMasterInMemoryCacheItem<T> GetOrSet<T>(
        string key,
        Func<T> valueFactory,
        TimeSpan? valueFactoryLockDuration = null,
        TimeSpan? durationToExpire = null)
    {
        valueFactoryLockDuration ??= TimeSpan.FromSeconds(1);
        var cacheItem = Get<T>(key);
        if (cacheItem is not null) return cacheItem;

        var valueFactoryLock = valueFactoryLocks.GetOrAdd(key, _ => new SemaphoreSlim(1, 1));

        var acquired = valueFactoryLock.Wait(valueFactoryLockDuration.Value);
        if (acquired)
        {
            try
            {
                cacheItem = Get<T>(key);
                if (cacheItem is not null) return cacheItem;

                var loadStartedAt = DateTime.UtcNow;
                var value = valueFactory();
                return SetCore(key, value, loadStartedAt, durationToExpire);
            }
            finally
            {
                valueFactoryLock.Release();
            }
        }

        // Lock timed out — the lock holder will populate the cache when it finishes.
        // Do NOT call Set here: writing without the lock can overwrite the lock holder's
        // result with a value read from an older DB snapshot, bypassing sentinel detection.
        cacheItem = Get<T>(key);
        if (cacheItem is not null) return cacheItem;

        var freshLoadStartedAt = DateTime.UtcNow;
        var freshValue = valueFactory();
        cacheItem = Get<T>(key);
        if (cacheItem is not null) return cacheItem;

        return new JobMasterInMemoryCacheItem<T>(
            freshLoadStartedAt,
            freshLoadStartedAt.Add(ResolveExpiry(durationToExpire)),
            freshValue);
    }

    public async Task<JobMasterInMemoryCacheItem<T>> GetOrSetAsync<T>(
        string key,
        Func<Task<T>> valueFactory,
        TimeSpan? valueFactoryLockDuration = null,
        TimeSpan? durationToExpire = null)
    {
        valueFactoryLockDuration ??= TimeSpan.FromSeconds(1);
        var cacheItem = Get<T>(key);
        if (cacheItem is not null) return cacheItem;

        var valueFactoryLock = valueFactoryLocks.GetOrAdd(key, _ => new SemaphoreSlim(1, 1));

        var acquired = await valueFactoryLock.WaitAsync(valueFactoryLockDuration.Value);
        if (acquired)
        {
            try
            {
                cacheItem = Get<T>(key);
                if (cacheItem is not null) return cacheItem;

                var loadStartedAt = DateTime.UtcNow;
                var value = await valueFactory();
                return SetCore(key, value, loadStartedAt, durationToExpire);
            }
            finally
            {
                valueFactoryLock.Release();
            }
        }

        // Lock timed out — the lock holder will populate the cache when it finishes.
        // Do NOT call Set here: writing without the lock can overwrite the lock holder's
        // result with a value read from an older DB snapshot, bypassing sentinel detection.
        cacheItem = Get<T>(key);
        if (cacheItem is not null) return cacheItem;

        var freshLoadStartedAt = DateTime.UtcNow;
        var freshValue = await valueFactory();
        cacheItem = Get<T>(key);
        if (cacheItem is not null) return cacheItem;

        return new JobMasterInMemoryCacheItem<T>(
            freshLoadStartedAt,
            freshLoadStartedAt.Add(ResolveExpiry(durationToExpire)),
            freshValue);
    }
    
    public bool Exists(string key)
    {
        return memoryCache.TryGetValue(key, out _);
    }

    public void Remove(string key)
    {
        memoryCache.TryRemove(key, out _);
    }
    
    /// <summary>
    /// <paramref name="durationToExpire"/>, or <see cref="JobMasterConstants.DefaultCacheEntryExpiry"/> when null,
    /// cut to <see cref="JobMasterConstants.MaxCacheEntryExpiry"/>.
    /// </summary>
    internal static TimeSpan ResolveExpiry(TimeSpan? durationToExpire)
    {
        var duration = durationToExpire ?? JobMasterConstants.DefaultCacheEntryExpiry;
        return duration > JobMasterConstants.MaxCacheEntryExpiry ? JobMasterConstants.MaxCacheEntryExpiry : duration;
    }

    private static void CleanupExpiredItems(object? state)
    {
        var now = DateTime.UtcNow;
        var expiredKeys = new List<string>();
        
        // Find all expired keys
        foreach (var kvp in memoryCache)
        {
            if (kvp.Value.ExpiresAt < now)
            {
                expiredKeys.Add(kvp.Key);
            }
        }
        
        // Remove expired items
        foreach (var key in expiredKeys)
        {
            memoryCache.TryRemove(key, out _);
        }
    }
}