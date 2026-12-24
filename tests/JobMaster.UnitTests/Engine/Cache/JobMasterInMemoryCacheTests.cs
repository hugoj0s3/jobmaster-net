using FluentAssertions;
using JobMaster.Engine.Cache;
using JobMaster.Sdk;

namespace JobMaster.UnitTests.Engine.Cache;

public class JobMasterInMemoryCacheTests
{
    [Fact]
    public void ResolveExpiry_WithoutDuration_UsesDefault()
    {
        JobMasterInMemoryCache.ResolveExpiry(null).Should().Be(JobMasterConstants.DefaultCacheEntryExpiry);
    }

    [Fact]
    public void ResolveExpiry_WithinMaximum_KeepsDuration()
    {
        JobMasterInMemoryCache.ResolveExpiry(TimeSpan.FromMinutes(5)).Should().Be(TimeSpan.FromMinutes(5));
    }

    [Fact]
    public void ResolveExpiry_AboveMaximum_CutsToMaximum()
    {
        JobMasterInMemoryCache.ResolveExpiry(TimeSpan.FromDays(1)).Should().Be(JobMasterConstants.MaxCacheEntryExpiry);
    }

    [Fact]
    public void Set_AboveMaximum_ExpiresAtMaximum()
    {
        var cache = new JobMasterInMemoryCache();
        var key = $"test:{Guid.NewGuid():N}";

        var item = cache.Set(key, "value", TimeSpan.FromDays(1));

        (item.ExpiresAt - item.CreatedAt).Should().Be(JobMasterConstants.MaxCacheEntryExpiry);
        cache.Remove(key);
    }

    // A change saved while the value was loading must be newer than the entry, or the sentinel misses it.
    [Fact]
    public void GetOrSet_CreatedAt_IsBeforeTheLoad()
    {
        var cache = new JobMasterInMemoryCache();
        var key = $"test:{Guid.NewGuid():N}";
        var loadStartedAt = DateTime.MaxValue;

        var item = cache.GetOrSet(key, () =>
        {
            loadStartedAt = DateTime.UtcNow;
            Thread.Sleep(200);
            return "value";
        });

        item.CreatedAt.Should().BeOnOrBefore(loadStartedAt);
        cache.Get<string>(key)!.CreatedAt.Should().Be(item.CreatedAt);
        cache.Remove(key);
    }

    [Fact]
    public async Task GetOrSetAsync_CreatedAt_IsBeforeTheLoad()
    {
        var cache = new JobMasterInMemoryCache();
        var key = $"test:{Guid.NewGuid():N}";
        var loadStartedAt = DateTime.MaxValue;

        var item = await cache.GetOrSetAsync(key, async () =>
        {
            loadStartedAt = DateTime.UtcNow;
            await Task.Delay(200);
            return "value";
        });

        item.CreatedAt.Should().BeOnOrBefore(loadStartedAt);
        cache.Get<string>(key)!.CreatedAt.Should().Be(item.CreatedAt);
        cache.Remove(key);
    }
}
