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
}
