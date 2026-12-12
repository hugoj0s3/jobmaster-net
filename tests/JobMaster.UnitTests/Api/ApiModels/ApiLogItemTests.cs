using JobMaster.Sdk.Utils;
using FluentAssertions;
using JobMaster.Api.Models;
using JobMaster.Engine.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Api.ApiModels;

public class ApiLogItemTests
{
    [Fact]
    public void FromDomain_WithGuidReference_ReturnsBase64()
    {
        var guid = Guid.NewGuid();

        var item = ApiLogItem.FromDomain(new LogRecord { ReferenceId = guid.ToString("N") });

        item.ReferenceId.Should().Be(guid.ToBase64());
    }

    [Theory]
    [InlineData("bucket-1")]
    [InlineData("worker:host-a:1")]
    [InlineData("default")]
    public void FromDomain_WithNonGuidReference_ReturnsItUnchanged(string referenceId)
    {
        var item = ApiLogItem.FromDomain(new LogRecord { ReferenceId = referenceId });

        item.ReferenceId.Should().Be(referenceId);
    }

    [Fact]
    public void FromDomain_WithNullReference_ReturnsNull()
    {
        var item = ApiLogItem.FromDomain(new LogRecord { ReferenceId = null });

        item.ReferenceId.Should().BeNull();
    }

    [Fact]
    public void FromDomain_ReturnedReferenceId_AsReferenceIds_QueriesTheStoredValue()
    {
        var stored = Guid.NewGuid().ToString("N");
        var item = ApiLogItem.FromDomain(new LogRecord { ReferenceId = stored });

        var domain = new ApiLogItemQueryCriteria { ReferenceIds = new[] { item.ReferenceId! } }.ToDomainCriteria();

        JobMasterLogger.ToStoredReferenceIds(domain.ReferenceIds).Should().Contain(stored);
    }
}
