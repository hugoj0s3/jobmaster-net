using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using JobMaster.IntegrationTests.RepoConformance.Clock;
using Xunit;

namespace JobMaster.IntegrationTests.RepoConformance.RavenDb;

[Collection("RavenDbRepoConformance")]
[Trait("DB", "RavenDb")]
public sealed class RavenDbClockRepositoryConformanceTests
    : RepositoryClockConformanceTests<RavenDbRepositoryFixture>
{
    public RavenDbClockRepositoryConformanceTests(RavenDbRepositoryFixture fixture) : base(fixture)
    {
    }
}
