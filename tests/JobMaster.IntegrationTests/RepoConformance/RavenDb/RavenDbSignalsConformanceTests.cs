using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using JobMaster.IntegrationTests.RepoConformance.Signals;
using Xunit;

namespace JobMaster.IntegrationTests.RepoConformance.RavenDb;

[Collection("RavenDbRepoConformance")]
[Trait("DB", "RavenDb")]
public sealed class RavenDbSignalsConformanceTests
    : RepositorySignalsConformanceTests<RavenDbRepositoryFixture>
{
    public RavenDbSignalsConformanceTests(RavenDbRepositoryFixture fixture) : base(fixture)
    {
    }
}
