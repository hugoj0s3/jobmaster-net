using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using Xunit;

namespace JobMaster.IntegrationTests.RepoConformance.Signals;

[Collection("RepoConformance")]
[Trait("DB", "MySql")]
public sealed class MySqlSignalsConformanceTests
    : RepositorySignalsConformanceTests<MySqlRepositoryFixture>
{
    public MySqlSignalsConformanceTests(MySqlRepositoryFixture fixture) : base(fixture)
    {
    }
}
