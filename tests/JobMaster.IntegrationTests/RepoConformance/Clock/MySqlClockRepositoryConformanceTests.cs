using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using Xunit;

namespace JobMaster.IntegrationTests.RepoConformance.Clock;

[Collection("RepoConformance")]
[Trait("DB", "MySql")]
public sealed class MySqlClockRepositoryConformanceTests
    : RepositoryClockConformanceTests<MySqlRepositoryFixture>
{
    public MySqlClockRepositoryConformanceTests(MySqlRepositoryFixture fixture) : base(fixture)
    {
    }
}
