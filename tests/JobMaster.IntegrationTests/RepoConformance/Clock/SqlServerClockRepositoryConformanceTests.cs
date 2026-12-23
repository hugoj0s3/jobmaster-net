using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using Xunit;

namespace JobMaster.IntegrationTests.RepoConformance.Clock;

[Collection("RepoConformance")]
[Trait("DB", "SqlServer")]
public sealed class SqlServerClockRepositoryConformanceTests
    : RepositoryClockConformanceTests<SqlServerRepositoryFixture>
{
    public SqlServerClockRepositoryConformanceTests(SqlServerRepositoryFixture fixture) : base(fixture)
    {
    }
}
