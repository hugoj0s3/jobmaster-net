using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using Xunit;

namespace JobMaster.IntegrationTests.RepoConformance.Clock;

[Collection("RepoConformance")]
[Trait("DB", "Postgres")]
public sealed class PostgresClockRepositoryConformanceTests
    : RepositoryClockConformanceTests<PostgresRepositoryFixture>
{
    public PostgresClockRepositoryConformanceTests(PostgresRepositoryFixture fixture) : base(fixture)
    {
    }
}
