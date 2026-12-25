using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using Xunit;

namespace JobMaster.IntegrationTests.RepoConformance.Signals;

[Collection("RepoConformance")]
[Trait("DB", "Postgres")]
public sealed class PostgresSignalsConformanceTests
    : RepositorySignalsConformanceTests<PostgresRepositoryFixture>
{
    public PostgresSignalsConformanceTests(PostgresRepositoryFixture fixture) : base(fixture)
    {
    }
}
