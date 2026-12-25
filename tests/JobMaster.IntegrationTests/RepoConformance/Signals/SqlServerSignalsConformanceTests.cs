using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using Xunit;

namespace JobMaster.IntegrationTests.RepoConformance.Signals;

[Collection("RepoConformance")]
[Trait("DB", "SqlServer")]
public sealed class SqlServerSignalsConformanceTests
    : RepositorySignalsConformanceTests<SqlServerRepositoryFixture>
{
    public SqlServerSignalsConformanceTests(SqlServerRepositoryFixture fixture) : base(fixture)
    {
    }
}
