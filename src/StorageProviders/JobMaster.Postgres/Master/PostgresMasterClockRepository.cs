using JobMaster.Sdk;
using JobMaster.SqlBase.Connections;
using JobMaster.SqlBase.Master;

namespace JobMaster.Postgres.Master;

internal class PostgresMasterClockRepository : SqlMasterClockRepository
{
    public PostgresMasterClockRepository(IClusterConnectionConfig clusterConnectionConfig, IDbConnectionManager connManager)
        : base(clusterConnectionConfig, connManager)
    {
    }

    public override string MasterRepoTypeId => PostgresRepositoryConstants.RepoType;

    // clock_timestamp(), not now(): now() is the transaction's start.
    protected override string UtcNowSql => "SELECT clock_timestamp() AT TIME ZONE 'UTC'";
}
