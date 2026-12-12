using JobMaster.Sdk;
using JobMaster.SqlBase.Connections;
using JobMaster.SqlBase.Master;

namespace JobMaster.Postgres.Master;

internal sealed class PostgresMasterLogsRepository : SqlMasterLogsRepository
{
    public PostgresMasterLogsRepository(
        IClusterConnectionConfig clusterConnectionConfig,
        IDbConnectionManager connManager) : base(clusterConnectionConfig, connManager)
    {
    }

    public override string MasterRepoTypeId => PostgresRepositoryConstants.RepoType;
}
