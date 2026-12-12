using JobMaster.Sdk;
using JobMaster.SqlBase.Connections;
using JobMaster.SqlBase.Master;

namespace JobMaster.MySql.Master;

internal sealed class MySqlMasterLogsRepository : SqlMasterLogsRepository
{
    public MySqlMasterLogsRepository(
        IClusterConnectionConfig clusterConnectionConfig,
        IDbConnectionManager connManager) : base(clusterConnectionConfig, connManager)
    {
    }

    public override string MasterRepoTypeId => MySqlRepositoryConstants.RepoType;
}
