using JobMaster.Sdk;
using JobMaster.SqlBase.Connections;
using JobMaster.SqlBase.Master;

namespace JobMaster.MySql.Master;

internal class MySqlMasterClockRepository : SqlMasterClockRepository
{
    public MySqlMasterClockRepository(IClusterConnectionConfig clusterConnectionConfig, IDbConnectionManager connManager)
        : base(clusterConnectionConfig, connManager)
    {
    }

    public override string MasterRepoTypeId => MySqlRepositoryConstants.RepoType;

    protected override string UtcNowSql => "SELECT UTC_TIMESTAMP(6)";
}
