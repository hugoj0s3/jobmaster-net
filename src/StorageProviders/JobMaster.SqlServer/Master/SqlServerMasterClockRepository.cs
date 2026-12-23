using JobMaster.Sdk;
using JobMaster.SqlBase.Connections;
using JobMaster.SqlBase.Master;

namespace JobMaster.SqlServer.Master;

internal class SqlServerMasterClockRepository : SqlMasterClockRepository
{
    public SqlServerMasterClockRepository(IClusterConnectionConfig clusterConnectionConfig, IDbConnectionManager connManager)
        : base(clusterConnectionConfig, connManager)
    {
    }

    public override string MasterRepoTypeId => SqlServerRepositoryConstants.RepoType;

    protected override string UtcNowSql => "SELECT SYSUTCDATETIME()";
}
