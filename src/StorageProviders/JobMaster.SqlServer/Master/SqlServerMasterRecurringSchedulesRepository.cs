using JobMaster.Sdk;
using System.Data;
using Dapper;
using JobMaster.SqlBase;
using JobMaster.SqlBase.Connections;
using JobMaster.SqlBase.Extensions;
using JobMaster.SqlBase.Master;
using JobMaster.SqlBase.Scripts;

using JobMaster.SqlServer.Exceptions;

namespace JobMaster.SqlServer.Master;

internal class SqlServerMasterRecurringSchedulesRepository : SqlMasterRecurringSchedulesRepository
{
    public SqlServerMasterRecurringSchedulesRepository(
        IClusterConnectionConfig clusterConnectionConfig,
        IDbConnectionManager connectionManager) : base(clusterConnectionConfig, connectionManager, new SqlServerStorageExceptionClassifier())
    {
    }

    public override string MasterRepoTypeId => SqlServerRepositoryConstants.RepoType;

    protected override string UpdateToLockTableHint => "WITH (UPDLOCK, READPAST)";

}
