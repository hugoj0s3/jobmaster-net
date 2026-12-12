using JobMaster.SqlBase;

namespace JobMaster.SqlServer;

internal class SqlServerJobMasterRuntimeSetup : SqlJobMasterRuntimeSetup
{
    public override string RepoType => SqlServerRepositoryConstants.RepoType;
}
