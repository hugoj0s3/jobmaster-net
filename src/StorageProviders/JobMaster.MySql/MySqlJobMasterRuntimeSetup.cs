using JobMaster.SqlBase;

namespace JobMaster.MySql;

internal class MySqlJobMasterRuntimeSetup : SqlJobMasterRuntimeSetup
{
    public override string RepoType => MySqlRepositoryConstants.RepoType;
}
