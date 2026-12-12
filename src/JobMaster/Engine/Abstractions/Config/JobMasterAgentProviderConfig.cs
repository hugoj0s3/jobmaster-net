using JobMaster.Sdk;
namespace JobMaster.Engine.Abstractions.Config;

internal class JobMasterAgentProviderConfig : IProviderConnectionConfig
{
    public JobMasterAgentProviderConfig(
        string repositoryTypeId,
        string connectionString,
        JobMasterConfigDictionary? additionalConnConfig = null)
    {
        RepoType = repositoryTypeId;
        ConnectionString = connectionString;
        AdditionalConnConfig = additionalConnConfig ?? new JobMasterConfigDictionary();
    }

    public string RepoType { get; private set; }
    public string ConnectionString { get; private set; }
    public JobMasterConfigDictionary AdditionalConnConfig { get; private set; }
}
