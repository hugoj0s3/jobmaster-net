using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk;

namespace JobMaster.Engine.Abstractions.Ioc.Definitions;

internal sealed class AgentProviderDefinition
{
    public string? AgentRepoType { get; set; }
    public string? AgentConnString { get; set; }
    public JobMasterConfigDictionary? AgentAdditionalConnConfig { get; set; }
}
