using JobMaster.SqlBase.Agents;
using JobMaster.SqlBase.Connections;
using Microsoft.Extensions.DependencyInjection;

using JobMaster.MySql.Exceptions;

namespace JobMaster.MySql.Agents;

internal class MySqlAgentRawFingerprintResolver : SqlAgentRawFingerprintResolver
{
    public MySqlAgentRawFingerprintResolver(IServiceProvider serviceProvider) :
        base(serviceProvider.GetRequiredKeyedService<IDbConnectionManager>(MySqlRepositoryConstants.RepoType),
            new MySqlStorageExceptionClassifier())
    {
    }

    public override string AgentRepoTypeId => MySqlRepositoryConstants.RepoType;
}
