using JobMaster.SqlBase.Agents;
using JobMaster.SqlBase.Connections;
using Microsoft.Extensions.DependencyInjection;

using JobMaster.SqlServer.Exceptions;

namespace JobMaster.SqlServer.Agents;

internal class SqlServerAgentRawFingerprintResolver : SqlAgentRawFingerprintResolver
{
    public SqlServerAgentRawFingerprintResolver(IServiceProvider serviceProvider) :
        base(serviceProvider.GetRequiredKeyedService<IDbConnectionManager>(SqlServerRepositoryConstants.RepoType),
            new SqlServerStorageExceptionClassifier())
    {
    }

    public override string AgentRepoTypeId => SqlServerRepositoryConstants.RepoType;
}
