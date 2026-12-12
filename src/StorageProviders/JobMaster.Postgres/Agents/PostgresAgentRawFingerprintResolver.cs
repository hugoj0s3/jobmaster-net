using JobMaster.SqlBase.Agents;
using JobMaster.SqlBase.Connections;
using Microsoft.Extensions.DependencyInjection;

using JobMaster.Postgres.Exceptions;

namespace JobMaster.Postgres.Agents;

internal class PostgresAgentRawFingerprintResolver : SqlAgentRawFingerprintResolver
{
    public PostgresAgentRawFingerprintResolver(IServiceProvider serviceProvider) :
        base(serviceProvider.GetRequiredKeyedService<IDbConnectionManager>(PostgresRepositoryConstants.RepoType),
            new PostgresStorageExceptionClassifier())
    {
    }

    public override string AgentRepoTypeId => PostgresRepositoryConstants.RepoType;
}