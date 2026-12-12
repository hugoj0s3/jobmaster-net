using Dapper;
using JobMaster.Sdk;
using JobMaster.SqlBase;
using JobMaster.SqlBase.Connections;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Postgres;

internal class PostgresJobMasterRuntimeSetup : SqlJobMasterRuntimeSetup
{
    public override string RepoType => PostgresRepositoryConstants.RepoType;

    public override async Task OnBeforeStartAsync(IProviderRuntimeContext context)
    {
        await CreateCaseInsensitiveCollationAsync(context);
        await base.OnBeforeStartAsync(context);
    }

    private async Task CreateCaseInsensitiveCollationAsync(IProviderRuntimeContext context)
    {
        foreach (var cluster in context.Clusters)
        {
            var clusterConfig = cluster.Config;
            if (clusterConfig.RepoType != RepoType || !clusterConfig.IsAutoProvisionSqlSchemaEnabled())
            {
                continue;
            }

            var connManager = cluster.Services.GetRequiredKeyedService<IDbConnectionManager>(this.RepoType);

            using var conn = await connManager.OpenAsync(clusterConfig.ConnectionString, clusterConfig.AdditionalConnConfig);
            await conn.ExecuteAsync(PostgresRepositoryConstants.CreateCaseInsensitiveCollationSql);
        }

        foreach (var cluster in context.Clusters)
        {
            if (!cluster.Config.IsAutoProvisionSqlSchemaEnabled())
            {
                continue;
            }

            foreach (var config in cluster.GetAgentConnections().Where(a => a.RepoType == RepoType))
            {
                var connManager = cluster.Services.GetRequiredKeyedService<IDbConnectionManager>(config.RepoType);

                using var conn = await connManager.OpenAsync(config.ConnectionString, config.AdditionalConnConfig);
                await conn.ExecuteAsync(PostgresRepositoryConstants.CreateCaseInsensitiveCollationSql);
            }
        }
    }
}
