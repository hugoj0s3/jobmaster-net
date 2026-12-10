using Dapper;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.SqlBase;
using JobMaster.SqlBase.Connections;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Postgres;

internal class PostgresJobMasterRuntimeSetup : SqlJobMasterRuntimeSetup
{
    public override string RepositoryTypeId => PostgresRepositoryConstants.RepositoryTypeId;

    public override async Task OnBeforeStartAsync(IServiceProvider mainServiceProvider)
    {
        OperationThrottlerSettingsTemplateFactory.RegisterForMaster(
            RepositoryTypeId,
            maxBatchSize: 50,
            throttlerSettingsTemplate: new OperationThrottlerSettingsTemplate(3, 1000));

        OperationThrottlerSettingsTemplateFactory.RegisterForAgent(
            RepositoryTypeId,
            maxBatchSize: 50,
            internalThrottlerSettingsTemplate: new OperationThrottlerSettingsTemplate(3, 1000),
            schedulingThrottlerSettingsTemplate: new OperationThrottlerSettingsTemplate(10, 750));

        await CreateCaseInsensitiveCollationAsync();
        await base.OnBeforeStartAsync(mainServiceProvider);
    }

    private async Task CreateCaseInsensitiveCollationAsync()
    {
        var configs = JobMasterClusterConnectionConfig.GetAllConfigs()
            .Where(cfg => cfg.RepositoryTypeId == RepositoryTypeId)
            .ToList();

        foreach (var clusterConfig in configs)
        {
            if (!clusterConfig.IsAutoProvisionSqlSchemaEnabled())
            {
                continue;
            }

            var factory = JobMasterClusterAwareComponentFactories.GetFactory(clusterConfig.ClusterId);
            var connManager = factory.ClusterServiceProvider.GetRequiredKeyedService<IDbConnectionManager>(this.RepositoryTypeId);

            using var conn = await connManager.OpenAsync(clusterConfig.ConnectionString, clusterConfig.AdditionalConnConfig);
            await conn.ExecuteAsync(PostgresRepositoryConstants.CreateCaseInsensitiveCollationSql);
        }
        
        var agentConfigs = JobMasterClusterConnectionConfig
            .GetAllConfigs()
            .SelectMany(x => x.GetAllAgentProviderConfigs().Select(a => (ClusterConfig: x, AgentConfig: a)))
            .Where(x => x.AgentConfig.RepositoryTypeId == RepositoryTypeId)
            .ToList();

        foreach (var (clusterConfig, config) in agentConfigs)
        {
            if (!clusterConfig.IsAutoProvisionSqlSchemaEnabled())
            {
                continue;
            }
            
            var factory = JobMasterClusterAwareComponentFactories.GetFactory(clusterConfig.ClusterId);
            var connManager = factory.ClusterServiceProvider.GetRequiredKeyedService<IDbConnectionManager>(config.RepositoryTypeId);

            using var conn = await connManager.OpenAsync(config.ConnectionString, config.AdditionalConnConfig);
            await conn.ExecuteAsync(PostgresRepositoryConstants.CreateCaseInsensitiveCollationSql);
        }
    }
}
