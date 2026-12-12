using JobMaster.Sdk;
using JobMaster.Configuration;
using JobMaster.SqlBase;

namespace JobMaster.Postgres;

/// <summary>
/// Extension methods for configuring PostgreSQL as the JobMaster storage backend.
/// </summary>
public static class ConfigExtensions
{
    /// <summary>
    /// Configures the cluster master database to use PostgreSQL with the given connection string.
    /// </summary>
    /// <param name="tablePrefix">Custom table prefix for all JobMaster tables created in this database. Defaults to <c>JM_</c> when not specified.</param>
    public static T UsePostgresForMaster<T>(this T clusterConfigSelector, string connectionString, string? tablePrefix = null)
        where T : IBaseClusterConfigSelector<IClusterConfigSelector>
    {
        var target = ProviderConfiguration.From(clusterConfigSelector);
        target.SetConnectionString(connectionString);
        target.SetRepoType(PostgresRepositoryConstants.RepoType);
        if (tablePrefix != null)
            target.SetConnectionValue(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.TablePrefixKey, tablePrefix);
        return clusterConfigSelector;
    }

    /// <summary>
    /// Configures an agent connection to use PostgreSQL with the given connection string.
    /// </summary>
    /// <param name="tablePrefix">Custom table prefix for all JobMaster tables created in this database. Defaults to <c>JM_</c> when not specified.</param>
    public static T UsePostgresForAgent<T>(this T agentConfigSelector, string connectionString, string? tablePrefix = null)
        where T : IAgentConnectionProviderSelector
    {
        var target = ProviderConfiguration.From(agentConfigSelector);
        target.SetConnectionString(connectionString);
        target.SetRepoType(PostgresRepositoryConstants.RepoType);
        if (tablePrefix != null)
            target.SetConnectionValue(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.TablePrefixKey, tablePrefix);
        return agentConfigSelector;
    }

    /// <summary>
    /// Configures a standalone cluster to use PostgreSQL for both the master database and the agent,
    /// using a single shared connection string.
    /// </summary>
    /// <param name="tablePrefix">Custom table prefix for all JobMaster tables created in this database. Defaults to <c>JM_</c> when not specified.</param>
    public static IClusterStandaloneConfigSelector UsePostgres(
        this IClusterStandaloneConfigSelector standaloneConfigSelector,
        string connectionString,
        string? tablePrefix = null)
    {
        var target = ProviderConfiguration.From(standaloneConfigSelector);
        target.SetConnectionString(connectionString);
        target.SetRepoType(PostgresRepositoryConstants.RepoType);
        if (tablePrefix != null)
            target.SetConnectionValue(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.TablePrefixKey, tablePrefix);
        return standaloneConfigSelector;
    }
}
