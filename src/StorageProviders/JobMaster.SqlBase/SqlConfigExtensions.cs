using JobMaster.Sdk;
using JobMaster.SqlBase;
using JobMaster.Configuration;

namespace JobMaster;

/// <summary>
/// Extension methods for shared SQL configuration options available to all SQL-backed providers
/// (PostgreSQL, SQL Server, MySQL).
/// </summary>
public static class SqlConfigExtensions
{
    /// <summary>
    /// Disables automatic schema provisioning on startup.
    /// Use this when you manage the database schema yourself (e.g. via migrations)
    /// and do not want JobMaster to create or alter tables.
    /// </summary>
    public static T DisableAutoProvisionSqlSchema<T>(this T clusterConfigSelector)
        where T : IBaseClusterConfigSelector<IClusterConfigSelector>
    {
        ProviderConfiguration.From(clusterConfigSelector).SetConnectionValue(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.DisableAutoProvisionSchemaKey, true);
        return clusterConfigSelector;
    }

    /// <inheritdoc cref="DisableAutoProvisionSqlSchema{T}"/>
    public static IClusterStandaloneConfigSelector DisableAutoProvisionSqlSchema(this IClusterStandaloneConfigSelector standaloneConfigSelector)
    {
        ProviderConfiguration.From(standaloneConfigSelector).SetConnectionValue(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.DisableAutoProvisionSchemaKey, true);
        return standaloneConfigSelector;
    }

    internal static bool IsAutoProvisionSqlSchemaEnabled(this IClusterConnectionConfig clusterConnectionConfig)
    {
        return clusterConnectionConfig.AdditionalConnConfig.TryGetValue<bool>(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.DisableAutoProvisionSchemaKey) != true;
    }
}
