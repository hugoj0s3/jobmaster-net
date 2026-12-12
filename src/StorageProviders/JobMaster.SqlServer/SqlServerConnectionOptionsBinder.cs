using JobMaster.Sdk;
using JobMaster.SqlBase;

namespace JobMaster.SqlServer;

// JSON-config counterpart to ConfigExtensions.UseSqlServerForMaster/UseSqlServerForAgent's tablePrefix
// parameter. Mirrors RavenDbConnectionOptionsBinder/NatsJetStreamConnectionOptionsBinder's shape
// (auto-discovered by ConnectionOptionsBinderFactory the same way).
internal sealed class SqlServerConnectionOptionsBinder : IProviderOptionsBinder
{
    private static readonly HashSet<string> KnownKeys = new(StringComparer.OrdinalIgnoreCase) { "tablePrefix" };

    public string RepoType => SqlServerRepositoryConstants.RepoType;

    public void SetClusterOptions(IProviderConfigTarget target, IDictionary<string, object> options)
    {
        ValidateKeys(options);
        var tablePrefix = GetString(options, "tablePrefix");
        if (tablePrefix != null)
        {
            target.SetConnectionValue(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.TablePrefixKey, tablePrefix);
        }
    }

    public void SetAgentOptions(IProviderConfigTarget target, IDictionary<string, object> options)
    {
        ValidateKeys(options);
        var tablePrefix = GetString(options, "tablePrefix");
        if (tablePrefix != null)
        {
            target.SetConnectionValue(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.TablePrefixKey, tablePrefix);
        }
    }

    private static void ValidateKeys(IDictionary<string, object> options)
    {
        foreach (var key in options.Keys)
        {
            if (!KnownKeys.Contains(key))
            {
                throw new ArgumentException($"Unknown SQL Server connection option '{key}'. Supported: {string.Join(", ", KnownKeys)}.");
            }
        }
    }

    private static string? GetString(IDictionary<string, object> options, string key)
        => options.TryGetValue(key, out var value) ? value?.ToString() : null;
}
