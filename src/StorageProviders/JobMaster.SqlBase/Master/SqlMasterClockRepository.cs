using Dapper;
using JobMaster.Sdk;
using JobMaster.Sdk.Repositories;
using JobMaster.SqlBase.Connections;

namespace JobMaster.SqlBase.Master;

/// <summary>Reads the database server's current UTC time with one provider-specific query.</summary>
internal abstract class SqlMasterClockRepository : JobMasterClusterAwareRepository, IMasterClockRepository
{
    private readonly IDbConnectionManager connManager;
    private readonly string connString;
    private readonly JobMasterConfigDictionary additionalConnConfig;

    protected SqlMasterClockRepository(IClusterConnectionConfig clusterConnectionConfig, IDbConnectionManager connManager)
        : base(clusterConnectionConfig)
    {
        this.connManager = connManager;
        connString = clusterConnectionConfig.ConnectionString;
        additionalConnConfig = clusterConnectionConfig.AdditionalConnConfig;
    }

    /// <summary>A query returning the server's current time in UTC, as a date-time without a time zone.</summary>
    protected abstract string UtcNowSql { get; }

    public async Task<DateTime> GetUtcNowAsync()
    {
        using var conn = await connManager.OpenAsync(connString, additionalConnConfig);
        var utcNow = await conn.ExecuteScalarAsync<DateTime>(UtcNowSql);
        return DateTime.SpecifyKind(utcNow, DateTimeKind.Utc);
    }
}
