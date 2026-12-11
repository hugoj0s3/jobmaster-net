using System.Data;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.SqlBase.Connections;
using Npgsql;
using JobMaster.Sdk;

namespace JobMaster.Postgres;

internal class PostgresDbConnectionManager : DbConnectionManager, IDbConnectionManager
{
    public override IDbConnection Open(
        string connectionString,
        JobMasterConfigDictionary? additionalConnConfig = null)
    {
        var conn = new NpgsqlConnection(connectionString);
        conn.Open();

        return conn;
    }

    public override async Task<IDbConnection> OpenAsync(
        string connectionString,
        JobMasterConfigDictionary? additionalConnConfig = null)
    {
        var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();

        return conn;
    }
}
