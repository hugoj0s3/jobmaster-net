using System.Data;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.SqlBase.Connections;
using Microsoft.Data.SqlClient;
using JobMaster.Sdk;

namespace JobMaster.SqlServer;

internal class SqlServerDbConnectionManager : DbConnectionManager, IDbConnectionManager
{
    public override IDbConnection Open(
        string connectionString,
        JobMasterConfigDictionary? additionalConnConfig = null)
    {
        var conn = new SqlConnection(connectionString);
        conn.Open();

        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;";
        cmd.ExecuteNonQuery();

        return conn;
    }

    public override async Task<IDbConnection> OpenAsync(
        string connectionString,
        JobMasterConfigDictionary? additionalConnConfig = null)
    {
        var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();

        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;";
        await cmd.ExecuteNonQueryAsync();

        return conn;
    }
}
