using JobMaster.Engine.Abstractions.Exceptions;
using Microsoft.Data.SqlClient;
using JobMaster.Sdk;

namespace JobMaster.SqlServer.Exceptions;

internal class SqlServerStorageExceptionClassifier : IStorageExceptionClassifier
{
    public string RepositoryTypeId => SqlServerRepositoryConstants.RepositoryTypeId;

    public StorageErrorKind? Classify(Exception ex)
    {
        if (ex is SqlException sqlEx)
        {
            switch (sqlEx.Number)
            {
                case 1205:
                    return StorageErrorKind.Deadlock;
                case 2627:
                    return StorageErrorKind.DuplicateKey;
                case 208:
                    return StorageErrorKind.SchemaNotProvisioned;
            }
        }

        return null;
    }
}
