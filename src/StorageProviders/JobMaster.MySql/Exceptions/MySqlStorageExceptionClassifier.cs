using JobMaster.Engine.Abstractions.Exceptions;
using MySqlConnector;
using JobMaster.Sdk;

namespace JobMaster.MySql.Exceptions;

internal class MySqlStorageExceptionClassifier : IStorageExceptionClassifier
{
    public string RepositoryTypeId => MySqlRepositoryConstants.RepositoryTypeId;

    public StorageErrorKind? Classify(Exception ex)
    {
        if (ex is MySqlException mysqlEx)
        {
            if (mysqlEx.Number == 1213)
            {
                return StorageErrorKind.Deadlock;
            }

            if (mysqlEx.Number == 1062 || mysqlEx.ErrorCode == MySqlErrorCode.DuplicateKeyEntry)
            {
                return StorageErrorKind.DuplicateKey;
            }

            if (mysqlEx.Number == 1146 || mysqlEx.ErrorCode == MySqlErrorCode.NoSuchTable)
            {
                return StorageErrorKind.SchemaNotProvisioned;
            }
        }

        return null;
    }
}
