using JobMaster.Engine.Abstractions.Exceptions;
using Npgsql;
using JobMaster.Sdk;

namespace JobMaster.Postgres.Exceptions;

internal class PostgresStorageExceptionClassifier : IStorageExceptionClassifier
{
    public string RepositoryTypeId => PostgresRepositoryConstants.RepositoryTypeId;

    public StorageErrorKind? Classify(Exception ex)
    {
        if (ex is PostgresException pgEx)
        {
            switch (pgEx.SqlState)
            {
                case "40P01":
                    return StorageErrorKind.Deadlock;
                case "23505":
                    return StorageErrorKind.DuplicateKey;
                case "42P01":
                    return StorageErrorKind.SchemaNotProvisioned;
            }
        }

        return null;
    }
}
