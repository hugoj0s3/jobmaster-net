namespace JobMaster.Sdk;

/// <summary>
/// Thrown by a repository when an insert hits an entity (job, recurring schedule, ...) whose id already exists.
/// </summary>
public sealed class StorageDuplicateException : Exception
{
    public StorageDuplicateException(Guid id, string entityName, Exception? innerException = null)
        : base($"{entityName} with Id {id} already exists.", innerException)
    {
        Id = id;
        EntityName = entityName;
    }

    public Guid Id { get; }
    public string EntityName { get; }
}

/// <summary>
/// Thrown by a repository when an update finds a different version than the one on the record
/// (someone else updated the entity first).
/// </summary>
public class StorageVersionConflictException : Exception
{
    public StorageVersionConflictException(Guid id, string entityName, string? expectedVersion, Exception? innerException = null)
        : base($"{entityName} {id} version conflict. Expected version: {expectedVersion ?? "null"}", innerException)
    {
        Id = id;
        EntityName = entityName;
        ExpectedVersion = expectedVersion;
    }

    public Guid Id { get; }
    public string EntityName { get; }
    public string? ExpectedVersion { get; }
}
