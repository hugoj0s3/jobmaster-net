namespace JobMaster.Sdk;

/// <summary>The kinds of storage errors JobMaster reacts to (retry, skip, ask to provision the schema, ...).</summary>
public enum StorageErrorKind
{
    /// <summary>The database picked this operation as a deadlock victim; JobMaster retries it.</summary>
    Deadlock = 1,

    /// <summary>The stored version differs from the one being written; see <see cref="StorageVersionConflictException"/>.</summary>
    VersionConflict = 2,

    /// <summary>A row or document with the same id already exists; see <see cref="StorageDuplicateException"/>.</summary>
    DuplicateKey = 3,

    /// <summary>The tables, collections or indexes JobMaster needs don't exist yet.</summary>
    SchemaNotProvisioned = 4,
}

/// <summary>
/// Tells JobMaster what a provider's database exception means. Classify only the provider's own exception types
/// (e.g. <c>PostgresException</c>) and return <c>null</c> for anything else.
/// <see cref="StorageDuplicateException"/> and <see cref="StorageVersionConflictException"/> are recognized
/// without a classifier.
/// <para>To classify an exception, use <see cref="IClusterStorageExceptionClassifier"/>, which asks these.</para>
/// </summary>
public interface IStorageExceptionClassifier
{
    /// <summary>The repository type id this classifier is for, e.g. <c>"Postgres"</c>.</summary>
    string RepoType { get; }

    StorageErrorKind? Classify(Exception exception);
}
