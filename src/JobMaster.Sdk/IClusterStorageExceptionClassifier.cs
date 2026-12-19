using JobMaster.Sdk;

namespace JobMaster.Sdk;

/// <summary>
/// Tells what a storage exception means, for any database the cluster uses (master or agent). Call this one, from a
/// repository, service or runner; a provider implements <see cref="IStorageExceptionClassifier"/> instead, which
/// this one asks. It also recognizes <see cref="StorageDuplicateException"/> and
/// <see cref="StorageVersionConflictException"/>.
/// </summary>
public interface IClusterStorageExceptionClassifier : IJobMasterClusterAwareComponent
{
    /// <summary>
    /// Classifies an exception thrown by a <paramref name="repoType"/> database, or returns <c>null</c> when it
    /// isn't one JobMaster reacts to.
    /// </summary>
    StorageErrorKind? Classify(string repoType, Exception ex);

    /// <summary>
    /// Classifies an exception without knowing which database threw it: asks every provider's classifier and
    /// returns the first match. Safe, since each one matches only its own exception types (<c>SqlException</c>,
    /// <c>PostgresException</c>, <c>MySqlException</c>, ...). Prefer <see cref="Classify(string, Exception)"/>
    /// when the repo type is known.
    /// </summary>
    StorageErrorKind? Classify(Exception ex);
}
