using JobMaster.Sdk;
using Raven.Client.Exceptions;

namespace JobMaster.RavenDB.Exceptions;

internal class RavenDbStorageExceptionClassifier : IStorageExceptionClassifier
{
    public string RepoType => RavenDbRepositoryConstants.RepoType;

    public StorageErrorKind? Classify(Exception ex)
    {
        // A document stored with the empty change vector ("must not exist") that already exists. Checked on RavenDB
        // 7.2: the expected change vector comes back empty only then; an update that lost a race, or one of a missing
        // document, carries the change vector it sent. Cluster-wide transactions report their conflicts another way.
        if (ex is ConcurrencyException concurrency &&
            ex is not ClusterTransactionConcurrencyException &&
            string.IsNullOrEmpty(concurrency.ExpectedChangeVector))
        {
            return StorageErrorKind.DuplicateKey;
        }

        return null;
    }
}
