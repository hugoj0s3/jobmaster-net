using JobMaster.RavenDB.Connections;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Ioc.Markups;
using JobMaster.Engine.Utils;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Queries;
using Raven.Client.Documents.Session;
using Raven.Client.Exceptions;
using Raven.Client.Json;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.RavenDB.Agents;

internal sealed class RavenDbRawMessagesDispatcherRepository : 
    JobMasterClusterAwareComponent, IAgentRawMessagesDispatcherRepository
{
    // See DestroyBucketAsync for why this needs AllowStale=false + a wait instead of the default fail-fast.
    private static readonly TimeSpan DestroyBucketStaleTimeout = TimeSpan.FromSeconds(15);

    // Retries specifically on the "connection reset by peer" pattern seen under heavy concurrent
    // bulk_docs write load (RavenException wrapping HttpRequestException/IOException/SocketException,
    // sometimes preceded by a 503 ServiceUnavailable from the server) -- RavenDB stays healthy
    // throughout this (confirmed via RestartCount/OOMKilled during benchmarking), so a short retry is
    // enough to recover rather than surfacing a transient burst-load hiccup as a hard failure. Every
    // failed attempt is logged; once attempts are exhausted the exception is rethrown, not swallowed.
    private const int MaxAttempts = 6; // 1 initial try + 5 retries
    private static TimeSpan RetryDelayFor(int retryNumber) => TimeSpan.FromMilliseconds(retryNumber * 250);

    private readonly IRavenDbDocumentStoreManager storeManager;
    private readonly IJobMasterLogger logger;
    private IDocumentStore store = null!;
    private string prefix = RavenDbConfigKeys.DefaultCollectionPrefix;

    public RavenDbRawMessagesDispatcherRepository(
        JobMasterClusterConnectionConfig clusterConnectionConfig,
        IRavenDbDocumentStoreManager storeManager,
        IJobMasterLogger logger) : base(clusterConnectionConfig)
    {
        this.storeManager = storeManager;
        this.logger = logger;
    }

    public string AgentRepoTypeId => RavenDbRepositoryConstants.RepositoryTypeId;

    public bool IsPollingBased => true;

    private string ClusterId => ClusterConnConfig.ClusterId;

    private readonly object initializeLock = new();

    public bool IsInitialized { get; private set; }

    public void Initialize(string agentConnectionId, IProviderConnectionConfig config)
    {
        lock (initializeLock)
        {
            if (IsInitialized)
                throw new InvalidOperationException($"{GetType().Name} is already initialized.");

            store = storeManager.GetOrCreateStore(config.ConnectionString, config.GetCertificate(), config.GetRequestTimeout(), config.GetPooledConnectionLifetime(), config.GetPooledConnectionIdleTimeout());
            prefix = config.GetCollectionPrefix();
            IsInitialized = true;
        }
    }

    private string CollectionName => $"{prefix}{RavenDbCollectionNames.Message}";

    // fullBucketAddressId is embedded as a raw ID segment, not re-validated -- it's always machine-built
    // by FullBucketAddressIdsUtil (e.g. "{bucketId}:Job-SavePending"), never free-form user input.
    private string BucketStreamPrefix(string fullBucketAddressId)
    {
        return RavenDbDocumentNaming.DocumentId(prefix, ClusterId, RavenDbCollectionNames.Message, fullBucketAddressId) + "/";
    }

    private string DocumentId(string fullBucketAddressId, string messageId)
    {
        return BucketStreamPrefix(fullBucketAddressId) + messageId;
    }

    public string PushMessage(string fullBucketAddressId, string payload, DateTime referenceTime, string correlationId)
    {
        return ExecuteWithRetry(() => PushMessageCore(fullBucketAddressId, payload, referenceTime, correlationId), nameof(PushMessage));
    }

    public Task<string> PushMessageAsync(string fullBucketAddressId, string payload, DateTime referenceTime, string correlationId)
    {
        return ExecuteWithRetryAsync(() => PushMessageCoreAsync(fullBucketAddressId, payload, referenceTime, correlationId), nameof(PushMessageAsync));
    }

    public Task<IList<string>> BulkPushMessageAsync(string fullBucketAddressId, IList<(string payload, DateTime referenceTime, string correlationId)> messages)
    {
        return ExecuteWithRetryAsync(() => BulkPushMessageCoreAsync(fullBucketAddressId, messages), nameof(BulkPushMessageAsync));
    }

    public Task<IList<RawMessageRecord>> PullMessagesAsync(string fullBucketAddressId, int numberOfJobs, DateTime? referenceTimeTo = null)
    {
        return ExecuteWithRetryAsync(() => PullMessagesCoreAsync(fullBucketAddressId, numberOfJobs, referenceTimeTo), nameof(PullMessagesAsync));
    }

    public Task<IList<RawMessageRecord>> LeaseMessagesAsync(string fullBucketAddressId, int numberOfJobs, TimeSpan lease)
    {
        return ExecuteWithRetryAsync(() => LeaseMessagesCoreAsync(fullBucketAddressId, numberOfJobs, lease), nameof(LeaseMessagesAsync));
    }

    public Task AckAsync(string fullBucketAddressId, IList<string> messageIds)
    {
        return ExecuteWithRetryAsync(() => AckCoreAsync(fullBucketAddressId, messageIds), nameof(AckAsync));
    }

    public Task UpdateBucketAsync(string fullBucketAddressId, IList<string> messageIds, string newFullBucketAddressId)
    {
        return ExecuteWithRetryAsync(() => UpdateBucketCoreAsync(fullBucketAddressId, messageIds, newFullBucketAddressId), nameof(UpdateBucketAsync));
    }

    public Task<bool> HasJobsAsync(string fullBucketAddressId)
    {
        return ExecuteWithRetryAsync(() => HasJobsCoreAsync(fullBucketAddressId), nameof(HasJobsAsync));
    }

    public Task DestroyBucketAsync(string fullBucketAddressId)
    {
        return ExecuteWithRetryAsync(() => DestroyBucketCoreAsync(fullBucketAddressId), nameof(DestroyBucketAsync));
    }

    public Task CreateBucketAsync(string fullBucketAddressId)
    {
        // No-op -- unlike SQL's bucket_dispatcher registry row, RavenDB needs no pre-creation; pushing
        // the first message is sufficient. Nothing talks to RavenDB here, so no retry needed.
        return Task.CompletedTask;
    }

    public Task CreateBucketIfNotExistsAsync(string fullBucketAddressId)
    {
        // No-op, like CreateBucketAsync: RavenDB needs no bucket record.
        return Task.CompletedTask;
    }

    // ---- One attempt of each operation; the public methods above retry them. ----

    private string PushMessageCore(string fullBucketAddressId, string payload, DateTime referenceTime, string correlationId)
    {
        using var session = store.OpenSession();
        var (doc, docId) = BuildMessage(fullBucketAddressId, payload, referenceTime, correlationId);
        session.Store(doc, docId);
        ApplyCollectionMetadata(session.Advanced.GetMetadataFor(doc));
        session.SaveChanges();
        return doc.MessageId;
    }

    private async Task<string> PushMessageCoreAsync(string fullBucketAddressId, string payload, DateTime referenceTime, string correlationId)
    {
        using var session = store.OpenAsyncSession();
        var (doc, docId) = BuildMessage(fullBucketAddressId, payload, referenceTime, correlationId);
        await session.StoreAsync(doc, docId);
        ApplyCollectionMetadata(session.Advanced.GetMetadataFor(doc));
        await session.SaveChangesAsync();
        return doc.MessageId;
    }

    private async Task<IList<string>> BulkPushMessageCoreAsync(string fullBucketAddressId, IList<(string payload, DateTime referenceTime, string correlationId)> messages)
    {
        if (messages.Count == 0)
            return new List<string>();

        var ids = new List<string>(messages.Count);
        await using var bulkInsert = store.BulkInsert();
        foreach (var (payload, referenceTime, correlationId) in messages)
        {
            var (doc, docId) = BuildMessage(fullBucketAddressId, payload, referenceTime, correlationId);
            var metadata = new MetadataAsDictionary { [Constants.Documents.Metadata.Collection] = CollectionName };
            await bulkInsert.StoreAsync(doc, docId, metadata);
            ids.Add(doc.MessageId);
        }

        return ids;
    }

    private async Task<IList<RawMessageRecord>> PullMessagesCoreAsync(string fullBucketAddressId, int numberOfJobs, DateTime? referenceTimeTo)
    {
        if (numberOfJobs <= 0)
            return new List<RawMessageRecord>();

        using var session = store.OpenAsyncSession();
        var where = "e.BucketAddressId = $bucket";
        if (referenceTimeTo.HasValue)
        {
            where += " and e.ReferenceTime <= $to";
        }

        // No WaitForNonStaleResults -- single-owner-per-bucket means no concurrent claimant to race
        // against, and a just-pushed message the index hasn't caught up to yet is simply picked up on
        // the next poll. LoadAsync below is a point lookup, so returned content is never stale either
        // way. Targets the static index shared with DestroyBucketAsync -- see RavenDbMessageIndexes.
        var rql = $"from index '{RavenDbMessageIndexes.ByBucketAndReferenceTimeName}' as e where {where} order by e.ReferenceTime asc select id() as Id limit 0, $limit";
        var query = session.Advanced.AsyncRawQuery<IdProjection>(rql)
            .AddParameter("bucket", fullBucketAddressId)
            .AddParameter("limit", numberOfJobs);
        if (referenceTimeTo.HasValue)
        {
            query = query.AddParameter("to", DateTime.SpecifyKind(referenceTimeTo.Value, DateTimeKind.Utc));
        }

        var ids = (await query.ToListAsync()).Select(p => p.Id).ToList();
        if (ids.Count == 0)
            return new List<RawMessageRecord>();

        var docs = await session.LoadAsync<RavenDbMessageDocument>(ids);

        var won = new List<RawMessageRecord>(ids.Count);
        foreach (var id in ids)
        {
            var doc = docs[id];
            // Already gone -- e.g. the index still listed an id from an earlier pull that already
            // deleted it. Self-correcting: just fewer results than requested this round.
            if (doc == null) continue;

            session.Delete(id);
            won.Add(ToDomain(doc));
        }

        await session.SaveChangesAsync();
        return won;
    }

    // Unlike SQL, the lease uses this process's clock (RavenDB queries have no server "now"). Optimistic concurrency:
    // if another worker changed one of these messages first, this call leases nothing and the next poll tries again.
    private async Task<IList<RawMessageRecord>> LeaseMessagesCoreAsync(string fullBucketAddressId, int numberOfJobs, TimeSpan lease)
    {
        if (numberOfJobs <= 0)
            return new List<RawMessageRecord>();

        using var session = store.OpenAsyncSession();
        session.Advanced.UseOptimisticConcurrency = true;
        var now = DateTime.UtcNow;

        var rql = $"from index '{RavenDbMessageIndexes.ByBucketAndReferenceTimeName}' as e " +
                  "where e.BucketAddressId = $bucket and (e.LeasedUntil = null or e.LeasedUntil <= $now) " +
                  "order by e.ReferenceTime asc select id() as Id limit 0, $limit";
        var ids = (await session.Advanced.AsyncRawQuery<IdProjection>(rql)
                .AddParameter("bucket", fullBucketAddressId)
                .AddParameter("now", now)
                .AddParameter("limit", numberOfJobs)
                .ToListAsync())
            .Select(p => p.Id)
            .ToList();
        if (ids.Count == 0)
            return new List<RawMessageRecord>();

        var docs = await session.LoadAsync<RavenDbMessageDocument>(ids);

        var leased = new List<RawMessageRecord>(ids.Count);
        foreach (var id in ids)
        {
            var doc = docs[id];
            // Gone, or leased since the (possibly stale) index saw it.
            if (doc == null || doc.LeasedUntil > now) continue;

            doc.LeasedUntil = now.Add(lease);
            doc.LeaseCount++;
            leased.Add(ToDomain(doc));
        }

        try
        {
            await session.SaveChangesAsync();
        }
        catch (ConcurrencyException)
        {
            return new List<RawMessageRecord>();
        }

        return leased;
    }

    private async Task AckCoreAsync(string fullBucketAddressId, IList<string> messageIds)
    {
        if (messageIds.Count == 0)
            return;

        using var session = store.OpenAsyncSession();
        foreach (var messageId in messageIds)
        {
            session.Delete(DocumentId(fullBucketAddressId, messageId));
        }

        await session.SaveChangesAsync();
    }

    // The bucket is part of the document id (HasJobsAsync streams by it), so a move is a copy under the new id plus a
    // delete, in one SaveChanges.
    private async Task UpdateBucketCoreAsync(string fullBucketAddressId, IList<string> messageIds, string newFullBucketAddressId)
    {
        if (messageIds.Count == 0)
            return;

        using var session = store.OpenAsyncSession();
        var docs = await session.LoadAsync<RavenDbMessageDocument>(messageIds.Select(id => DocumentId(fullBucketAddressId, id)));
        foreach (var doc in docs.Values.Where(d => d != null))
        {
            var moved = new RavenDbMessageDocument
            {
                MessageId = doc.MessageId,
                BucketAddressId = newFullBucketAddressId,
                Payload = doc.Payload,
                ReferenceTime = doc.ReferenceTime,
                CorrelationId = doc.CorrelationId,
                EnqueuedAt = doc.EnqueuedAt,
                LeasedUntil = null,
                LeaseCount = doc.LeaseCount,
            };
            await session.StoreAsync(moved, DocumentId(newFullBucketAddressId, doc.MessageId));
            ApplyCollectionMetadata(session.Advanced.GetMetadataFor(moved));
            session.Delete(doc);
        }

        await session.SaveChangesAsync();
    }

    private async Task<bool> HasJobsCoreAsync(string fullBucketAddressId)
    {
        using var session = store.OpenAsyncSession();
        // Streams document IDs directly rather than querying -- bypasses indexes entirely, so this is
        // never affected by index staleness (unlike a Count-by-filter query would be).
        await using var stream = await session.Advanced.StreamAsync<RavenDbMessageDocument>(startsWith: BucketStreamPrefix(fullBucketAddressId));
        return await stream.MoveNextAsync();
    }

    private async Task DestroyBucketCoreAsync(string fullBucketAddressId)
    {
        // AllowStale=false + StaleTimeout wait, deliberately not fire-and-forget: unlike the retention
        // sweeps elsewhere (safe to under-delete since a missed row is still eligible next tick), this
        // is a one-shot teardown with no follow-up -- a message missed here due to index lag would be
        // orphaned forever, not just delayed. Same static index as PullMessagesAsync. Deletes are
        // idempotent, so retrying against an already-partially-deleted set is safe.
        var rql = $"from index '{RavenDbMessageIndexes.ByBucketAndReferenceTimeName}' as e where e.BucketAddressId = $bucket";
        var query = new IndexQuery
        {
            Query = rql,
            QueryParameters = new Parameters { ["bucket"] = fullBucketAddressId },
        };
        var options = new QueryOperationOptions { AllowStale = false, StaleTimeout = DestroyBucketStaleTimeout };

        var operation = await store.Operations.SendAsync(new DeleteByQueryOperation(query, options));
        await operation.WaitForCompletionAsync();
    }

    // ---- Retry and helpers ----

    private sealed class IdProjection
    {
        public string Id { get; set; } = string.Empty;
    }

    private Task ExecuteWithRetryAsync(Func<Task> operation, string operationName)
    {
        return ExecuteWithRetryAsync(async () =>
        {
            await operation();
            return true;
        }, operationName);
    }

    private T ExecuteWithRetry<T>(Func<T> operation, string operationName)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return operation();
            }
            catch (RavenException e) when (IsConnectionResetError(e))
            {
                if (attempt >= MaxAttempts)
                {
                    logger.Error($"{operationName} failed after {MaxAttempts}/{MaxAttempts} attempts (connection reset), giving up.", JobMasterLogCategory.AgentWorker, ClusterId, e);
                    throw;
                }

                logger.Debug($"{operationName} failed on attempt {attempt}/{MaxAttempts} (connection reset), retrying.", JobMasterLogCategory.AgentWorker, ClusterId, e);
                Thread.Sleep(RetryDelayFor(attempt));
            }
        }
    }

    private async Task<T> ExecuteWithRetryAsync<T>(Func<Task<T>> operation, string operationName)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await operation();
            }
            catch (RavenException e) when (IsConnectionResetError(e))
            {
                if (attempt >= MaxAttempts)
                {
                    logger.Error($"{operationName} failed after {MaxAttempts}/{MaxAttempts} attempts (connection reset), giving up.", JobMasterLogCategory.AgentWorker, ClusterId, e);
                    throw;
                }

                logger.Debug($"{operationName} failed on attempt {attempt}/{MaxAttempts} (connection reset), retrying.", JobMasterLogCategory.AgentWorker, ClusterId, e);
                await Task.Delay(RetryDelayFor(attempt));
            }
        }
    }

    private static bool IsConnectionResetError(Exception e)
    {
        for (var current = e; current is not null; current = current.InnerException)
        {
            if (current is System.Net.Sockets.SocketException { SocketErrorCode: System.Net.Sockets.SocketError.ConnectionReset })
            {
                return true;
            }
        }

        return false;
    }

    private (RavenDbMessageDocument Doc, string DocId) BuildMessage(string fullBucketAddressId, string payload, DateTime referenceTime, string correlationId)
    {
        var messageId = JobMasterRandomUtil.NewGuid4().ToString("N");
        var doc = new RavenDbMessageDocument
        {
            MessageId = messageId,
            BucketAddressId = fullBucketAddressId,
            Payload = payload,
            ReferenceTime = DateTime.SpecifyKind(referenceTime, DateTimeKind.Utc),
            CorrelationId = correlationId,
            EnqueuedAt = DateTime.UtcNow,
        };
        return (doc, DocumentId(fullBucketAddressId, messageId));
    }

    private void ApplyCollectionMetadata(IMetadataDictionary metadata)
    {
        metadata[Constants.Documents.Metadata.Collection] = CollectionName;
    }

    private RawMessageRecord ToDomain(RavenDbMessageDocument doc)
    {
        return new RawMessageRecord
        {
            ClusterId = ClusterId,
            MessageId = doc.MessageId,
            Payload = doc.Payload,
            ReferenceTime = doc.ReferenceTime,
            CorrelationId = doc.CorrelationId,
            EnqueuedAt = doc.EnqueuedAt,
            LeaseCount = doc.LeaseCount,
        };
    }
}
