using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Cache;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk.Services;

namespace JobMaster.Engine.Services.Master;

internal class MasterSignalService : JobMasterClusterAwareComponent, IMasterSignalService
{
    private static readonly SignalType[] AllTypes = (SignalType[])Enum.GetValues(typeof(SignalType));

    private readonly IMasterGenericRecordRepository repository;
    private readonly IMasterChangesSentinelService sentinel;
    private readonly JobMasterSentinelKeys sentinelKeys;
    private readonly IClusterStorageExceptionClassifier exceptionClassifier;
    private readonly IJobMasterLogger logger;
    private readonly RetryDeadlockPolicy retryDeadlockPolicy;
    private readonly Dictionary<SignalType, SentinelRefreshedSnapshot<SignalRecord>> snapshots = new();

    public MasterSignalService(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IMasterGenericRecordRepository repository,
        IMasterChangesSentinelService sentinel,
        IClusterStorageExceptionClassifier exceptionClassifier,
        SentinelRefreshedSnapshotFactory snapshotFactory,
        IJobMasterLogger logger) : base(clusterConnConfig)
    {
        this.repository = repository;
        this.sentinel = sentinel;
        this.exceptionClassifier = exceptionClassifier;
        this.logger = logger;
        sentinelKeys = JobMasterSentinelKeys.For(clusterConnConfig.ClusterId);
        retryDeadlockPolicy = new RetryDeadlockPolicy(exceptionClassifier.Classify, TimeSpan.FromMilliseconds(250), 3);

        var cacheKeys = JobMasterInMemoryKeys.For(clusterConnConfig.ClusterId);
        foreach (var type in AllTypes)
        {
            // One snapshot per type: a change to one type doesn't reload the others. The loop starts with the first
            // read, so a process that never reads signals never queries them.
            snapshots[type] = snapshotFactory.Create(
                cacheKey: cacheKeys.Signals(type),
                sentinelKey: sentinelKeys.Signals(type),
                load: () => LoadAsync(type),
                checkInterval: JobMasterConstants.SignalsAllowDiscrepancy(type),
                maxAge: JobMasterConstants.SignalsMaxAge(type));
        }
    }

    public bool Send(SignalType type, string resourceId, IDictionary<string, string>? data = null)
    {
        var entry = NewEntry(type, resourceId, data);

        sentinel.NotifyChanges(sentinelKeys.Signals(type));
        try
        {
            repository.Insert(entry);
            return true;
        }
        catch (Exception ex) when (exceptionClassifier.Classify(ex) == StorageErrorKind.DuplicateKey)
        {
            // Pending, or expired but not deleted yet.
            var existing = repository.Get(entry.GroupId, entry.EntryId, includeExpired: true);
            if (existing?.ExpiresAt > DateTime.UtcNow)
            {
                return false;
            }
        }

        // Only an expired one, not deleted yet, is replaced.
        repository.Upsert(entry);
        return true;
    }

    public async Task<bool> SendAsync(SignalType type, string resourceId, IDictionary<string, string>? data = null)
    {
        var entry = NewEntry(type, resourceId, data);

        sentinel.NotifyChanges(sentinelKeys.Signals(type));
        try
        {
            await repository.InsertAsync(entry);
            return true;
        }
        catch (Exception ex) when (exceptionClassifier.Classify(ex) == StorageErrorKind.DuplicateKey)
        {
            // Pending, or expired but not deleted yet.
            var existing = await repository.GetAsync(entry.GroupId, entry.EntryId, includeExpired: true);
            if (existing?.ExpiresAt > DateTime.UtcNow)
            {
                return false;
            }
        }

        // Only an expired one, not deleted yet, is replaced.
        await repository.UpsertAsync(entry);
        return true;
    }

    public async Task AckAsync(SignalType type, IList<string> resourceIds)
    {
        if (resourceIds == null || resourceIds.Count == 0)
        {
            return;
        }

        var groupId = GroupId(type);
        sentinel.NotifyChanges(sentinelKeys.Signals(type));
        foreach (var resourceId in resourceIds.Distinct())
        {
            await repository.DeleteAsync(groupId, resourceId);
        }
    }

    public async Task DeleteAsync(SignalType type, string resourceId, string reason)
    {
        var groupId = GroupId(type);

        // Read first: the delete doesn't say whether there was one, and only a real delete is logged.
        var existing = await repository.GetAsync(groupId, resourceId, includeExpired: true);
        if (existing == null)
        {
            return;
        }

        sentinel.NotifyChanges(sentinelKeys.Signals(type));
        await repository.DeleteAsync(groupId, resourceId);

        var category = LogCategory(type);
        logger.Warn($"{type} signal deleted without an ack: {reason}", category, resourceId);
    }

    public void Delete(SignalType type, string resourceId, string reason)
    {
        var groupId = GroupId(type);

        // Read first: the delete doesn't say whether there was one, and only a real delete is logged.
        var existing = repository.Get(groupId, resourceId, includeExpired: true);
        if (existing == null)
        {
            return;
        }

        sentinel.NotifyChanges(sentinelKeys.Signals(type));
        repository.Delete(groupId, resourceId);

        var category = LogCategory(type);
        logger.Warn($"{type} signal deleted without an ack: {reason}", category, resourceId);
    }

    public async Task<IList<SignalRecord>> GetAsync(SignalType type, params string[] resourceIds)
    {
        var query = await Snapshot(type).QueryAsync();

        // The copy can be up to the type's SignalsMaxAge old, so a signal can expire while in it.
        var now = DateTime.UtcNow;
        if (resourceIds == null || resourceIds.Length == 0)
        {
            return query.Where(x => x.ExpiresAt > now).ToList();
        }

        var ids = new HashSet<string>(resourceIds, StringComparer.Ordinal);
        return query.Where(x => x.ExpiresAt > now && ids.Contains(x.ResourceId)).ToList();
    }

    // The stored signal, with the full time to live. Data is stored as one value, so replacing an expired signal can't
    // leave keys of the previous one.
    private GenericRecordEntry NewEntry(SignalType type, string resourceId, IDictionary<string, string>? data)
    {
        if (string.IsNullOrWhiteSpace(resourceId))
            throw new ArgumentException("A signal needs the ID of the job or worker it's for.", nameof(resourceId));

        var groupId = GroupId(type);
        var sentAt = DateTime.UtcNow;
        var signal = new SignalRecord
        {
            ClusterId = ClusterConnConfig.ClusterId,
            Type = type,
            ResourceId = resourceId,
            Data = data is null ? new Dictionary<string, string>() : new Dictionary<string, string>(data),
            SentAt = sentAt,
            ExpiresAt = sentAt + JobMasterConstants.SignalsTimeToLive,
        };

        return GenericRecordEntries.Create(
            ClusterConnConfig.ClusterId,
            groupId,
            signal.ResourceId,
            signal,
            expiresAt: signal.ExpiresAt);
    }

    private async Task<List<SignalRecord>> LoadAsync(SignalType type)
    {
        var entries = await retryDeadlockPolicy.ExecAsync(() => repository.QueryAsync(GroupId(type)));
        return entries.Select(x => x.ToObject<SignalRecord>()).ToList();
    }

    private SentinelRefreshedSnapshot<SignalRecord> Snapshot(SignalType type)
        => snapshots.TryGetValue(type, out var snapshot)
            ? snapshot
            : throw new ArgumentOutOfRangeException(nameof(type), type, "Unknown signal type.");

    private static string GroupId(SignalType type) => type switch
    {
        SignalType.JobAbort => MasterGenericRecordGroupIds.JobAbortSignal,
        SignalType.WorkerGracefulStop => MasterGenericRecordGroupIds.WorkerGracefulStopSignal,
        SignalType.WorkerImmediateStop => MasterGenericRecordGroupIds.WorkerImmediateStopSignal,
        _ => throw new ArgumentOutOfRangeException(nameof(type), type, "Unknown signal type."),
    };

    private static JobMasterLogCategory LogCategory(SignalType type) => type switch
    {
        SignalType.JobAbort => JobMasterLogCategory.Job,
        SignalType.WorkerGracefulStop => JobMasterLogCategory.AgentWorker,
        SignalType.WorkerImmediateStop => JobMasterLogCategory.AgentWorker,
        _ => throw new ArgumentOutOfRangeException(nameof(type), type, "Unknown signal type."),
    };
}
