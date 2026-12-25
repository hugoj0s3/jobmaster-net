using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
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
    private readonly RetryDeadlockPolicy retryDeadlockPolicy;
    private readonly Dictionary<SignalType, SentinelRefreshedSnapshot<SignalRecord>> snapshots = new();

    public MasterSignalService(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IMasterGenericRecordRepository repository,
        IMasterChangesSentinelService sentinel,
        IClusterStorageExceptionClassifier exceptionClassifier,
        SentinelRefreshedSnapshotFactory snapshotFactory) : base(clusterConnConfig)
    {
        this.repository = repository;
        this.sentinel = sentinel;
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
                checkInterval: JobMasterConstants.SignalsAllowDiscrepancy,
                maxAge: JobMasterConstants.SignalsMaxAge);
        }
    }

    public async Task SendAsync(SignalRecord signal)
    {
        if (signal == null) throw new ArgumentNullException(nameof(signal));
        if (string.IsNullOrWhiteSpace(signal.ResourceId))
            throw new ArgumentException("A signal needs the ID of the job or worker it's for.", nameof(signal));
        if (signal.ExpiresAt <= DateTime.UtcNow)
            throw new ArgumentException($"The signal's ExpiresAt ({signal.ExpiresAt:O}) has already passed.", nameof(signal));

        signal.ClusterId = ClusterConnConfig.ClusterId;
        signal.SentAt = DateTime.UtcNow;

        // Data is stored as one value, so replacing a signal can't leave keys of the previous one.
        var entry = GenericRecordEntries.Create(
            ClusterConnConfig.ClusterId,
            GroupId(signal.Type),
            signal.ResourceId,
            signal,
            expiresAt: signal.ExpiresAt);

        sentinel.NotifyChanges(sentinelKeys.Signals(signal.Type));
        await repository.UpsertAsync(entry);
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

    public async Task<IList<SignalRecord>> GetAsync(SignalType type, params string[] resourceIds)
    {
        var query = await Snapshot(type).QueryAsync();

        // The copy can be up to SignalsMaxAge old, so a signal can expire while in it.
        var now = DateTime.UtcNow;
        if (resourceIds == null || resourceIds.Length == 0)
        {
            return query.Where(x => x.ExpiresAt > now).ToList();
        }

        var ids = new HashSet<string>(resourceIds, StringComparer.Ordinal);
        return query.Where(x => x.ExpiresAt > now && ids.Contains(x.ResourceId)).ToList();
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
}
