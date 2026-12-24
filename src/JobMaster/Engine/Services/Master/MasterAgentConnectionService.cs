using JobMaster.Sdk.Keys;
using JobMaster.Engine.Abstractions;
using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Cache;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine.Services.Master;

internal class MasterAgentConnectionService : JobMasterClusterAwareComponent, IMasterAgentConnectionService
{
    private readonly IMasterGenericRecordRepository masterGenericRecordRepository;
    private readonly JobMasterSentinelKeys sentinelKeys;
    private readonly JobMasterLockKeys lockKeys;
    private readonly IMasterChangesSentinelService masterChangesSentinelService;
    private readonly IMasterHeartbeatService masterHeartbeatService;
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IMasterDistributedLockerService masterDistributedLockerService;
    private readonly RetryDeadlockPolicy retryDeadlockPolicy;
    private readonly SentinelRefreshedSnapshot<StoredAgentConnection> allConnectionsSnapshot;

    public MasterAgentConnectionService(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IMasterGenericRecordRepository masterGenericRecordRepository,
        IMasterChangesSentinelService masterChangesSentinelService,
        IClusterStorageExceptionClassifier exceptionClassifier,
        IMasterHeartbeatService masterHeartbeatService,
        IMasterBucketsService masterBucketsService,
        IMasterDistributedLockerService masterDistributedLockerService,
        SentinelRefreshedSnapshotFactory snapshotFactory) : base(clusterConnConfig)
    {
        this.masterGenericRecordRepository = masterGenericRecordRepository;
        this.sentinelKeys = JobMasterSentinelKeys.For(clusterConnConfig.ClusterId);
        this.lockKeys = JobMasterLockKeys.For(clusterConnConfig.ClusterId);
        this.masterChangesSentinelService = masterChangesSentinelService;
        this.masterHeartbeatService = masterHeartbeatService;
        this.masterBucketsService = masterBucketsService;
        this.masterDistributedLockerService = masterDistributedLockerService;

        this.retryDeadlockPolicy =
            new RetryDeadlockPolicy(exceptionClassifier.Classify, TimeSpan.FromMilliseconds(250), 3);

        allConnectionsSnapshot = snapshotFactory.Create(
            cacheKey: JobMasterInMemoryKeys.For(clusterConnConfig.ClusterId).AgentConnections,
            sentinelKey: sentinelKeys.AgentConnections(),
            load: LoadAllAgentConnectionsAsync,
            checkInterval: JobMasterConstants.AgentConnectionsAllowDiscrepancy,
            maxAge: JobMasterConstants.DefaultCacheEntryExpiry);
    }

    public async Task<AgentConnectionRecord> SaveConnectionAsync(
        string agentConnectionId,
        string repositoryTypeId,
        string fingerprint,
        bool protectChanges)
    {
        var lockKey = lockKeys.AgentConnectionLock(agentConnectionId);
        var lockToken = await AcquireConnectionLockAsync(lockKey);
        try
        {
            var agentConnectionRecord = await GetRecordAsync(agentConnectionId);
            if (agentConnectionRecord is null)
            {
                agentConnectionRecord = new StoredAgentConnection(ClusterConnConfig.ClusterId)
                {
                    Id = agentConnectionId,
                    Fingerprint = fingerprint,
                    CreatedAt = DateTime.UtcNow,
                    FingerprintCreatedAt = DateTime.UtcNow,
                    RepositoryTypeId = repositoryTypeId,
                };
            }

            // Always sync to the caller's current setting so protection can be toggled by
            // changing config and restarting, not just fixed at first creation.
            agentConnectionRecord.ProtectConnectionChanges = protectChanges;

            if (agentConnectionRecord.Fingerprint != fingerprint)
            {
                agentConnectionRecord.Fingerprint = fingerprint;
                agentConnectionRecord.FingerprintCreatedAt = DateTime.UtcNow;
            }

            var record = GenericRecordEntries
                .Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.AgentConnection, agentConnectionRecord.Id,
                    agentConnectionRecord);

            masterChangesSentinelService.NotifyChanges(sentinelKeys.AgentConnections());
            await masterGenericRecordRepository.UpsertAsync(record);
            await allConnectionsSnapshot.RefreshAfterWriteAsync();

            var lastHeartbeat =
                masterHeartbeatService.GetLastHeartbeat(ResourceHeartbeatType.AgentConnection, agentConnectionId);
            return ToRecord(agentConnectionRecord, lastHeartbeat);
        }
        finally
        {
            masterDistributedLockerService.ReleaseLock(lockKey, lockToken);
        }
    }

    /// <summary>
    /// Acquires the per-connection lock, retrying briefly to ride out concurrent bootstrap from
    /// multiple processes registering the same shared connection at the same time.
    /// </summary>
    private async Task<string> AcquireConnectionLockAsync(string lockKey)
    {
        const int maxAttempts = 10;
        var delay = TimeSpan.FromMilliseconds(200);

        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            var token = masterDistributedLockerService.TryLock(lockKey, TimeSpan.FromSeconds(30));
            if (token != null)
            {
                return token;
            }

            if (attempt < maxAttempts)
            {
                await Task.Delay(delay);
            }
        }

        throw new InvalidOperationException($"Could not acquire lock '{lockKey}' to save the agent connection.");
    }

    public async Task<IList<AgentConnectionRecord>> QueryAllAsync(bool useCache = true)
    {
        var records = (useCache
            ? await allConnectionsSnapshot.QueryAsync()
            : await allConnectionsSnapshot.QueryFreshAsync()).ToList();

        var heartbeats = masterHeartbeatService.GetLastHeartbeats(
            ResourceHeartbeatType.AgentConnection,
            records.Select(x => x.Id).ToList());

        return records.Select(x => ToRecord(x, heartbeats.GetOrDefault(x.Id))).ToList();
    }

    public async Task<bool> SafeDeleteConnectionAsync(string agentConnectionId)
    {
        // Shares the same lock key as SaveConnectionAsync so a delete can never race a concurrent
        // fingerprint save/recreation for the same connection.
        var lockKey = lockKeys.AgentConnectionLock(agentConnectionId);
        var lockToken = masterDistributedLockerService.TryLock(lockKey, TimeSpan.FromSeconds(30));
        if (lockToken is null)
        {
            // Someone else is touching this connection right now — skip, the cleanup runner will retry.
            return false;
        }

        try
        {
            if (await HasBucketsAsync(agentConnectionId))
            {
                return false;
            }

            masterChangesSentinelService.NotifyChanges(sentinelKeys.AgentConnections());
            await this.masterGenericRecordRepository.DeleteAsync(MasterGenericRecordGroupIds.AgentConnection, agentConnectionId);
            await allConnectionsSnapshot.RefreshAfterWriteAsync();

            return true;
        }
        finally
        {
            masterDistributedLockerService.ReleaseLock(lockKey, lockToken);
        }
    }

    public async Task<bool> HasBucketsAsync(string agentConnectionId)
    {
        // From the database, not the snapshot: it decides whether the connection can be deleted.
        var buckets = await this.masterBucketsService.QueryAllNoCacheAsync();
        return buckets.Any(x => x.AgentConnectionId == agentConnectionId);
    }

    public async Task<AgentConnectionRecord?> GetConnectionAsync(string agentConnectionId,
        bool useCache = true)
    {
        var agentConnectionRecord = useCache
            ? (await allConnectionsSnapshot.QueryAsync()).Where(x => x.Id == agentConnectionId).FirstOrDefault()
            : await GetRecordAsync(agentConnectionId);
        if (agentConnectionRecord is null)
        {
            return null;
        }

        var lastHeartbeatAt =
            masterHeartbeatService.GetLastHeartbeat(ResourceHeartbeatType.AgentConnection, agentConnectionId);

        return ToRecord(agentConnectionRecord, lastHeartbeatAt);
    }

    private async Task<List<StoredAgentConnection>> LoadAllAgentConnectionsAsync()
    {
        var records = await retryDeadlockPolicy.ExecAsync(
            () => masterGenericRecordRepository.QueryAsync(MasterGenericRecordGroupIds.AgentConnection));
        return records.Select(x => x.ToObject<StoredAgentConnection>()).ToList();
    }

    private AgentConnectionRecord ToRecord(StoredAgentConnection stored, DateTime? lastHeartbeatAt)
    {
        var resolvedLastHeartbeatAt = lastHeartbeatAt.HasValue && lastHeartbeatAt.Value > stored.FingerprintCreatedAt
            ? lastHeartbeatAt.Value
            : stored.FingerprintCreatedAt;

        return new AgentConnectionRecord
        {
            ClusterId = ClusterConnConfig.ClusterId,
            Id = stored.Id,
            Fingerprint = stored.Fingerprint,
            CreatedAt = stored.CreatedAt,
            FingerprintCreatedAt = stored.FingerprintCreatedAt,
            LastHeartbeatAt = resolvedLastHeartbeatAt,
            RepoType = stored.RepositoryTypeId,
            ProtectConnectionChanges = stored.ProtectConnectionChanges,
        };
    }


    private async Task<StoredAgentConnection?> GetRecordAsync(string agentConnectionId)
    {
        var record = await this.masterGenericRecordRepository
            .GetAsync(MasterGenericRecordGroupIds.AgentConnection, agentConnectionId);

        if (record is null)
        {
            return null;
        }

        var agentConnectionRecord = record.ToObject<StoredAgentConnection>();
        return agentConnectionRecord;
    }

    /// <summary>The agent connection as saved in generic records. Renaming or retyping a property changes what is stored.</summary>
    private class StoredAgentConnection : JobMasterBaseModel
    {
        public StoredAgentConnection(string clusterId) : base(clusterId)
        {
        }

        protected StoredAgentConnection()
        {
        }

        public string Id { get; set; } = string.Empty;
        public string Fingerprint { get; set; } = string.Empty;
        public DateTime CreatedAt { get; set; }
        public DateTime FingerprintCreatedAt { get; set; }
        public string RepositoryTypeId { get; set; } = string.Empty;
        public bool ProtectConnectionChanges { get; set; }
    }
}
