using JobMaster.Sdk.Utils;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Cache;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine.Services.Master;

internal class MasterAgentWorkersService : JobMasterClusterAwareComponent, IMasterAgentWorkersService
{
    private readonly IMasterChangesSentinelService masterChangesSentinelService;
    private readonly IMasterHeartbeatService masterHeartbeatService;
    private readonly IMasterGenericRecordRepository masterGenericRecordRepository;
    private readonly IMasterHostService masterHostService;

    private readonly JobMasterSentinelKeys sentinelKeys;
    private HostIdRecord? hostId;

    private readonly RetryDeadlockPolicy retryDeadlockPolicy;
    private readonly SentinelRefreshedSnapshot<AgentWorkerRecord> allWorkersSnapshot;

    public MasterAgentWorkersService(
        JobMasterClusterConnectionConfig clusterConnectionConfig,
        IMasterChangesSentinelService masterChangesSentinelService,
        IMasterHeartbeatService masterHeartbeatService,
        IMasterGenericRecordRepository masterGenericRecordRepository,
        IClusterStorageExceptionClassifier exceptionClassifier,
        IMasterHostService masterHostService,
        SentinelRefreshedSnapshotFactory snapshotFactory) : base(clusterConnectionConfig)
    {
        this.masterChangesSentinelService = masterChangesSentinelService;
        this.masterHeartbeatService = masterHeartbeatService;
        this.masterGenericRecordRepository = masterGenericRecordRepository;
        this.masterHostService = masterHostService;

        sentinelKeys = JobMasterSentinelKeys.For(clusterConnectionConfig.ClusterId);

        this.retryDeadlockPolicy =
            new RetryDeadlockPolicy(exceptionClassifier.Classify, TimeSpan.FromMilliseconds(250), 3);

        allWorkersSnapshot = snapshotFactory.Create(
            cacheKey: JobMasterInMemoryKeys.For(clusterConnectionConfig.ClusterId).AllAgentsWorkers(),
            sentinelKey: sentinelKeys.AgentsAndWorkers(),
            load: LoadAllAgentWorkersAsync,
            checkInterval: JobMasterConstants.AgentWorkersAllowDiscrepancy,
            maxAge: JobMasterConstants.DefaultCacheEntryExpiry);
    }
    
    public IList<AgentWorkerRecord> QueryWorkers(string? agentConnectionId = null, bool useCache = true)
    {
        var workers = useCache ? allWorkersSnapshot.Query() : allWorkersSnapshot.QueryFresh();
        return WithLastHeartbeats(workers.Where(x => agentConnectionId == null || x.AgentConnectionId == agentConnectionId).ToList());
    }

    public async Task<IList<AgentWorkerRecord>> QueryWorkersAsync(string? agentConnectionId = null, bool useCache = true)
    {
        var workers = useCache ? await allWorkersSnapshot.QueryAsync() : await allWorkersSnapshot.QueryFreshAsync();
        return WithLastHeartbeats(workers.Where(x => agentConnectionId == null || x.AgentConnectionId == agentConnectionId).ToList());
    }

    public AgentWorkerRecord? GetWorker(string workerId)
    {
        return WithLastHeartbeat(allWorkersSnapshot.QueryFresh().Where(x => x.Id == workerId).FirstOrDefault());
    }

    public async Task<AgentWorkerRecord?> GetWorkerAsync(string workerId)
    {
        return WithLastHeartbeat((await allWorkersSnapshot.QueryAsync()).Where(x => x.Id == workerId).FirstOrDefault());
    }

    public async Task<AgentWorkerRecord> RegisterWorkerAsync(string? agentConnectionId, string? workerName, string? workerLane,
        AgentWorkerRecordMode mode, double parallelismFactor)
    {
        var worker = await CreateValidatedWorkerAsync(agentConnectionId, workerName, workerLane, mode, parallelismFactor);
        var workerRecord = GenericRecordEntries.Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.AgentWorker, worker.Id, worker);
        NotifyChanges();
        await masterGenericRecordRepository.InsertAsync(workerRecord);
        await allWorkersSnapshot.RefreshAfterWriteAsync();

        return WithLastHeartbeat(worker.ToRecord(worker.CreatedAt))!;
    }

    public void DeleteWorker(string workerId)
    {
        var existingWorker = this.GetWorker(workerId);
        if (existingWorker == null) 
        {
            return;
        }
        
        if (existingWorker.IsAlive())
        {
            throw new InvalidOperationException($"Worker with id {workerId} is in use and cannot be deleted.");
        }
        
        NotifyChanges();
        masterGenericRecordRepository.Delete(MasterGenericRecordGroupIds.AgentWorker, workerId);
        allWorkersSnapshot.RefreshAfterWrite();
    }

    public async Task DeleteWorkerAsync(string workerId)
    {
        var existingWorker = await this.GetWorkerAsync(workerId);
        if (existingWorker == null) 
        {
            return;
        }
        
        if (existingWorker.IsAlive())
        {
            throw new InvalidOperationException($"Worker with id {workerId} is in use and cannot be deleted.");
        }
        
        NotifyChanges();
        await masterGenericRecordRepository.DeleteAsync(MasterGenericRecordGroupIds.AgentWorker, workerId);
        await allWorkersSnapshot.RefreshAfterWriteAsync();
    }

    // The snapshot holds the records with LastHeartbeat left at CreatedAt: heartbeats change all the time, so each
    // read fills them in (WithLastHeartbeat[s]).
    private async Task<List<AgentWorkerRecord>> LoadAllAgentWorkersAsync()
    {
        var allWorkerRecords = await retryDeadlockPolicy.ExecAsync(
            () => masterGenericRecordRepository.QueryAsync(MasterGenericRecordGroupIds.AgentWorker));
        return allWorkerRecords
            .Select(x => x.ToObject<StoredAgentWorker>())
            .Select(x => x.ToRecord(x.CreatedAt))
            .ToList();
    }

    private AgentWorkerRecord? WithLastHeartbeat(AgentWorkerRecord? worker)
    {
        if (worker == null) return null;

        return WithLastHeartbeats(new List<AgentWorkerRecord> { worker })[0];
    }

    private IList<AgentWorkerRecord> WithLastHeartbeats(IList<AgentWorkerRecord> workers)
    {
        var heartbeats = masterHeartbeatService.GetLastHeartbeats(ResourceHeartbeatType.AgentWorker, workers.Select(x => x.Id).ToList());

        foreach (var worker in workers)
        {
            worker.LastHeartbeat = ResolveLastHeartbeat(heartbeats.GetOrDefault<DateTime?>(worker.Id), worker.CreatedAt);
        }

        return workers;
    }

    /// <summary>
    /// Resolves the effective last-heartbeat time as whichever of the raw heartbeat and
    /// <paramref name="createdAt"/> is more recent — a worker deleted and later recreated (e.g.
    /// with a new worker record) shouldn't have a stale heartbeat log entry make it look older
    /// than it is.
    /// </summary>
    private static DateTime ResolveLastHeartbeat(DateTime? rawHeartbeat, DateTime createdAt)
        => rawHeartbeat.HasValue && rawHeartbeat.Value > createdAt ? rawHeartbeat.Value : createdAt;
    
    private async Task<StoredAgentWorker> CreateValidatedWorkerAsync(
        string? agentConnectionId,
        string? workerName,
        string? workerLane, 
        AgentWorkerRecordMode mode,
        double parallelismFactor)
    {
        if (!string.IsNullOrEmpty(workerLane) && !JobMasterStringUtils.IsValidForSegment(workerLane!, 25))
            throw new ArgumentException($"Invalid worker lane format. Only letters, numbers, underscore (_), hyphen (-) are allowed. Length must be between 1 and 25. Received: '{workerLane}'", nameof(workerLane));

        if (!string.IsNullOrEmpty(workerName) && !JobMasterStringUtils.IsValidForSegment(workerName!, 25))
            throw new ArgumentException($"Invalid worker name format. Only letters, numbers, underscore (_), hyphen (-) are allowed. Length must be between 1 and 25. Received: '{workerName}'", nameof(workerName));
        
        hostId ??= (await masterHostService.RegisterNewHostAsync()).GetHostId();
        var workerId = string.Empty;
        if (string.IsNullOrEmpty(workerName))
        {
            workerName = hostId.HostNameSanitized;
            workerName += $"-{JobMasterIdGenUtil.TimestampId()}";
            workerId = $"{hostId.IdValue}:{JobMasterIdGenUtil.NewShortId()}";
        }
        else
        {
            workerName += $"-{JobMasterIdGenUtil.TimestampId()}";
            workerId = $"{workerName}:{JobMasterIdGenUtil.NewShortId()}";
        }
        
        if (!JobMasterStringUtils.IsValidForId(workerId))
            throw new ArgumentException($"Invalid worker ID format. Only letters, numbers, underscore (_), hyphen (-), dot(.), and colon (:) are allowed. Received: '{workerId}'", nameof(workerName));
        
        var worker = new StoredAgentWorker(ClusterConnConfig.ClusterId)
        {
            AgentConnectionId = agentConnectionId ?? string.Empty,
            Name = workerName,
            Id = workerId,
            Mode = mode.ToPublic(),
            WorkerLane = workerLane,
            CreatedAt = DateTime.UtcNow,
            HostId = hostId.IdValue,
            HostDisplayName = hostId.HostDisplayName,
            ParallelismFactor = parallelismFactor
        };
        
        if (!worker.ToRecord(DateTime.UtcNow).IsValid())
            throw new ArgumentException($"Worker configuration is invalid. WorkerName='{workerName}'", nameof(workerName));
        
        return worker;
    }
    
    private void NotifyChanges()
    {
        masterChangesSentinelService.NotifyChanges(sentinelKeys.AgentsAndWorkers());
    }
    
    /// <summary>The worker as saved in generic records. Renaming or retyping a property changes what is stored.</summary>
    private class StoredAgentWorker : JobMasterBaseModel
    {
        public StoredAgentWorker(string clusterId) : base(clusterId)
        {
        }
        
        protected StoredAgentWorker() {}

        public string Id { get; set; } = string.Empty;
        public string AgentConnectionId { get; set; } = string.Empty;
        public string Name { get; set; } = string.Empty;
        public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
        
        public AgentWorkerMode Mode { get; set; } = AgentWorkerMode.Full;
        
        public string? WorkerLane { get; set; }
        
        public double ParallelismFactor { get; set; } = 1;

        public string HostId { get; set; } = null!;
        
        public string HostDisplayName { get; set; } = null!;

        public AgentWorkerRecord ToRecord(DateTime lastHeartbeat)
        {
            return new AgentWorkerRecord
            {
                ClusterId = ClusterId,
                Id = Id,
                AgentConnectionId = string.IsNullOrEmpty(AgentConnectionId) ? null : AgentConnectionId,
                Name = Name,
                LastHeartbeat = lastHeartbeat,
                CreatedAt = CreatedAt,
                WorkerLane = WorkerLane,
                Mode = Mode.ToRecord(),
                ParallelismFactor = ParallelismFactor,
                HostId = HostId,
                HostDisplayName = HostDisplayName,
            };
        }
    }
}
