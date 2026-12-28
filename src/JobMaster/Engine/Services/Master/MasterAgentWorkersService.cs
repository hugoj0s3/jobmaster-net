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
    private readonly IMasterSignalService signalService;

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
        IMasterSignalService signalService,
        SentinelRefreshedSnapshotFactory snapshotFactory) : base(clusterConnectionConfig)
    {
        this.masterChangesSentinelService = masterChangesSentinelService;
        this.masterHeartbeatService = masterHeartbeatService;
        this.masterGenericRecordRepository = masterGenericRecordRepository;
        this.masterHostService = masterHostService;
        this.signalService = signalService;

        sentinelKeys = JobMasterSentinelKeys.For(clusterConnectionConfig.ClusterId);

        this.retryDeadlockPolicy =
            new RetryDeadlockPolicy(exceptionClassifier.Classify, TimeSpan.FromMilliseconds(250), 3);

        allWorkersSnapshot = snapshotFactory.Create(
            cacheKey: JobMasterInMemoryKeys.For(clusterConnectionConfig.ClusterId).AllAgentsWorkers(),
            sentinelKey: sentinelKeys.AgentsAndWorkers(),
            load: LoadAllAgentWorkersAsync,
            checkInterval: JobMasterConstants.AgentWorkersAllowDiscrepancy,
            maxAge: JobMasterConstants.MasterRecordsMaxAge);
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
        return WithLastHeartbeat(allWorkersSnapshot.Query().Where(x => x.Id == workerId).FirstOrDefault());
    }

    public async Task<AgentWorkerRecord?> GetWorkerAsync(string workerId)
    {
        return WithLastHeartbeat((await allWorkersSnapshot.QueryAsync()).Where(x => x.Id == workerId).FirstOrDefault());
    }

    public async Task<AgentWorkerRecord?> GetWorkerFreshAsync(string workerId)
    {
        return WithLastHeartbeat((await allWorkersSnapshot.QueryFreshAsync()).Where(x => x.Id == workerId).FirstOrDefault());
    }

    public async Task<AgentWorkerRecord> RegisterWorkerAsync(string? agentConnectionId, string? workerName, string? workerLane,
        AgentWorkerRecordMode mode, double parallelismFactor)
    {
        var worker = await CreateValidatedWorkerAsync(agentConnectionId, workerName, workerLane, mode, parallelismFactor);
        var workerRecord = GenericRecordEntries.Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.AgentWorker, worker.Id, worker);
        NotifyChanges();
        await masterGenericRecordRepository.InsertAsync(workerRecord);

        return WithLastHeartbeat(worker)!;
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
    }

    // Read from the database, not the copy in memory: the record is written back whole.
    public async Task MarkStoppingAsync(string workerId, TimeSpan period)
    {
        var entry = await masterGenericRecordRepository.GetAsync(MasterGenericRecordGroupIds.AgentWorker, workerId);
        if (entry == null)
        {
            return;
        }

        var worker = ToWorker(entry);
        if (!TryMarkStopping(worker, period))
        {
            return;
        }

        var workerRecord = GenericRecordEntries.Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.AgentWorker, worker.Id, worker);
        NotifyChanges();
        await masterGenericRecordRepository.UpsertAsync(workerRecord);
    }

    public void MarkStopping(string workerId, TimeSpan period)
    {
        var entry = masterGenericRecordRepository.Get(MasterGenericRecordGroupIds.AgentWorker, workerId);
        if (entry == null)
        {
            return;
        }

        var worker = ToWorker(entry);
        if (!TryMarkStopping(worker, period))
        {
            return;
        }

        var workerRecord = GenericRecordEntries.Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.AgentWorker, worker.Id, worker);
        NotifyChanges();
        masterGenericRecordRepository.Upsert(workerRecord);
    }

    // The earliest end wins: an immediate stop (zero) during a graceful one cuts the period to now, a graceful one
    // after an immediate one changes nothing. false = nothing to save.
    private static bool TryMarkStopping(AgentWorkerRecord worker, TimeSpan period)
    {
        var now = DateTime.UtcNow;
        if (!worker.StoppingSince.HasValue)
        {
            worker.StoppingSince = now;
            worker.StopGracePeriod = period;
            return true;
        }

        var currentPeriod = worker.StopGracePeriod ?? TimeSpan.Zero;
        var currentEnd = worker.StoppingSince.Value + currentPeriod;
        var newEnd = now + period;
        if (newEnd >= currentEnd)
        {
            return false;
        }

        worker.StopGracePeriod = newEnd - worker.StoppingSince.Value;
        return true;
    }

    // A stop is a signal the worker reads (WorkerStopCoordinatorRunner) and acks at the end of its stop. A worker that
    // isn't alive would never read it: NotAccepted. One already pending (Send returns false) means the stop is already
    // requested: still Accepted.
    public async Task<WorkerStopResult> TryStopGracefullyAsync(string workerId, TimeSpan? period = null)
    {
        var gracefulStopPeriod = period ?? JobMasterConstants.DefaultGracefulStopPeriod;
        if (gracefulStopPeriod < JobMasterConstants.MinGracefulStopPeriod)
        {
            var message = $"The graceful stop period must be at least {JobMasterConstants.MinGracefulStopPeriod}. Received: {gracefulStopPeriod}.";
            throw new ArgumentException(message, nameof(period));
        }

        var data = WorkerStopSignals.GracefulStopData(gracefulStopPeriod);
        return await TrySendStopAsync(SignalType.WorkerGracefulStop, workerId, data);
    }

    public async Task<WorkerStopResult> TryStopImmediatelyAsync(string workerId)
    {
        return await TrySendStopAsync(SignalType.WorkerImmediateStop, workerId, data: null);
    }

    private async Task<WorkerStopResult> TrySendStopAsync(SignalType type, string workerId, IDictionary<string, string>? data)
    {
        var worker = await GetWorkerAsync(workerId);
        if (worker == null)
        {
            return WorkerStopResult.NotFound;
        }

        if (!worker.IsAlive())
        {
            return WorkerStopResult.NotAccepted;
        }

        await signalService.SendAsync(type, worker.Id, data);
        return WorkerStopResult.Accepted;
    }

    // LastHeartbeat isn't stored: heartbeats change all the time, so each read fills it in (WithLastHeartbeat[s]).
    private async Task<List<AgentWorkerRecord>> LoadAllAgentWorkersAsync()
    {
        var allWorkerRecords = await retryDeadlockPolicy.ExecAsync(
            () => masterGenericRecordRepository.QueryAsync(MasterGenericRecordGroupIds.AgentWorker));
        return allWorkerRecords.Select(ToWorker).ToList();
    }

    private static AgentWorkerRecord ToWorker(GenericRecordEntry entry)
    {
        var worker = entry.ToObject<AgentWorkerRecord>();
        // Workers saved before 0.0.14 stored a missing connection as an empty string.
        if (string.IsNullOrEmpty(worker.AgentConnectionId))
        {
            worker.AgentConnectionId = null;
        }

        return worker;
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
    
    private async Task<AgentWorkerRecord> CreateValidatedWorkerAsync(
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
        
        var worker = new AgentWorkerRecord
        {
            ClusterId = ClusterConnConfig.ClusterId,
            AgentConnectionId = string.IsNullOrEmpty(agentConnectionId) ? null : agentConnectionId,
            Name = workerName,
            Id = workerId,
            Mode = mode,
            WorkerLane = workerLane,
            CreatedAt = DateTime.UtcNow,
            HostId = hostId.IdValue,
            HostDisplayName = hostId.HostDisplayName,
            ParallelismFactor = parallelismFactor
        };
        
        if (!worker.IsValid())
            throw new ArgumentException($"Worker configuration is invalid. WorkerName='{workerName}'", nameof(workerName));
        
        return worker;
    }
    
    private void NotifyChanges()
    {
        masterChangesSentinelService.NotifyChanges(sentinelKeys.AgentsAndWorkers());
    }
}
