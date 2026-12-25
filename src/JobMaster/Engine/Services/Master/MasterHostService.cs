using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using System.Diagnostics;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Cache;
using JobMaster.Engine.Utils.Extensions;
using System.Runtime;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine.Services.Master;


internal class MasterHostService : JobMasterClusterAwareComponent, IMasterHostService
{
    private readonly IMasterGenericRecordRepository masterGenericRecordRepository;
    private readonly IMasterHeartbeatService masterHeartbeatService;
    private readonly IMasterChangesSentinelService masterChangesSentinelService;
    private readonly JobMasterSentinelKeys sentinelKeys;
    private readonly RetryDeadlockPolicy retryDeadlockPolicy;
    private readonly SentinelRefreshedSnapshot<HostRecord> allHostsSnapshot;

    public MasterHostService(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IMasterGenericRecordRepository masterGenericRecordRepository,
        IMasterHeartbeatService masterHeartbeatService,
        IMasterChangesSentinelService masterChangesSentinelService,
        IClusterStorageExceptionClassifier exceptionClassifier,
        SentinelRefreshedSnapshotFactory snapshotFactory) : base(clusterConnConfig)
    {
        this.masterGenericRecordRepository = masterGenericRecordRepository;
        this.masterHeartbeatService = masterHeartbeatService;
        this.masterChangesSentinelService = masterChangesSentinelService;

        sentinelKeys = JobMasterSentinelKeys.For(clusterConnConfig.ClusterId);

        this.retryDeadlockPolicy =
            new RetryDeadlockPolicy(exceptionClassifier.Classify, TimeSpan.FromMilliseconds(250), 3);

        allHostsSnapshot = snapshotFactory.Create(
            cacheKey: JobMasterInMemoryKeys.For(clusterConnConfig.ClusterId).AllHosts(),
            sentinelKey: sentinelKeys.Hosts(),
            load: LoadAllHostsAsync,
            checkInterval: JobMasterConstants.HostsAllowDiscrepancy,
            maxAge: JobMasterConstants.DefaultCacheEntryExpiry);
    }

    public async Task<IList<HostRecord>> QueryAllAsync()
    {
        var allHostRecords = (await allHostsSnapshot.QueryAsync()).ToList();

        var resourceIds = allHostRecords.Select(x => x.Id).ToList();
        var allHeartbeats =
            masterHeartbeatService.GetLastHeartbeats(ResourceHeartbeatType.Host, resourceIds);

        foreach (var host in allHostRecords)
        {
            host.LastHeartbeat = ResolveLastHeartbeat(allHeartbeats.GetOrDefault(host.Id), host.CreatedAt);
        }

        return allHostRecords;
    }

    public async Task<HostRecord> RegisterNewHostAsync()
    {
        var hostId = new HostIdRecord(ClusterConnConfig.ClusterId, Environment.MachineName);
        var process = Process.GetCurrentProcess();

        var record = new HostRecord
        {
            ClusterId = ClusterConnConfig.ClusterId,
            Id = hostId.IdValue,
            HostDisplayName = hostId.HostDisplayName,
            ProcessId = process.Id.ToString(),
            CreatedAt = DateTime.UtcNow,
            OsDescription = System.Runtime.InteropServices.RuntimeInformation.OSDescription,
            ProcessorCount = Environment.ProcessorCount,
        };

        var genericRecord =
            GenericRecordEntries.Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.Host, record.Id, record);

        this.masterChangesSentinelService.NotifyChanges(sentinelKeys.Hosts());
        await masterGenericRecordRepository.InsertAsync(genericRecord);

        record.LastHeartbeat = record.CreatedAt;
        return record;
    }

    public async Task DeleteHostsAsync(IList<string> hostIds)
    {
        masterChangesSentinelService.NotifyChanges(sentinelKeys.Hosts());

        foreach (var hostId in hostIds)
        {
            await this.masterGenericRecordRepository.DeleteAsync(MasterGenericRecordGroupIds.Host, hostId);
        }
    }

    // LastHeartbeat isn't stored: heartbeats change all the time, so each read fills it in.
    private async Task<List<HostRecord>> LoadAllHostsAsync()
    {
        var allHostRecords = await retryDeadlockPolicy.ExecAsync(
            () => masterGenericRecordRepository.QueryAsync(MasterGenericRecordGroupIds.Host));
        return allHostRecords.Select(x => x.ToObject<HostRecord>()).ToList();
    }

    private static DateTime ResolveLastHeartbeat(DateTime? lastHeartbeatAt, DateTime createdAt)
        => lastHeartbeatAt.HasValue && lastHeartbeatAt.Value > createdAt ? lastHeartbeatAt.Value : createdAt;
}
