using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using System.Diagnostics;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Models.Hosts;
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
    private readonly IHostStatsProvider hostStatsProvider;
    private readonly JobMasterInMemoryKeys cacheKeys;
    private readonly JobMasterSentinelKeys sentinelKeys;
    private readonly IJobMasterInMemoryCache jobMasterInMemoryCache;
    private readonly RetryDeadlockPolicy retryDeadlockPolicy;
    private readonly SentinelCachedReader sentinelCachedReader;

    public MasterHostService(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IMasterGenericRecordRepository masterGenericRecordRepository,
        IMasterHeartbeatService masterHeartbeatService,
        IJobMasterInMemoryCache jobMasterInMemoryCache,
        IMasterChangesSentinelService masterChangesSentinelService,
        IClusterStorageExceptionClassifier exceptionClassifier,
        IHostStatsProvider hostStatsProvider) : base(clusterConnConfig)
    {
        this.masterGenericRecordRepository = masterGenericRecordRepository;
        this.masterHeartbeatService = masterHeartbeatService;
        this.jobMasterInMemoryCache = jobMasterInMemoryCache;
        this.masterChangesSentinelService = masterChangesSentinelService;
        this.hostStatsProvider = hostStatsProvider;

        cacheKeys = new JobMasterInMemoryKeys(clusterConnConfig.ClusterId);
        sentinelKeys = new JobMasterSentinelKeys(clusterConnConfig.ClusterId);

        this.retryDeadlockPolicy =
            new RetryDeadlockPolicy(exceptionClassifier.Classify, TimeSpan.FromMilliseconds(250), 3);

        this.sentinelCachedReader =
            new SentinelCachedReader(jobMasterInMemoryCache, masterChangesSentinelService);
    }

    public async Task<IList<HostRecord>> QueryAllAsync()
    {
        var allHostRecords = await QueryAllRecordsAsync();

        var resourceIds = allHostRecords.Select(x => x.Id).ToList();
        var allHeartbeats =
            masterHeartbeatService.GetLastHeartbeats(ResourceHeartbeatType.Host, resourceIds);

        return allHostRecords.Select(x =>
        {
            var lastHeartbeat = allHeartbeats.GetOrDefault(x.Id);
            return ToRecord(x, lastHeartbeat);
        }).ToList();
    }

    public async Task<HostRecord> RegisterNewHostAsync()
    {
        var hostId = new HostIdRecord(ClusterConnConfig.ClusterId, Environment.MachineName);
        var process = Process.GetCurrentProcess();
        var hostStats = await CaptureStatsAsync(hostId, process);
       
        var record = new StoredHost(ClusterConnConfig.ClusterId)
        {
            Id = hostId.IdValue,
            HostDisplayName = hostId.HostDisplayName,
            ProcessId = process.Id.ToString(),
            CreatedAt = DateTime.UtcNow,
            StatisticsAt = DateTime.UtcNow,
            OsDescription = System.Runtime.InteropServices.RuntimeInformation.OSDescription,
            CpuUsagePercent = hostStats.CpuUsagePercent,
            DiskAvailableBytes = hostStats.DiskAvailableBytes,
            MemoryTotalBytes = hostStats.MemoryTotalBytes,
            MemoryUsedBytes = hostStats.MemoryUsedBytes,
            ProcessorCount = hostStats.ProcessorCount,
        };

        var genericRecord =
            GenericRecordEntries.Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.Host, record.Id, record);

        this.masterChangesSentinelService.NotifyChanges(sentinelKeys.Hosts());
        await masterGenericRecordRepository.InsertAsync(genericRecord);

        return ToRecord(record, lastHeartbeatAt: null);
    }

    public async Task UpdateStatsAsync(string hostId)
    {
        var hosts = await QueryAllRecordsAsync();
        var host = hosts.FirstOrDefault(x => x.Id == hostId);
        if (host == null)
        {
            return;
        }

        var hostStats = await CaptureStatsAsync(HostIdRecord.Recover(host.HostDisplayName, hostId));
        host.CpuUsagePercent = hostStats.CpuUsagePercent;
        host.DiskAvailableBytes = hostStats.DiskAvailableBytes;
        host.MemoryTotalBytes = hostStats.MemoryTotalBytes;
        host.MemoryUsedBytes = hostStats.MemoryUsedBytes;
        host.StatisticsAt = hostStats.StatisticsAt;
        
        var genericRecord =
            GenericRecordEntries.Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.Host, host.Id, host);

        masterChangesSentinelService.NotifyChanges(sentinelKeys.Hosts());
        await masterGenericRecordRepository.UpsertAsync(genericRecord);

        masterHeartbeatService.Heartbeat(ResourceHeartbeatType.Host, hostId);
    }

    public async Task DeleteHostsAsync(IList<string> hostIds)
    {
        masterChangesSentinelService.NotifyChanges(sentinelKeys.Hosts());

        foreach (var hostId in hostIds)
        {
            await this.masterGenericRecordRepository.DeleteAsync(MasterGenericRecordGroupIds.Host, hostId);
        }
    }

    private async Task<IList<StoredHost>> QueryAllRecordsAsync()
    {
        return await retryDeadlockPolicy.ExecAsync(() => sentinelCachedReader.GetOrFetchAsync(
            cacheKey: cacheKeys.AllHosts(),
            sentinelKey: sentinelKeys.Hosts(),
            factory: FetchAllHostRecordsAsync,
            allowedDiscrepancy: JobMasterConstants.HostsAllowDiscrepancy,
            valueFactoryLockDuration: TimeSpan.FromSeconds(2),
            durationToExpire: JobMasterConstants.DefaultCacheEntryExpiry));
    }

    private async Task<IList<StoredHost>> FetchAllHostRecordsAsync()
    {
        var allHostRecords = await masterGenericRecordRepository.QueryAsync(MasterGenericRecordGroupIds.Host);
        return allHostRecords.Select(x => x.ToObject<StoredHost>()).ToList();
    }
    
    private async Task<HostStatsInfo> CaptureStatsAsync(HostIdRecord hostId, Process? process = null)
    {
        return await hostStatsProvider.GetStatsAsync();
    }
    
    private static HostRecord ToRecord(StoredHost stored, DateTime? lastHeartbeatAt)
    {
        return new HostRecord
        {
            ClusterId = stored.ClusterId,
            Id = stored.Id,
            HostDisplayName = stored.HostDisplayName,
            ProcessId = stored.ProcessId,
            OsDescription = stored.OsDescription,
            CreatedAt = stored.CreatedAt,
            CpuUsagePercent = stored.CpuUsagePercent,
            StatisticsAt = stored.StatisticsAt,
            DiskAvailableBytes = stored.DiskAvailableBytes,
            MemoryTotalBytes = stored.MemoryTotalBytes,
            MemoryUsedBytes = stored.MemoryUsedBytes,
            ProcessorCount = stored.ProcessorCount,
            LastHeartbeat = lastHeartbeatAt.HasValue && lastHeartbeatAt.Value > stored.CreatedAt ? lastHeartbeatAt.Value : stored.CreatedAt,
        };
    }

    /// <summary>The host as saved in generic records. Renaming or retyping a property changes what is stored.</summary>
    private class StoredHost : JobMasterBaseModel
    {
        public StoredHost(string clusterId) : base(clusterId)
        {
        }
        
        protected StoredHost() {}
        
        public string Id { get; internal set; } = null!;
        public string ProcessId { get; set; } = null!;
        public int? ProcessorCount { get; set; }
        public string? OsDescription { get; set; }
        public string HostDisplayName { get; internal set; } = null!;
    
        public Guid LastStatsId { get; set; }
        public DateTime StatisticsAt { get; set; }
    
        public double? CpuUsagePercent { get; set; }
        public long? MemoryTotalBytes { get; set; }
        public long? MemoryUsedBytes { get; set; }
    
        public long? DiskAvailableBytes { get; set; }
        
        public DateTime CreatedAt { get; set; }
    }
}