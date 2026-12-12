using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Cache;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine.Services.Master;

internal class MasterClusterConfigurationService : JobMasterClusterAwareComponent, IMasterClusterConfigurationService
{
    private IMasterGenericRecordRepository repository = null!;
    private IMasterChangesSentinelService masterChangesSentinelService = null!;
    private readonly IJobMasterLogger logger;

    private readonly IJobMasterInMemoryCache cache;
    private readonly RetryDeadlockPolicy retryDeadlockPolicy;
    private readonly SentinelCachedReader sentinelCachedReader;

    private JobMasterSentinelKeys sentinelKeys = null!;
    private JobMasterInMemoryKeys cacheKeys = null!;

    public MasterClusterConfigurationService(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IJobMasterInMemoryCache cache,
        IMasterGenericRecordRepository repository,
        IMasterChangesSentinelService masterChangesSentinelService,
        IKnownExceptionIdentifier knownExceptionIdentifier,
        IJobMasterLogger logger) : base(clusterConnConfig)
    {
        this.cache = cache;
        this.repository = repository;
        this.masterChangesSentinelService = masterChangesSentinelService;
        this.logger = logger;

        sentinelKeys = new JobMasterSentinelKeys(clusterConnConfig.ClusterId);
        cacheKeys = new JobMasterInMemoryKeys(ClusterConnConfig.ClusterId);

        this.retryDeadlockPolicy =
            new RetryDeadlockPolicy(knownExceptionIdentifier.Identify, TimeSpan.FromMilliseconds(250), 3);

        this.sentinelCachedReader =
            new SentinelCachedReader(cache, masterChangesSentinelService);
    }

    public ClusterConfigurationRecord? Get()
    {
        return retryDeadlockPolicy.Exec(() => sentinelCachedReader.GetOrFetch(
            cacheKey: cacheKeys.MasterConfiguration(),
            sentinelKey: sentinelKeys.GetMasterConfiguration(),
            factory: FetchFromRepo,
            allowedDiscrepancy: JobMasterConstants.ClusterConfigurationAllowDiscrepancy,
            valueFactoryLockDuration: TimeSpan.FromSeconds(2),
            durationToExpire: JobMasterConstants.DefaultCacheEntryExpiry));
    }

    public ClusterConfigurationRecord? GetFresh()
    {
        // Bypass the sentinel check but still warm the cache so subsequent Get() calls
        // don't double-fetch.
        var configurationModel = retryDeadlockPolicy.Exec(FetchFromRepo);
        cache.Set(cacheKeys.MasterConfiguration(), configurationModel);
        return configurationModel;
    }

    private ClusterConfigurationRecord FetchFromRepo()
    {
        var configurationRecord = repository.Get(MasterGenericRecordGroupIds.ClusterConfiguration, ClusterConnConfig.ClusterId);
        // Read into the engine model so fields a stored configuration doesn't have keep their defaults.
        var model = configurationRecord?.ToObject<ClusterConfigurationModel>()
                    ?? new ClusterConfigurationModel(ClusterConnConfig.ClusterId);
        return ClusterConfigurationMapper.ToRecord(model);
    }

    public void Save(ClusterConfigurationRecord clusterConfiguration)
    {
        masterChangesSentinelService.NotifyChanges(sentinelKeys.GetMasterConfiguration(), DateTime.UtcNow);
        var record = GenericRecordEntries.Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.ClusterConfiguration, ClusterConnConfig.ClusterId,
            ClusterConfigurationMapper.ToModel(clusterConfiguration));
        repository.Upsert(record);
    }

    public bool IsSaved()
    {
        var configurationRecord = repository.Get(MasterGenericRecordGroupIds.ClusterConfiguration, ClusterConnConfig.ClusterId);
        return configurationRecord != null;
    }
}
