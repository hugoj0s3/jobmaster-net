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
    private readonly IMasterGenericRecordRepository repository;
    private readonly IMasterChangesSentinelService masterChangesSentinelService;
    private readonly IJobMasterLogger logger;

    private readonly RetryDeadlockPolicy retryDeadlockPolicy;
    private readonly JobMasterSentinelKeys sentinelKeys;

    // A list of one: the configuration, or the defaults when none is saved.
    private readonly SentinelRefreshedSnapshot<ClusterConfigurationRecord> configurationSnapshot;

    public MasterClusterConfigurationService(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IMasterGenericRecordRepository repository,
        IMasterChangesSentinelService masterChangesSentinelService,
        IClusterStorageExceptionClassifier exceptionClassifier,
        IJobMasterLogger logger,
        SentinelRefreshedSnapshotFactory snapshotFactory) : base(clusterConnConfig)
    {
        this.repository = repository;
        this.masterChangesSentinelService = masterChangesSentinelService;
        this.logger = logger;

        sentinelKeys = JobMasterSentinelKeys.For(clusterConnConfig.ClusterId);

        this.retryDeadlockPolicy =
            new RetryDeadlockPolicy(exceptionClassifier.Classify, TimeSpan.FromMilliseconds(250), 3);

        configurationSnapshot = snapshotFactory.Create(
            cacheKey: JobMasterInMemoryKeys.For(clusterConnConfig.ClusterId).MasterConfiguration(),
            sentinelKey: sentinelKeys.GetMasterConfiguration(),
            load: LoadAsync,
            checkInterval: JobMasterConstants.ClusterConfigurationAllowDiscrepancy,
            maxAge: JobMasterConstants.DefaultCacheEntryExpiry);
    }

    public ClusterConfigurationRecord? Get()
    {
        return configurationSnapshot.Query().FirstOrDefault();
    }

    public ClusterConfigurationRecord? GetFresh()
    {
        return configurationSnapshot.QueryFresh().FirstOrDefault();
    }

    private async Task<List<ClusterConfigurationRecord>> LoadAsync()
    {
        var configurationRecord = await retryDeadlockPolicy.ExecAsync(
            () => repository.GetAsync(MasterGenericRecordGroupIds.ClusterConfiguration, ClusterConnConfig.ClusterId));
        // Read into the engine model so fields a stored configuration doesn't have keep their defaults.
        var model = configurationRecord?.ToObject<ClusterConfigurationModel>()
                    ?? new ClusterConfigurationModel(ClusterConnConfig.ClusterId);
        return new List<ClusterConfigurationRecord> { ClusterConfigurationMapper.ToRecord(model) };
    }

    public void Save(ClusterConfigurationRecord clusterConfiguration)
    {
        masterChangesSentinelService.NotifyChanges(sentinelKeys.GetMasterConfiguration());
        var record = GenericRecordEntries.Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.ClusterConfiguration, ClusterConnConfig.ClusterId,
            ClusterConfigurationMapper.ToModel(clusterConfiguration));
        repository.Upsert(record);
        configurationSnapshot.RefreshAfterWrite();
    }

    public bool IsSaved()
    {
        var configurationRecord = repository.Get(MasterGenericRecordGroupIds.ClusterConfiguration, ClusterConnConfig.ClusterId);
        return configurationRecord != null;
    }
}
