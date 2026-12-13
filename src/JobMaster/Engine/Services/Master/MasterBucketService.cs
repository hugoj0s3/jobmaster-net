using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using System;
using JobMaster.Sdk.Services;
using System.Collections.Concurrent;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.BucketSelector;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Cache;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.Engine.Services.Master;

internal class MasterBucketsService : JobMasterClusterAwareComponent, IMasterBucketsService
{
    private IMasterGenericRecordRepository masterGenericRecordRepository = null!;
    private IMasterChangesSentinelService masterChangesSentinelService = null!;
    private IMasterDistributedLockerService masterDistributedLockerService = null!;
    private IMasterAgentWorkersService masterAgentWorkersService = null!;
    private IAgentJobsDispatcherService masterAgentsDispatcherService = null!;
    private IMasterClusterConfigurationService masterClusterConfigurationService = null!;

    private readonly IJobMasterInMemoryCache jobMasterMemoryCache;
    private readonly IBucketSelectorAlgorithm bucketSelectorAlgorithm;
    private readonly SentinelCachedReader sentinelCachedReader;
    private readonly RetryDeadlockPolicy retryDeadlockPolicy;
    private readonly IJobMasterLogger logger;
    private readonly JobMasterClusterConnectionConfig clusterConnectionConfig;
    private static readonly ConcurrentDictionary<string, int> Seq = new();

    private JobMasterInMemoryKeys cacheKeys = null!;
    private JobMasterSentinelKeys sentinelKeys = null!;
    private JobMasterLockKeys lockKeys = null!;

    public MasterBucketsService(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IBucketSelectorAlgorithm bucketSelectorAlgorithm,
        IJobMasterInMemoryCache jobMasterMemoryCache,
        IMasterGenericRecordRepository masterGenericRecordRepository,
        IMasterChangesSentinelService masterChangesSentinelService,
        IMasterDistributedLockerService masterDistributedLockerService,
        IMasterAgentWorkersService masterAgentWorkersService,
        IAgentJobsDispatcherService masterAgentsDispatcherService,
        IMasterClusterConfigurationService masterClusterConfigurationService,
        IKnownExceptionIdentifier knownExceptionIdentifier,
        IJobMasterLogger logger) : base(clusterConnConfig)
    {
        this.bucketSelectorAlgorithm = bucketSelectorAlgorithm;
        this.jobMasterMemoryCache = jobMasterMemoryCache;
        this.masterGenericRecordRepository = masterGenericRecordRepository;
        this.masterChangesSentinelService = masterChangesSentinelService;
        this.masterDistributedLockerService = masterDistributedLockerService;
        this.masterAgentWorkersService = masterAgentWorkersService;
        this.masterAgentsDispatcherService = masterAgentsDispatcherService;
        this.masterClusterConfigurationService = masterClusterConfigurationService;
        this.logger = logger;
        this.clusterConnectionConfig = clusterConnConfig;

        cacheKeys = new JobMasterInMemoryKeys(clusterConnConfig.ClusterId);
        sentinelKeys = new JobMasterSentinelKeys(clusterConnConfig.ClusterId);
        lockKeys = new JobMasterLockKeys(clusterConnConfig.ClusterId);

        this.retryDeadlockPolicy = new RetryDeadlockPolicy(knownExceptionIdentifier.Identify, TimeSpan.FromMilliseconds(250), 3);
        this.sentinelCachedReader = new SentinelCachedReader(jobMasterMemoryCache, masterChangesSentinelService);
    }

    public async Task DestroyAsync(string bucketId)
    {
        var bucket = await this.masterGenericRecordRepository.GetAsync(MasterGenericRecordGroupIds.Bucket, bucketId);
        if (bucket is null)
            return;

        var bucketModel = BucketMapper.ToRecord(bucket.ToObject<BucketModel>());

        if (bucketModel.Status != BucketRecordStatus.ReadyToDelete)
        {
            logger.Error("Bucket is not ready to delete", JobMasterLogCategory.Bucket, bucketId);
            return;
        }

        if (!await BucketDestroyPolicy.CanBeSafelyDestroyedAsync(this.masterAgentsDispatcherService, bucketModel))
        {
            logger.Error("Bucket has jobs", JobMasterLogCategory.Bucket, bucketId);
            return;
        }

        this.masterChangesSentinelService.NotifyChanges(sentinelKeys.AllBuckets());
        this.masterChangesSentinelService.NotifyChanges(sentinelKeys.Bucket(bucketId));

        await masterGenericRecordRepository.DeleteAsync(MasterGenericRecordGroupIds.Bucket, bucketId);
        await this.masterAgentsDispatcherService.DestroyBucketAsync(bucketModel.GetAgentConnectionId(), bucketId);
    }

    public async Task<BucketRecord> CreateAsync(
        string agentConnectionIdValue,
        string workerId,
        JobRecordPriority priority,
        BucketRecordType type = BucketRecordType.Standard)
    {
        var agentConnectionId = new AgentConnectionIdRecord(agentConnectionIdValue);
        var worker = await this.masterAgentWorkersService.GetWorkerAsync(workerId);
        var agentConfiguration = clusterConnectionConfig.GetAgentConnectionConfig(agentConnectionId.IdValue);

        ValidateAgentAndWorker(agentConnectionId, workerId, worker, agentConfiguration);

        var bucketModel = CreateAndValidateBucketRecord(
            agentConnectionId,
            worker!.GetHostId(),
            workerId,
            priority.ToPublic(),
            worker!.Name,
            worker?.WorkerLane,
            agentConfiguration.RepoType,
            type.ToPublic());

        this.masterChangesSentinelService.NotifyChanges(sentinelKeys.AllBuckets());
        this.masterChangesSentinelService.NotifyChanges(sentinelKeys.Bucket(bucketModel.Id));

        var genericRecord = GenericRecordEntries.Create(ClusterConnConfig.ClusterId, MasterGenericRecordGroupIds.Bucket, bucketModel.Id, bucketModel);
        await masterGenericRecordRepository.InsertAsync(genericRecord);
        await this.masterAgentsDispatcherService.CreateBucketAsync(agentConnectionId, bucketModel.Id);

        return BucketMapper.ToRecord(bucketModel);
    }

    public void Update(BucketRecord bucket)
    {
        var model = BucketMapper.ToModel(bucket);
        var existing = this.masterGenericRecordRepository.Get(MasterGenericRecordGroupIds.Bucket, model.Id);
        if (existing is null)
            return;

        this.masterChangesSentinelService.NotifyChanges(sentinelKeys.AllBuckets());
        this.masterChangesSentinelService.NotifyChanges(sentinelKeys.Bucket(model.Id));

        var genericRecord = GenericRecordEntries.Create(
            ClusterConnConfig.ClusterId,
            MasterGenericRecordGroupIds.Bucket,
            model.Id,
            model);
        masterGenericRecordRepository.Upsert(genericRecord);
    }

    public async Task UpdateAsync(BucketRecord bucket)
    {
        var model = BucketMapper.ToModel(bucket);
        var bucketGenericRecord =
            await this.masterGenericRecordRepository.GetAsync(MasterGenericRecordGroupIds.Bucket, model.Id);
        if (bucketGenericRecord is null)
            return;

        this.masterChangesSentinelService.NotifyChanges(sentinelKeys.AllBuckets());
        this.masterChangesSentinelService.NotifyChanges(sentinelKeys.Bucket(model.Id));

        var genericRecord = GenericRecordEntries.Create(
            ClusterConnConfig.ClusterId,
            MasterGenericRecordGroupIds.Bucket,
            model.Id,
            model);
        await masterGenericRecordRepository.UpsertAsync(genericRecord);
    }

    public BucketRecord? SelectBucket(TimeSpan? allowedDiscrepancy, JobRecordPriority? jobPriority = null, string? workerLane = null)
    {
        return SelectBucketForJob(allowedDiscrepancy, jobPriority, workerLane);
    }

    public Task<BucketRecord?> SelectBucketAsync(TimeSpan? allowedDiscrepancy, JobRecordPriority? jobPriority = null, string? workerLane = null)
    {
        return Task.FromResult(SelectBucketForJob(allowedDiscrepancy, jobPriority, workerLane));
    }

    public BucketRecord? Get(string id, TimeSpan? allowedDiscrepancy)
    {
        return retryDeadlockPolicy.Exec(() => sentinelCachedReader.GetOrFetch(
            cacheKey: cacheKeys.Bucket(id),
            sentinelKey: sentinelKeys.Bucket(id),
            factory: () => ToRecord(masterGenericRecordRepository.Get(MasterGenericRecordGroupIds.Bucket, id)),
            allowedDiscrepancy: allowedDiscrepancy,
            valueFactoryLockDuration: TimeSpan.FromSeconds(2),
            durationToExpire: JobMasterConstants.DefaultCacheEntryExpiry));
    }

    public async Task<BucketRecord?> GetNoCacheAsync(string bucketId)
    {
        var record = await masterGenericRecordRepository.GetAsync(MasterGenericRecordGroupIds.Bucket, bucketId);
        return ToRecord(record);
    }

    public async Task<IList<BucketRecord>> QueryAllNoCacheAsync(BucketRecordStatus? bucketStatus = null)
    {
        return await QueryAsync(new MasterBucketQueryCriteria()
        {
            Status = bucketStatus,
        });
    }

    public IList<BucketRecord> QueryAllNoCache(BucketRecordStatus? bucketStatus = null)
    {
        return Query(new MasterBucketQueryCriteria()
        {
            Status = bucketStatus,
        });
    }

    public async Task<IList<BucketRecord>> QueryAsync(MasterBucketQueryCriteria criteria, TimeSpan? allowedDiscrepancy = null)
    {
        if (allowedDiscrepancy.HasValue)
        {
            var all = await Task.FromResult(GetAllBucketsFromCache(allowedDiscrepancy.Value));
            return ApplyCriteria(all, criteria);
        }

        var records = await masterGenericRecordRepository
            .QueryAsync(MasterGenericRecordGroupIds.Bucket, ToGenericRecordQueryCriteria(criteria));
        return records.Select(x => ToRecord(x)!).ToList();
    }

    public IList<BucketRecord> Query(MasterBucketQueryCriteria criteria, TimeSpan? allowedDiscrepancy = null)
    {
        if (allowedDiscrepancy.HasValue)
        {
            var all = GetAllBucketsFromCache(allowedDiscrepancy.Value);
            return ApplyCriteria(all, criteria);
        }

        var records = masterGenericRecordRepository.Query(MasterGenericRecordGroupIds.Bucket, ToGenericRecordQueryCriteria(criteria));
        return records.Select(x => ToRecord(x)!).ToList();
    }

    public async Task<int> CountAsync(MasterBucketQueryCriteria criteria)
    {
        return await masterGenericRecordRepository.CountAsync(MasterGenericRecordGroupIds.Bucket, ToGenericRecordQueryCriteria(criteria));
    }

    public int Count(MasterBucketQueryCriteria criteria)
    {
        return masterGenericRecordRepository.Count(MasterGenericRecordGroupIds.Bucket, ToGenericRecordQueryCriteria(criteria));
    }

    private BucketRecord? SelectBucketForJob(TimeSpan? allowedDiscrepancy, JobRecordPriority? jobPriority = null, string? workerLane = null)
    {
        var allBuckets = GetAllBucketsFromCache(allowedDiscrepancy ?? JobMasterConstants.BucketFastAllowDiscrepancy);

        var availableBuckets = allBuckets
            .Where(x => x.Status == BucketRecordStatus.Active)
            .Where(x => x.BucketType != BucketRecordType.Fallback)
            .Where(x => !string.IsNullOrEmpty(x.AgentWorkerId))
            .Where(x => !string.IsNullOrEmpty(x.AgentConnectionId))
            .ToList();

        var applicableBuckets = FilterApplicableBuckets(availableBuckets, jobPriority, workerLane);
        return bucketSelectorAlgorithm.Select(applicableBuckets);
    }

    private List<BucketRecord> GetAllBucketsFromCache(TimeSpan allowedDiscrepancy)
    {
        return retryDeadlockPolicy.Exec(() => sentinelCachedReader.GetOrFetch(
            cacheKey: cacheKeys.AllBuckets(),
            sentinelKey: sentinelKeys.AllBuckets(),
            factory: () =>
            {
                var records = masterGenericRecordRepository.Query(MasterGenericRecordGroupIds.Bucket, new GenericRecordQueryCriteria());
                return records.Select(ToRecord).Where(x => x != null).Select(x => x!).ToList();
            },
            allowedDiscrepancy: allowedDiscrepancy,
            valueFactoryLockDuration: TimeSpan.FromSeconds(2),
            durationToExpire: JobMasterConstants.DefaultCacheEntryExpiry));
    }

    private static IList<BucketRecord> ApplyCriteria(IList<BucketRecord> buckets, MasterBucketQueryCriteria criteria)
    {
        var query = buckets.AsEnumerable();

        if (criteria.Status.HasValue)
            query = query.Where(b => b.Status == criteria.Status.Value);

        if (criteria.Statuses.Count > 0)
            query = query.Where(b => criteria.Statuses.Contains(b.Status));

        if (!string.IsNullOrEmpty(criteria.AgentConnectionId))
            query = query.Where(b => b.AgentConnectionId == criteria.AgentConnectionId);

        if (criteria.Priority.HasValue)
            query = query.Where(b => b.Priority == criteria.Priority.Value);

        if (!string.IsNullOrEmpty(criteria.AgentWorkerId))
            query = query.Where(b => b.AgentWorkerId == criteria.AgentWorkerId);

        if (!string.IsNullOrEmpty(criteria.WorkerLane))
            query = query.Where(b => string.Equals(b.WorkerLane, criteria.WorkerLane, StringComparison.OrdinalIgnoreCase));

        if (criteria.BucketType.HasValue)
            query = query.Where(b => b.BucketType == criteria.BucketType.Value);

        if (criteria.BucketIds.Count > 0)
            query = query.Where(b => criteria.BucketIds.Contains(b.Id));

        return query.ToList();
    }

    private IList<BucketRecord> FilterApplicableBuckets(
        IList<BucketRecord> availableBuckets,
        JobRecordPriority? jobPriority,
        string? workerLane)
    {
        return availableBuckets
            .Where(b => !string.IsNullOrWhiteSpace(b?.AgentConnectionId))
            .Where(b => !jobPriority.HasValue || b.Priority == jobPriority)
            .Where(b => string.Equals(b.WorkerLane ?? string.Empty, workerLane ?? string.Empty, StringComparison.OrdinalIgnoreCase))
            .Where(b => clusterConnectionConfig.TryGetAgentConnectionConfig(b.AgentConnectionId) != null)
            .OrderByDescending(x => x.CreatedAt)
            .ToList();
    }

    private BucketModel CreateAndValidateBucketRecord(
        AgentConnectionIdRecord agentConnectionId,
        HostIdRecord hostId,
        string workerId,
        JobPriority priority,
        string workerName,
        string? workerLane,
        string repositoryTypeId,
        BucketType type)
    {
        var bucketModel = new BucketModel(ClusterConnConfig.ClusterId)
        {
            AgentConnectionId = agentConnectionId,
            AgentWorkerId = workerId,
            HostIdRecord = hostId,
            Priority = priority,
            Status = BucketStatus.Active,
            CreatedAt = DateTime.UtcNow,
            WorkerLane = workerLane,
            RepositoryTypeId = repositoryTypeId,
            BucketType = type,
        };

        if (type == BucketType.Fallback)
            bucketModel.Name = $"{workerName}:fallback:bucket-";
        else
            bucketModel.Name = $"{workerName}:{priority}:bucket-";

        var seq = Seq.AddOrUpdate(bucketModel.Name, 0, (key, oldVal) => oldVal + 1);
        bucketModel.Name += seq;

        bucketModel.Id = $"{bucketModel.Name}:{JobMasterIdGenUtil.NewShortId()}";

        if (!JobMasterStringUtils.IsValidForId(bucketModel.Id))
        {
            throw new ArgumentException(
                $"Invalid bucket ID format. Only letters, numbers, underscore (_), hyphen (-), and dot (.) are allowed. Received: '{bucketModel.Id}'",
                nameof(bucketModel.Id));
        }

        return bucketModel;
    }

    private static BucketRecord? ToRecord(GenericRecordEntry? entry)
    {
        var model = entry?.ToObject<BucketModel>();
        return model is null ? null : BucketMapper.ToRecord(model);
    }

    private void ValidateAgentAndWorker(AgentConnectionIdRecord agentConnectionId, string workerId, object? worker, object? agentConfiguration)
    {
        if (worker is null)
            throw new ArgumentException($"Worker with id {workerId} not found.", nameof(workerId));
        if (agentConfiguration is null)
            throw new ArgumentException($"Agent configuration with id {agentConnectionId} not found.", nameof(agentConnectionId));
    }

    private GenericRecordQueryCriteria ToGenericRecordQueryCriteria(MasterBucketQueryCriteria criteria)
    {
        var genericRecordQueryCriteria = new GenericRecordQueryCriteria();

        if (criteria.Status.HasValue)
        {
            genericRecordQueryCriteria.Filters.Add(new()
            {
                Key = nameof(BucketModel.Status),
                Operation = GenericFilterOperation.Eq,
                Value = (int)criteria.Status.Value,
            });
        }

        if (!string.IsNullOrEmpty(criteria.AgentConnectionId))
        {
            genericRecordQueryCriteria.Filters.Add(new()
            {
                Key = nameof(BucketModel.AgentConnectionId),
                Operation = GenericFilterOperation.Eq,
                Value = criteria.AgentConnectionId,
            });
        }

        if (!string.IsNullOrEmpty(criteria.AgentWorkerId))
        {
            genericRecordQueryCriteria.Filters.Add(new()
            {
                Key = nameof(BucketModel.AgentWorkerId),
                Operation = GenericFilterOperation.Eq,
                Value = criteria.AgentWorkerId,
            });
        }

        if (criteria.Priority.HasValue)
        {
            genericRecordQueryCriteria.Filters.Add(new()
            {
                Key = nameof(BucketModel.Priority),
                Operation = GenericFilterOperation.Eq,
                Value = (int)criteria.Priority,
            });
        }

        if (!string.IsNullOrEmpty(criteria.WorkerLane))
        {
            genericRecordQueryCriteria.Filters.Add(new()
            {
                Key = nameof(BucketModel.WorkerLane),
                Operation = GenericFilterOperation.Eq,
                Value = criteria.WorkerLane,
            });
        }

        if (criteria.BucketType.HasValue)
        {
            genericRecordQueryCriteria.Filters.Add(new()
            {
                Key = nameof(BucketModel.BucketType),
                Operation = GenericFilterOperation.Eq,
                Value = (int)criteria.BucketType.Value,
            });
        }

        if (criteria.BucketIds.Count > 0)
        {
            foreach (var id in criteria.BucketIds)
                genericRecordQueryCriteria.EntryIds.Add(id);
        }

        return genericRecordQueryCriteria;
    }
}
