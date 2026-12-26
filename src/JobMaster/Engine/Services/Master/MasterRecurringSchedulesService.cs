using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Extensibility;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Models;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine.Services.Master;

internal class MasterRecurringSchedulesService : JobMasterClusterAwareComponent, IMasterRecurringSchedulesService
{
    private readonly IMasterDistributedLockerService masterDistributedLockerService;
    private IMasterRecurringSchedulesRepository masterRecurringSchedulesRepository = null!;
    private JobMasterLockKeys jobMasterLockKeys = null!;
    private readonly OperationThrottler operationThrottler;
    private readonly IJobMasterLogger logger;
    private readonly IClusterStorageExceptionClassifier exceptionClassifier;
    
    private readonly OperationThrottler acquireOperationThrottler = new(1, 5000);
    private readonly RetryDeadlockPolicy retryDeadlockPolicy;

    public MasterRecurringSchedulesService(
        IMasterDistributedLockerService masterDistributedLockerService,
        JobMasterClusterConnectionConfig clusterConnConfig,
        IMasterRecurringSchedulesRepository masterRecurringSchedulesRepository,
        IJobMasterLogger logger,
        IClusterStorageExceptionClassifier exceptionClassifier)
        : base(clusterConnConfig)
    {
        this.masterDistributedLockerService = masterDistributedLockerService;
        this.masterRecurringSchedulesRepository = masterRecurringSchedulesRepository;
        this.logger = logger;
        this.exceptionClassifier = exceptionClassifier;

        jobMasterLockKeys = JobMasterLockKeys.For(clusterConnConfig.ClusterId);
        operationThrottler = OperationThrottlerSettingsFactory.GetMasterThrottler(clusterConnConfig.ClusterId);
        retryDeadlockPolicy = new RetryDeadlockPolicy(this.exceptionClassifier.Classify, TimeSpan.FromMilliseconds(250), 3);
    }

    public async Task AddAsync(RecurringScheduleRecord scheduleRaw)
    {
        await operationThrottler.ExecAsync(async () =>
        {
            try
            {
                await masterRecurringSchedulesRepository.AddAsync(scheduleRaw);
            }
            catch (Exception ex) when (exceptionClassifier.Classify(ex) == StorageErrorKind.DuplicateKey)
            {
                throw;
            }
            catch (Exception ex)
            {
                if (await masterRecurringSchedulesRepository.ExistsAsync(scheduleRaw.Id))
                {
                    throw new StorageDuplicateException(scheduleRaw.Id, "RecurringSchedule", ex);
                }
                throw;
            }
        });
    }

    public void Add(RecurringScheduleRecord scheduleRaw)
    {
        operationThrottler.Exec(() =>
        {
            try
            {
                masterRecurringSchedulesRepository.Add(scheduleRaw);
            }
            catch (Exception ex)
            {
                if (masterRecurringSchedulesRepository.Exists(scheduleRaw.Id))
                {
                    throw new StorageDuplicateException(scheduleRaw.Id, "RecurringSchedule", ex);
                }
                throw;
            }
        });
    }

    public async Task<IDictionary<BulkInsertStatus, IList<Guid>>> BulkInsertIfNotExistsAsync(IList<RecurringScheduleRecord> schedules)
    {
        if (schedules.Count == 0)
        {
            return new Dictionary<BulkInsertStatus, IList<Guid>>
            {
                [BulkInsertStatus.Inserted] = new List<Guid>(),
                [BulkInsertStatus.AlreadyInserted] = new List<Guid>(),
                [BulkInsertStatus.Unknown] = new List<Guid>(),
            };
        }

        return await operationThrottler.ExecAsync(() => DoBulkInsertIfNotExistsAsync(schedules));
    }

    public async Task<IList<Guid>> QueryExistingIdsAsync(IList<Guid> recurringScheduleIds)
    {
        if (recurringScheduleIds.Count == 0) return new List<Guid>();
        return await operationThrottler.ExecAsync(() => masterRecurringSchedulesRepository.QueryExistingIdsAsync(recurringScheduleIds));
    }

    public async Task UpdateAsync(RecurringScheduleRecord scheduleRaw)
    {
        try
        {
            await operationThrottler.ExecAsync(() => masterRecurringSchedulesRepository.UpdateAsync(scheduleRaw));
        }
        catch (Exception e) when (exceptionClassifier.Classify(e) == StorageErrorKind.VersionConflict)
        {
            this.logger.Error("RecurringSchedule version conflict", JobMasterLogCategory.RecurringSchedule, scheduleRaw.Id, e);
            throw;
        }
    }

    public void Update(RecurringScheduleRecord scheduleRaw)
    {
        try
        {
            operationThrottler.Exec(() => masterRecurringSchedulesRepository.Update(scheduleRaw));
        }
        catch (Exception e) when (exceptionClassifier.Classify(e) == StorageErrorKind.VersionConflict)
        {
            this.logger.Error("RecurringSchedule version conflict", JobMasterLogCategory.RecurringSchedule, scheduleRaw.Id, e);
            throw;
        }
    }

    public void UpsertStatic(StaticRecurringScheduleDefinitionRecord definition)
    {
        operationThrottler.Exec(() =>
        {
            var rawModel = masterRecurringSchedulesRepository.GetByStaticId(definition.Id);
            if (rawModel == null)
            {
                var recurringSchedule = RecurringSchedule.New(
                    ClusterConnConfig.ClusterId,
                    definition.JobDefinitionId,
                    MessageData.Empty,
                    RecurrenceExprCompilers.Compile(definition.ExpressionTypeId, definition.Expression),
                    definition.Priority?.ToPublic(),
                    definition.Timeout,
                    definition.MaxNumberOfRetries,
                    Metadata.Empty,
                    RecurringScheduleType.Static,
                    definition.Id,
                    definition.StartAfter,
                    definition.EndBefore,
                    definition.WorkerLane
                ).ToModel();
                
                recurringSchedule.UpdateStaticFromDefinition(definition);
                masterRecurringSchedulesRepository.Add(recurringSchedule);
            }
            else
            {
                rawModel.UpdateStaticFromDefinition(definition);
                masterRecurringSchedulesRepository.Update(rawModel);
            }
            return true;
        });
    }

    public IList<RecurringScheduleRecord> Query(RecurringScheduleQueryCriteria queryCriteria)
    {
        return operationThrottler.Exec(() => masterRecurringSchedulesRepository.Query(queryCriteria));
    }

    public void BulkUpdateStaticDefinitionLastEnsured(IList<string> staticDefinitionIds, DateTime ensuredAt)
    {
        if (staticDefinitionIds.IsNullOrEmpty())
        {
            return;
        }
        
        operationThrottler.Exec(() => { masterRecurringSchedulesRepository.BulkUpdateStaticDefinitionLastEnsuredByStaticIds(staticDefinitionIds, ensuredAt); return true; });
    }

    public Task<IList<RecurringScheduleRecord>> QueryAsync(RecurringScheduleQueryCriteria queryCriteria)
    {
        return operationThrottler.ExecAsync(() => masterRecurringSchedulesRepository.QueryAsync(queryCriteria));
    }

    public async Task<IList<Guid>> QueryIdsAsync(RecurringScheduleQueryCriteria queryCriteria)
    {
        var rows = await operationThrottler.ExecAsync(() => masterRecurringSchedulesRepository.QueryAsync(queryCriteria));
        return rows.Select(x => x.Id).ToList();
    }
    
    public Task<IList<RecurringScheduleRecord>> AcquireAndFetchAsync(RecurringScheduleQueryCriteria queryCriteria, DateTime expiresAtUtc)
    {
        var partitionLockId = JobMasterRandomUtil.NewGuid7();
        return retryDeadlockPolicy.ExecAsync(() => acquireOperationThrottler.ExecAsync(() => masterRecurringSchedulesRepository.AcquireAndFetchAsync(queryCriteria, partitionLockId, expiresAtUtc)));
    }

    public Task<IList<RecurringScheduleRecord>> AcquireAndFetchByIdsAsync(IList<Guid> ids, DateTime expiresAtUtc)
    {
        var partitionLockId = JobMasterRandomUtil.NewGuid7();
        var criteria = new RecurringScheduleQueryCriteria
        {
            Ids = ids,
            Status = RecurringScheduleRecordStatus.Active,
            CountLimit = ids.Count,
        };
        return retryDeadlockPolicy.ExecAsync(() => acquireOperationThrottler.ExecAsync(() => masterRecurringSchedulesRepository.AcquireAndFetchAsync(criteria, partitionLockId, expiresAtUtc)));
    }

    public Task<int> InactivateStaticDefinitionsOlderThanAsync(DateTime cutoff)
    {
        return operationThrottler.ExecAsync(() => masterRecurringSchedulesRepository.InactivateStaticDefinitionsOlderThanAsync(cutoff));
    }

    public long Count(RecurringScheduleQueryCriteria queryCriteria)
    {
        return operationThrottler.Exec(() => masterRecurringSchedulesRepository.Count(queryCriteria));
    }

    public Task<long> ProbeCountForAcquireAsync(RecurringScheduleQueryCriteria queryCriteria)
    {
        return operationThrottler.ExecAsync(() => masterRecurringSchedulesRepository.ProbeCountForAcquireAsync(queryCriteria));
    }

    public RecurringScheduleRecord? Get(Guid recurringScheduleId)
    {
        return operationThrottler.Exec(() => masterRecurringSchedulesRepository.Get(recurringScheduleId));
    }

    public Task<RecurringScheduleRecord?> GetAsync(Guid recurringScheduleId)
    {
        return operationThrottler.ExecAsync(() => masterRecurringSchedulesRepository.GetAsync(recurringScheduleId));
    }

    private async Task<IDictionary<BulkInsertStatus, IList<Guid>>> DoBulkInsertIfNotExistsAsync(IList<RecurringScheduleRecord> schedules)
    {
        var distinctSchedules = schedules.DistinctBy(s => s.Id).ToList();
        var insertedIds = await masterRecurringSchedulesRepository.BulkInsertIfNotExistsAsync(distinctSchedules);

        var notInsertedIds = distinctSchedules.Where(x => !insertedIds.Contains(x.Id)).Select(x => x.Id).ToList();
        var existingIds = notInsertedIds.Count > 0
            ? await masterRecurringSchedulesRepository.QueryExistingIdsAsync(notInsertedIds)
            : new List<Guid>();

        var unknownIds = notInsertedIds.Where(id => !existingIds.Contains(id)).ToList();
        if (unknownIds.Count > 0)
        {
            logger.Warn($"{unknownIds.Count} recurring schedule(s) not confirmed on master after bulk insert: {string.Join(", ", unknownIds.Select(id => id.ToBase64()))}", JobMasterLogCategory.RecurringSchedule);
        }

        return new Dictionary<BulkInsertStatus, IList<Guid>>
        {
            [BulkInsertStatus.Inserted] = insertedIds.ToList(),
            [BulkInsertStatus.AlreadyInserted] = notInsertedIds.Where(id => existingIds.Contains(id)).ToList(),
            [BulkInsertStatus.Unknown] = unknownIds,
        };
    }
}
