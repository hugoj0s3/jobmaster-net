using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IMasterRecurringSchedulesService : IJobMasterClusterAwareService
{
    Task UpdateAsync(RecurringScheduleRecord scheduleRaw);
    void Update(RecurringScheduleRecord scheduleRaw);
    Task AddAsync(RecurringScheduleRecord scheduleRaw);
    void Add(RecurringScheduleRecord scheduleRaw);

    /// <summary>
    /// Inserts each schedule that isn't on master yet (existing rows are left untouched) and returns every schedule's
    /// status: inserted now, already on master, or not confirmed (safe to save again). All three keys are always
    /// present. Unlike <see cref="IMasterRecurringScheduleIntakeService"/>, no status rule.
    /// </summary>
    Task<IDictionary<BulkInsertStatus, IList<Guid>>> BulkInsertIfNotExistsAsync(IList<RecurringScheduleRecord> schedules);

    /// <summary>Returns which of <paramref name="recurringScheduleIds"/> exist on master.</summary>
    Task<IList<Guid>> QueryExistingIdsAsync(IList<Guid> recurringScheduleIds);
    void UpsertStatic(StaticRecurringScheduleDefinition definition);
    IList<RecurringScheduleRecord> Query(RecurringScheduleQueryCriteria queryCriteria);
    Task<IList<RecurringScheduleRecord>> QueryAsync(RecurringScheduleQueryCriteria queryCriteria);
    Task<IList<Guid>> QueryIdsAsync(RecurringScheduleQueryCriteria queryCriteria);
    Task<IList<RecurringScheduleRecord>> AcquireAndFetchAsync(RecurringScheduleQueryCriteria queryCriteria, DateTime expiresAtUtc);
    Task<IList<RecurringScheduleRecord>> AcquireAndFetchByIdsAsync(IList<Guid> ids, DateTime expiresAtUtc);
    long Count(RecurringScheduleQueryCriteria queryCriteria);
    Task<long> ProbeCountForAcquireAsync(RecurringScheduleQueryCriteria queryCriteria);
    RecurringScheduleRecord? Get(Guid recurringScheduleId);
    Task<RecurringScheduleRecord?> GetAsync(Guid recurringScheduleId);
    void BulkUpdateStaticDefinitionLastEnsured(IList<string> staticDefinitionIds, DateTime ensuredAt);
    Task<int> InactivateStaticDefinitionsOlderThanAsync(DateTime cutoff);
}