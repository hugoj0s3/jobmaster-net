using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Repositories;

/// <summary>
/// Stores recurring schedules for one cluster.
/// Writes set the new <see cref="RecurringScheduleRecord.Version"/> on the record they were given; <c>Update</c> throws
/// <see cref="StorageVersionConflictException"/> when the stored version differs. Adding an id that already exists fails
/// with <see cref="StorageDuplicateException"/>, or with a database error that the provider's exception identifier
/// reports as a duplicate.
/// </summary>
public interface IMasterRecurringSchedulesRepository
{
    void Add(RecurringScheduleRecord schedule);
    Task AddAsync(RecurringScheduleRecord schedule);

    void Update(RecurringScheduleRecord schedule);
    Task UpdateAsync(RecurringScheduleRecord schedule);

    bool Exists(Guid recurringScheduleId);
    Task<bool> ExistsAsync(Guid recurringScheduleId);
    IList<RecurringScheduleRecord> Query(RecurringScheduleQueryCriteria queryCriteria);
    Task<IList<RecurringScheduleRecord>> QueryAsync(RecurringScheduleQueryCriteria queryCriteria);
    RecurringScheduleRecord? Get(Guid recurringScheduleId);
    Task<RecurringScheduleRecord?> GetAsync(Guid recurringScheduleId);
    
    RecurringScheduleRecord? GetByStaticId(string staticId);

    Task<IList<RecurringScheduleRecord>> AcquireAndFetchAsync(RecurringScheduleQueryCriteria queryCriteria, Guid partitionLockId, DateTime expiresAtUtc);
    
    long Count(RecurringScheduleQueryCriteria queryCriteria);

    /// <summary>
    /// Returns the count of acquirable (not actively locked) recurring schedules matching the criteria.
    /// MetadataFilters are not supported and will throw.
    /// </summary>
    Task<long> ProbeCountForAcquireAsync(RecurringScheduleQueryCriteria queryCriteria);

    Task<int> PurgeTerminatedAsync(DateTime cutoffUtc, int limit);

    void BulkUpdateStaticDefinitionLastEnsuredByStaticIds(IList<string> staticDefinitionIds, DateTime ensuredAt);

    Task<int> InactivateStaticDefinitionsOlderThanAsync(DateTime cutoff);

    /// <summary>
    /// Selects terminated recurring schedules eligible for purging (same candidate criteria as
    /// <see cref="PurgeTerminatedAsync"/>) as full rows, without deleting them. Used by the
    /// archive-then-delete flow.
    /// </summary>
    Task<IList<RecurringScheduleRecord>> QueryTerminatedToPurgeAsync(DateTime cutoffUtc, int limit);

    /// <summary>
    /// Deletes the given recurring schedules (plus their metadata). Shared by
    /// <see cref="PurgeTerminatedAsync"/> and the archive-then-delete flow.
    /// </summary>
    Task<int> DeleteByIdsAsync(IList<Guid> ids);

    /// <summary>
    /// Inserts each recurring schedule that doesn't already exist (by cluster id + id) in this
    /// repository's cluster. Existing rows are left untouched. Returns the ids actually inserted.
    /// </summary>
    Task<IList<Guid>> BulkInsertIfNotExistsAsync(IList<RecurringScheduleRecord> schedules);

    /// <summary>Returns which of <paramref name="recurringScheduleIds"/> exist in this repository's cluster.</summary>
    Task<IList<Guid>> QueryExistingIdsAsync(IList<Guid> recurringScheduleIds);
}