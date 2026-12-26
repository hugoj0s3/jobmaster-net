using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Repositories;

/// <summary>Stores generic record entries for one cluster, grouped by <see cref="GenericRecordEntry.GroupId"/>.</summary>
public interface IMasterGenericRecordRepository
{
    GenericRecordEntry? Get(string groupId, string entryId, bool includeExpired = false);
    Task<GenericRecordEntry?> GetAsync(string groupId, string entryId, bool includeExpired = false);
    
    IList<GenericRecordEntry> Query(string groupId, GenericRecordQueryCriteria? criteria = null);
    Task<IList<GenericRecordEntry>> QueryAsync(string groupId, GenericRecordQueryCriteria? criteria = null);
    
    void Upsert(GenericRecordEntry recordEntry);
    Task UpsertAsync(GenericRecordEntry recordEntry);
    
    /// <summary>
    /// Saves a new entry. When one with the same group and ID exists (expired ones included), throws an exception the
    /// classifier reports as <see cref="StorageErrorKind.DuplicateKey"/>: <see cref="StorageDuplicateException"/>, or
    /// the provider's own.
    /// </summary>
    void Insert(GenericRecordEntry recordEntry);

    /// <inheritdoc cref="Insert"/>
    Task InsertAsync(GenericRecordEntry recordEntry);
    
    void Delete(string groupId, string id);
    Task DeleteAsync(string groupId, string id);
    Task BulkInsertAsync(IList<GenericRecordEntry> records);
    Task<int> DeleteExpiredAsync(DateTime expiresAtTo, int limit);
    Task<int> DeleteByCreatedAtAsync(string groupId, DateTime createdAtTo, int limit);
    
    int Count(string groupId, GenericRecordQueryCriteria? criteria = null);
    Task<int> CountAsync(string groupId, GenericRecordQueryCriteria? criteria = null);
}