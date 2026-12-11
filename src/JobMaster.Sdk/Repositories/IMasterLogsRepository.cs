using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Repositories;

/// <summary>Stores JobMaster log entries for one cluster.</summary>
public interface IMasterLogsRepository
{
    Task BulkInsertAsync(IList<LogRecord> items);
    Task<List<LogRecord>> QueryAsync(LogQueryCriteria criteria);
    Task<int> CountAsync(LogQueryCriteria criteria);
    Task<LogRecord?> GetAsync(Guid id);

    /// <summary>
    /// Deletes log entries older than <paramref name="timestampTo"/>. When <paramref name="excludeCategory"/>
    /// is set, entries in that category are skipped entirely — used to exclude JobMasterLogCategory.JobExecution,
    /// whose lifecycle is owned by the job-archiving/purge runner instead, so it doesn't race this blanket purge.
    /// </summary>
    Task<int> DeleteByTimestampAsync(DateTime timestampTo, int limit, JobMasterLogCategory? excludeCategory = null);

    /// <summary>Returns all log entries in the given category whose ReferenceId is one of the given values.</summary>
    Task<IList<LogRecord>> QueryForReferenceIdsAsync(JobMasterLogCategory category, IList<string> referenceIds);

    /// <summary>Deletes the given log entries by id.</summary>
    Task<int> DeleteByIdsAsync(IList<Guid> ids);
}
