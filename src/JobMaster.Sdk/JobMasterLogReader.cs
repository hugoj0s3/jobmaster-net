using JobMaster.Sdk.Models;

namespace JobMaster.Sdk;

/// <summary>Reads JobMaster's log of one cluster, the one <see cref="IJobMasterLogWriter"/> writes to.</summary>
public interface IJobMasterLogReader
{
    /// <summary>The entries that match <paramref name="criteria"/>.</summary>
    Task<List<LogRecord>> QueryAsync(LogQueryCriteria criteria);

    /// <summary>How many entries match <paramref name="criteria"/>.</summary>
    Task<int> CountAsync(LogQueryCriteria criteria);

    /// <summary>The entry with this ID, or <c>null</c>.</summary>
    Task<LogRecord?> GetAsync(Guid id);
}
