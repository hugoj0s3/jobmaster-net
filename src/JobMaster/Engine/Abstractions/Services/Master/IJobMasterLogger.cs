using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Models.Logs;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IJobMasterLogger : IJobMasterClusterAwareService
{
    void Log(
        JobMasterLogLevel level,
        string message,
        JobMasterLogCategory? category = null,
        string? referenceId = null,
        Exception? exception = null,
        string? sourceMember = null,
        string? sourceFile = null,
        int? sourceLine = null);

    Task<List<LogItem>> QueryAsync(LogItemQueryCriteria criteria);

    Task<int> CountAsync(LogItemQueryCriteria criteria);

    Task<LogItem?> GetAsync(Guid id);
}
