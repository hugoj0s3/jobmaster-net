using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Sdk.Models;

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

    Task<List<LogRecord>> QueryAsync(LogQueryCriteria criteria);

    Task<int> CountAsync(LogQueryCriteria criteria);

    Task<LogRecord?> GetAsync(Guid id);
}
