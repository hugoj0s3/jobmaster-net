using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IJobMasterLogger : IJobMasterClusterAwareService, IJobMasterLogWriter
{

    Task<List<LogRecord>> QueryAsync(LogQueryCriteria criteria);

    Task<int> CountAsync(LogQueryCriteria criteria);

    Task<LogRecord?> GetAsync(Guid id);
}
