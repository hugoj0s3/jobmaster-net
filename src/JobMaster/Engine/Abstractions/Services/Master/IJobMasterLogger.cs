using JobMaster.Sdk.Services;
using JobMaster.Sdk;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IJobMasterLogger : IJobMasterClusterAwareService, IJobMasterLogWriter, IJobMasterLogReader
{
}
