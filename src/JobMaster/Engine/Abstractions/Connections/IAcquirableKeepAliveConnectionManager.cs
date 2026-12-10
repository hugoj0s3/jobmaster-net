using JobMaster.Engine.Abstractions.Config;

namespace JobMaster.Engine.Abstractions.Connections;

internal interface IAcquirableKeepAliveConnectionManager<T> : IDisposable
{
    IAcquirableKeepAliveConnection<T> AcquireConnection(
        string connectionId,
        TimeSpan idleTimeTimeout,
        string connectionString, 
        JobMasterConfigDictionary? additionalConnConfig = null, 
        int maxGates = 1);
}