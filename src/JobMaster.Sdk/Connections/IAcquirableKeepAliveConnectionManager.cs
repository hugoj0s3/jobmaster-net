namespace JobMaster.Sdk.Connections;

public interface IAcquirableKeepAliveConnectionManager<T> : IDisposable
{
    IAcquirableKeepAliveConnection<T> AcquireConnection(
        string connectionId,
        TimeSpan idleTimeTimeout,
        string connectionString, 
        JobMasterConfigDictionary? additionalConnConfig = null, 
        int maxGates = 1);
}