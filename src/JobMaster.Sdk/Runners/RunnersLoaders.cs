namespace JobMaster.Sdk.Runners;

/// <summary>
/// Starts runners on a worker. Any number can be registered; the worker runs them all, in registration order, once
/// its heartbeats run and its buckets exist. The engine's own loader runs first and starts the engine's runners for the
/// cluster mode and worker mode; a loader registered later decides, from the worker, whether to start its own.
/// </summary>
public interface IRunnersLoader
{
    Task LoadAsync(IJobMasterBackgroundAgentWorker worker);
}
