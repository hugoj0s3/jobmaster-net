using JobMaster.Engine.Background.Cancellation;

namespace JobMaster.Engine.Abstractions.Background;

internal interface IJobMasterRunner
{
    Task OnTickFailureAsync(Exception ex, CancellationToken ct);
    Task OnStartAsync(CancellationToken ct);
    Task<OnTickResult> OnTickAsync(CancellationToken ct);
    Task OnStopAsync();
    TimeSpan SucceedInterval { get; }
    
    TimeSpan WarmUpInterval { get; }
    
    TimeSpan FailedInterval { get; }
    
    double ConsecutiveFailedCount { get; }
    
    Task StartAsync();
    
    Task StopAsync();
    
    IJobMasterRuntime? Runtime { get; }

    StopControl StopControl { get; }
}