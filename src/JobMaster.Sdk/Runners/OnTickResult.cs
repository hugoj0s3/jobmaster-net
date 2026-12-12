namespace JobMaster.Sdk.Runners;

public enum TickResultStatus
{
    Success,
    Failed,
    Locked,
    Skipped
}

/// <summary>What a tick did, and how long the runner waits before the next one.</summary>
public class OnTickResult
{
    public TickResultStatus Status { get; }
    public TimeSpan Delay { get; }
    public Exception? Exception { get; }
    public string? ErrorMessage { get; }

    protected OnTickResult(TickResultStatus status, TimeSpan delay, Exception? exception = null, string? errorMessage = null)
    {
        Status = status;
        Delay = delay;
        Exception = exception;
        ErrorMessage = errorMessage ?? exception?.Message;
    }

    public static OnTickResult Success(TimeSpan delay)
        => new OnTickResult(TickResultStatus.Success, delay);

    public static OnTickResult Failed(TimeSpan retryAfter, Exception? exception = null, string? errorMessage = null)
        => new OnTickResult(TickResultStatus.Failed, retryAfter, exception, errorMessage);

    public static OnTickResult Locked(TimeSpan retryAfter)
        => new OnTickResult(TickResultStatus.Locked, retryAfter);

    public static OnTickResult Skipped(TimeSpan retryAfter)
        => new OnTickResult(TickResultStatus.Skipped, retryAfter);

    /// <summary>Waits <see cref="IJobMasterRunner.SucceedInterval"/>.</summary>
    public static OnTickResult Success(IJobMasterRunner runner)
        => new OnTickResult(TickResultStatus.Success, runner.SucceedInterval);

    /// <summary>Waits twice <see cref="IJobMasterRunner.SucceedInterval"/>.</summary>
    public static OnTickResult Failed(IJobMasterRunner runner, Exception? exception = null, string? errorMessage = null)
        => new OnTickResult(TickResultStatus.Failed, new TimeSpan(runner.SucceedInterval.Ticks * 2), exception, errorMessage);

    /// <summary>Waits two thirds of <see cref="IJobMasterRunner.SucceedInterval"/>: another worker holds the lock.</summary>
    public static OnTickResult Locked(IJobMasterRunner runner)
        => new OnTickResult(TickResultStatus.Locked, new TimeSpan((int)(runner.SucceedInterval.Ticks / 1.5)));

    /// <summary>Waits one and a half <see cref="IJobMasterRunner.SucceedInterval"/>: there was nothing to do.</summary>
    public static OnTickResult Skipped(IJobMasterRunner runner)
        => new OnTickResult(TickResultStatus.Skipped, new TimeSpan((int)(runner.SucceedInterval.Ticks * 1.5)));
}
