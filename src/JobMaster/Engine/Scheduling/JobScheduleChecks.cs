using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Scheduling;

/// <summary>
/// The checks a one-time job or a recurring schedule passes before it's saved, the same whether it comes from the app's
/// scheduler or from <c>IJobMasterSchedulerClusterAware</c> (the API).
/// </summary>
internal static class JobScheduleChecks
{
    /// <exception cref="ArgumentException">Negative retries, or a timeout of zero or less.</exception>
    public static void EnsureValidValues(JobRecord job)
    {
        if (job.MaxNumberOfRetries < 0)
        {
            throw new ArgumentException("MaxNumberOfRetries cannot be negative.");
        }

        if (job.Timeout <= TimeSpan.Zero)
        {
            throw new ArgumentException("Timeout must be more than zero.");
        }
    }

    /// <exception cref="InvalidOperationException">The job's priority is disabled on its cluster.</exception>
    public static void EnsurePriorityEnabled(JobRecord job)
    {
        var connectionConfig = JobMasterClusterConnectionConfig.TryGet(job.ClusterId, includeNotReady: true);
        var priority = job.Priority.ToPublic();
        if (connectionConfig?.IsPriorityDisabled(priority) == true)
        {
            throw new InvalidOperationException(
                $"Priority {job.Priority} is disabled on cluster '{job.ClusterId}'. " +
                $"Cannot schedule job '{job.JobDefinitionId}'.");
        }
    }

    /// <exception cref="ArgumentException">
    /// Negative retries, a timeout of zero or less, or an end not after the start. A value left out isn't checked.
    /// </exception>
    public static void EnsureValidValues(RecurringScheduleRecord schedule)
    {
        if (schedule.MaxNumberOfRetries < 0)
        {
            throw new ArgumentException("MaxNumberOfRetries cannot be negative.");
        }

        if (schedule.Timeout <= TimeSpan.Zero)
        {
            throw new ArgumentException("Timeout must be more than zero.");
        }

        if (schedule.StartAfter.HasValue && schedule.EndBefore <= schedule.StartAfter)
        {
            throw new ArgumentException("EndBefore must be after StartAfter.");
        }
    }

    /// <summary>
    /// A schedule without its own priority is checked with its handler's, when this process has the handler; it isn't
    /// stored, so each run still resolves the handler's.
    /// </summary>
    /// <exception cref="InvalidOperationException">The schedule's priority is disabled on its cluster.</exception>
    public static void EnsurePriorityEnabled(RecurringScheduleRecord schedule)
    {
        var priority = schedule.Priority?.ToPublic() ?? JobUtil.GetHandlerPriority(schedule.JobDefinitionId);
        if (!priority.HasValue)
        {
            return;
        }

        var connectionConfig = JobMasterClusterConnectionConfig.TryGet(schedule.ClusterId, includeNotReady: true);
        if (connectionConfig?.IsPriorityDisabled(priority.Value) == true)
        {
            throw new InvalidOperationException(
                $"Priority {priority.Value} is disabled on cluster '{schedule.ClusterId}'. " +
                $"Cannot schedule recurring schedule '{schedule.JobDefinitionId}'.");
        }
    }
}
