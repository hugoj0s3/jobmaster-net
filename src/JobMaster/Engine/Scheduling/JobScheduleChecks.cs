using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Scheduling;

/// <summary>
/// The checks a one-time job passes before it's saved, the same whether it comes from the app's scheduler or from
/// <c>IJobMasterSchedulerClusterAware.ScheduleJobAsync</c> (the API).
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
}
