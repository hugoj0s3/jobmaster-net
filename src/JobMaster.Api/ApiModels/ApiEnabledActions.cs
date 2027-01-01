namespace JobMaster.Api.Models;

/// <summary>Which groups of endpoints that change things the cluster has.</summary>
internal class ApiEnabledActions
{
    /// <summary>Schedule, cancel, abort and reschedule jobs.</summary>
    public bool Jobs { get; set; }

    /// <summary>Create and cancel recurring schedules.</summary>
    public bool RecurringSchedules { get; set; }

    /// <summary>Stop workers.</summary>
    public bool Workers { get; set; }

    internal static ApiEnabledActions From(JobMasterApiActions actions) => new()
    {
        Jobs = actions.HasFlag(JobMasterApiActions.Jobs),
        RecurringSchedules = actions.HasFlag(JobMasterApiActions.RecurringSchedules),
        Workers = actions.HasFlag(JobMasterApiActions.Workers),
    };
}
