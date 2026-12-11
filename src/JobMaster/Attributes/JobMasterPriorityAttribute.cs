namespace JobMaster;

/// <summary>
/// Sets the default <see cref="JobPriority"/> for all jobs scheduled for this handler.
/// Can be overridden per-call via the <c>priority</c> parameter on scheduler methods.
/// If omitted, <see cref="JobPriority.Medium"/> is used.
/// </summary>
[AttributeUsage(AttributeTargets.Class)]
public class JobMasterPriorityAttribute : Attribute
{
    /// <summary>The default priority assigned to jobs scheduled for this handler.</summary>
    public JobPriority Priority { get; }

    /// <summary>Initializes the attribute with the specified priority.</summary>
    public JobMasterPriorityAttribute(JobPriority priority)
    {
        Priority = priority;
    }
}
