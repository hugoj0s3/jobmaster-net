namespace JobMaster.Sdk.Models;

/// <summary>What a <see cref="SignalType.JobAbort"/> signal asks: the job, and the run of it to abort.</summary>
public sealed class JobAbortSignalData
{
    public Guid JobId { get; set; }

    /// <summary>The <see cref="JobRecord.ScheduledAt"/> of the run to abort.</summary>
    public DateTime ScheduledAt { get; set; }
}
