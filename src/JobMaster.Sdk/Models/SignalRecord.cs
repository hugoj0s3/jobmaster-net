namespace JobMaster.Sdk.Models;

/// <summary>
/// A request to the process that owns a resource (a job, a worker), stored on master until that process has done it.
/// One per <see cref="Type"/> and <see cref="ResourceId"/>: while one is pending, sending another is refused.
/// </summary>
public class SignalRecord : IJobMasterCloneable<SignalRecord>
{
    public string ClusterId { get; set; } = string.Empty;
    public SignalType Type { get; set; }

    /// <summary>The job's or worker's ID, depending on <see cref="Type"/>.</summary>
    public string ResourceId { get; set; } = string.Empty;

    /// <summary>What the request needs besides the resource, such as a grace period.</summary>
    public IDictionary<string, string> Data { get; set; } = new Dictionary<string, string>();

    /// <summary>Set by <c>SendAsync</c>.</summary>
    public DateTime SentAt { get; set; }

    /// <summary>
    /// Set by <c>SendAsync</c> (<see cref="JobMasterConstants.SignalsTimeToLive"/> after <see cref="SentAt"/>). After
    /// this the signal is ignored and deleted, done or not.
    /// </summary>
    public DateTime ExpiresAt { get; set; }

    public SignalRecord Clone() => RecordCloneMapper.Clone(this);
}
