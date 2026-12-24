namespace JobMaster.Sdk.Models;

/// <summary>
/// A cluster's connection to an agent store, registered on master. Saved as it is in a generic record entry: renaming
/// or retyping a property changes what is stored.
/// </summary>
public class AgentConnectionRecord : IJobMasterCloneable<AgentConnectionRecord>
{
    public string ClusterId { get; set; } = string.Empty;

    /// <summary>The agent connection id, which already includes the cluster id.</summary>
    public string Id { get; set; } = string.Empty;

    public string Fingerprint { get; set; } = string.Empty;
    public DateTime CreatedAt { get; set; }
    public DateTime FingerprintCreatedAt { get; set; }

    /// <summary>
    /// The last heartbeat, or <see cref="FingerprintCreatedAt"/> when none was sent after it. Filled in on every read.
    /// </summary>
    [GenericRecordIgnore]
    public DateTime LastHeartbeatAt { get; set; }

    // Saved as RepositoryTypeId before 0.0.14.
    [OptionalRecordKeyNames("RepositoryTypeId")]
    public string RepoType { get; set; } = string.Empty;
    public bool ProtectConnectionChanges { get; set; }

    public AgentConnectionRecord Clone() => RecordCloneMapper.Clone(this);
}
