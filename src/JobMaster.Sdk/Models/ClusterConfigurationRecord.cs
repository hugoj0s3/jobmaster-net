namespace JobMaster.Sdk.Models;

/// <summary>A cluster's configuration as saved on master.</summary>
public class ClusterConfigurationRecord : IJobMasterCloneable<ClusterConfigurationRecord>
{
    public string ClusterId { get; set; } = string.Empty;
    public TimeSpan DefaultJobTimeout { get; set; }
    public TimeSpan TransientThreshold { get; set; }
    public int DefaultMaxOfRetryCount { get; set; }

    /// <summary>
    /// For information only (API / dashboard): retries always follow each worker's own code configuration.
    /// </summary>
    public IList<TimeSpan> RetryDelays { get; set; } = new List<TimeSpan>();

    public string RetryInterceptor { get; set; } = string.Empty;
    public ClusterConfigurationRecordMode ClusterMode { get; set; }

    /// <summary>Maximum size in bytes of a job dispatch payload. Must be greater than 0.</summary>
    public int MaxMessageByteSize { get; set; }

    public string IanaTimeZoneId { get; set; } = string.Empty;

    /// <summary>How long finished data is kept; zero or negative keeps it forever.</summary>
    public TimeSpan DataRetentionTtl { get; set; }

    /// <summary>Cluster that finalized data is archived to before it's purged, if any.</summary>
    public string? TargetArchivedClusterId { get; set; }

    /// <summary>
    /// Cluster that takes over this one's unfinished jobs and active recurring schedules while it's migrating, or once
    /// it's archived. Optional for an archived cluster.
    /// </summary>
    public string? TargetActiveClusterId { get; set; }

    public bool IsStandalone { get; set; }
    public JobMasterConfigDictionary AdditionalConfig { get; set; } = new();

    public ClusterConfigurationRecord Clone() => RecordCloneMapper.Clone(this);
}

/// <summary>A cluster's operational mode. Same values as JobMaster's public <c>ClusterMode</c>.</summary>
public enum ClusterConfigurationRecordMode
{
    Active = 1,
    Migrating = 2,
    Archived = 3,
}
