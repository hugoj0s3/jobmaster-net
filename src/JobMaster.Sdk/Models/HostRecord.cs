namespace JobMaster.Sdk.Models;

/// <summary>A process running JobMaster in a cluster, with its last captured resource statistics.</summary>
public class HostRecord : IJobMasterCloneable<HostRecord>
{
    public string ClusterId { get; set; } = string.Empty;
    public string Id { get; set; } = string.Empty;
    public string HostDisplayName { get; set; } = string.Empty;
    public string ProcessId { get; set; } = string.Empty;
    public int? ProcessorCount { get; set; }
    public string? OsDescription { get; set; }

    /// <summary>The last heartbeat, or <see cref="CreatedAt"/> when none was sent after it.</summary>
    public DateTime LastHeartbeat { get; set; }

    public DateTime CreatedAt { get; set; }
    public DateTime StatisticsAt { get; set; }
    public double? CpuUsagePercent { get; set; }
    public long? DiskAvailableBytes { get; set; }
    public long? MemoryTotalBytes { get; set; }
    public long? MemoryUsedBytes { get; set; }

    public HostRecord Clone() => RecordCloneMapper.Clone(this);
}
