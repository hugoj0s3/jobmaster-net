namespace JobMaster.Sdk.Models;

/// <summary>A JobMaster log entry as stored by the master repository.</summary>
public class LogRecord
{
    public string ClusterId { get; set; } = string.Empty;
    public JobMasterLogLevel Level { get; set; }
    public string Message { get; set; } = string.Empty;
    public JobMasterLogCategory? Category { get; set; }
    public string? ReferenceId { get; set; }
    public DateTime TimestampUtc { get; set; }
    public string? Host { get; set; }

    public string? SourceMember { get; set; }
    public string? SourceFile { get; set; }
    public int? SourceLine { get; set; }

    public Guid Id { get; set; }

    public override string ToString()
    {
        return $"{TimestampUtc:O} [{Level}] {Category}/{ReferenceId} | {SourceMember} ({SourceFile}:{SourceLine}) | {Message} | {Host}";
    }
}

public class LogQueryCriteria
{
    public JobMasterLogLevel? Level { get; set; }
    public JobMasterLogCategory? Category { get; set; }
    /// <summary>Any of these references; empty matches every log.</summary>
    public IList<string> ReferenceIds { get; set; } = new List<string>();

    public DateTime? FromTimestamp { get; set; }
    public DateTime? ToTimestamp { get; set; }

    public string? Keyword { get; set; }

    public int CountLimit { get; set; } = 100;
    public int Offset { get; set; }
}

public enum JobMasterLogLevel
{
    Debug = 0,
    Info = 1,
    Warning,
    Error,
    Critical
}

public enum JobMasterLogCategory
{
    Job = 1,
    JobExecution,
    AgentWorker,
    Bucket,
    Cluster,
    RecurringSchedule,
    Api
}
