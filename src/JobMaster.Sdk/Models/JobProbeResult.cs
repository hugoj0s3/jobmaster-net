namespace JobMaster.Sdk.Models;

public class JobProbeResult
{
    public long Count { get; set; }
    public DateTime? MinNextPlanExecutionAt { get; set; }
}
