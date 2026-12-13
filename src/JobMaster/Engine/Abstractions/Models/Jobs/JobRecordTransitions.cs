using JobMaster.Sdk;
using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Models;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;

namespace JobMaster.Engine.Abstractions.Models.Jobs;

/// <summary>
/// The engine side of a job: the bucket assignment (it checks the agent connection against the configured clusters) and <c>ToJob</c>. Its state rules and id views are in the SDK (<see cref="SdkJobRecordTransitions"/>).
/// </summary>
internal static class JobRecordTransitions
{
    public static Job ToJob(this JobRecord job) => Job.FromModel(job);

    public static void AssignToBucket(this JobRecord job, BucketRecord bucketModel)
    {
        AssignBucket(job, bucketModel);
        job.Status = JobRecordStatus.InBucket;
        job.RefreshDeadline(JobMasterConstants.JobProcessDeadlineDefaultDuration);
    }

    public static void AssignSavePendingJobToBucket(this JobRecord job, BucketRecord bucketModel)
    {
        AssignBucket(job, bucketModel);
        job.Status = JobRecordStatus.PendingSave;
    }

    private static void AssignBucket(JobRecord job, BucketRecord bucketModel)
    {
        if (!bucketModel.CanAssign())
        {
            throw new InvalidOperationException("invalid bucketId or agentConnectionId or agentWorkerId");
        }

        job.SetAgentConnectionId(bucketModel.GetAgentConnectionId());
        job.AgentWorkerId = bucketModel.AgentWorkerId;
        job.BucketId = bucketModel.Id;
        job.SetHostId(bucketModel.GetHostId());
    }
}
