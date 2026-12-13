using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Models;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Models.RecurringSchedules;

/// <summary>
/// The engine side of a recurring schedule: the bucket assignment (it checks the agent connection against the configured clusters). Its state rules and id views are in the SDK (<see cref="SdkRecurringScheduleRecordTransitions"/>).
/// </summary>
internal static class RecurringScheduleRecordTransitions
{
    public static void AssignPendingRecurringScheduleToBucket(this RecurringScheduleRecord schedule, BucketRecord bucketModel)
    {
        if (bucketModel == null)
        {
            throw new ArgumentNullException(nameof(bucketModel));
        }

        if (!bucketModel.CanAssign())
        {
            throw new InvalidOperationException("invalid bucketId or agentConnectionId or agentWorkerId");
        }

        schedule.Status = RecurringScheduleRecordStatus.PendingSave;
        schedule.BucketId = bucketModel.Id;
        schedule.SetAgentConnectionId(bucketModel.GetAgentConnectionId());
        schedule.AgentWorkerId = bucketModel.AgentWorkerId;
        schedule.SetHostId(bucketModel.GetHostId());
    }
}
