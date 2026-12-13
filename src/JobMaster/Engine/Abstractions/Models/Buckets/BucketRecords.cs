using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Models.Buckets;

/// <summary>
/// The engine side of a bucket: <c>CanAssign</c>, which checks its agent connection against the configured clusters. Its state rules and id views are in the SDK (<see cref="SdkBucketRecords"/>).
/// </summary>
internal static class BucketRecords
{
    public static bool CanAssign(this BucketRecord bucket)
    {
        if (string.IsNullOrEmpty(bucket.Id)
            || string.IsNullOrEmpty(bucket.AgentConnectionId)
            || !bucket.GetAgentConnectionId().IsNotNullAndValid()
            || string.IsNullOrEmpty(bucket.AgentWorkerId))
        {
            return false;
        }

        return true;
    }
}
