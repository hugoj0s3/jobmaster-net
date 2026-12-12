using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Services.Agent;

namespace JobMaster.Engine.Abstractions.Models.Buckets;

internal static class BucketDestroyPolicy
{
    /// <summary>
    /// Whether <paramref name="bucket"/> is safe to destroy right now. Fallback buckets are always
    /// safe — they never carry save-pending jobs, only jobs reserved for execution, which recover
    /// independently through the deadline runner (see AssignedLostBucketsRunner). Every other bucket
    /// type — including standalone buckets, which are ordinary buckets that merely use the reserved
    /// standalone connection — is safe only once it has no jobs left, so this deliberately keys off
    /// BucketRecordType.Fallback and not "does this bucket use a reserved connection."
    /// </summary>
    public static async Task<bool> CanBeSafelyDestroyedAsync(IAgentJobsDispatcherService dispatcher, BucketRecord bucket)
    {
        if (bucket.BucketType == BucketRecordType.Fallback)
        {
            return true;
        }

        return !await dispatcher.HasJobsAsync(bucket.GetAgentConnectionId(), bucket.Id);
    }
}