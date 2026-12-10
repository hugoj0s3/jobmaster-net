using JobMaster.Engine.Abstractions.Models.Jobs;

namespace JobMaster.Engine.Abstractions.Background;

internal interface IJobsOnboardingSource
{
    Task<IList<JobRawModel>> PullAsync(int count, DateTime? scheduledAt);
}
