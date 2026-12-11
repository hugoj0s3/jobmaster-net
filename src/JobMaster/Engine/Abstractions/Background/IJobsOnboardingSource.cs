using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Background;

internal interface IJobsOnboardingSource
{
    Task<IList<JobRecord>> PullAsync(int count, DateTime? scheduledAt);
}
