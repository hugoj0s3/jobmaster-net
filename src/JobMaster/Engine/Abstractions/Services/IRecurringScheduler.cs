using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;

namespace JobMaster.Engine.Abstractions.Services;

internal interface IRecurringSchedulePlanner : IJobMasterClusterAwareService
{
    Task ScheduleNextJobsAsync(RecurringScheduleRawModel schedule);
}