using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Services;

internal interface IRecurringSchedulePlanner : IJobMasterClusterAwareService
{
    Task ScheduleNextJobsAsync(RecurringScheduleRecord schedule);
}