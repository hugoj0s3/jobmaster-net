using JobMaster.Engine.Abstractions.Ioc.Markups;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IRecentlyInsertedRecurringScheduleQueue : IJobMasterClusterAwareService
{
    void Enqueue(Guid scheduleId);
    IReadOnlyList<Guid> Dequeue(int maxCount);
}
