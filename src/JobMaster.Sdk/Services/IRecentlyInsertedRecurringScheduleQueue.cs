
namespace JobMaster.Sdk.Services;

public interface IRecentlyInsertedRecurringScheduleQueue : IJobMasterClusterAwareService
{
    void Enqueue(Guid scheduleId);
    IReadOnlyList<Guid> Dequeue(int maxCount);
}
