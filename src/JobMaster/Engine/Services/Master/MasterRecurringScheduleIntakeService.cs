using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine.Services.Master;

internal class MasterRecurringScheduleIntakeService : JobMasterClusterAwareComponent, IMasterRecurringScheduleIntakeService
{
    private readonly IMasterRecurringSchedulesRepository masterRecurringSchedulesRepository;
    private readonly IMasterClusterConfigurationService masterClusterConfigurationService;

    public MasterRecurringScheduleIntakeService(
        JobMasterClusterConnectionConfig clusterConnectionConfig,
        IMasterRecurringSchedulesRepository masterRecurringSchedulesRepository,
        IMasterClusterConfigurationService masterClusterConfigurationService) : base(clusterConnectionConfig)
    {
        this.masterRecurringSchedulesRepository = masterRecurringSchedulesRepository;
        this.masterClusterConfigurationService = masterClusterConfigurationService;
    }

    public async Task<IList<Guid>> BulkInsertIfNotExistsAsync(IList<RecurringScheduleRecord> schedules)
    {
        var clusterMode = masterClusterConfigurationService.Get()?.ClusterMode;

        switch (clusterMode)
        {
            case ClusterConfigurationRecordMode.Archived:
            {
                var nonFinal = schedules.Where(s => !s.Status.IsFinalStatus()).ToList();
                if (nonFinal.Count > 0)
                {
                    throw new InvalidOperationException(
                        $"Cannot archive {nonFinal.Count} recurring schedule(s) not in a final status " +
                        $"(e.g. schedule '{nonFinal[0].Id}' has status '{nonFinal[0].Status}'). " +
                        "Only finalized recurring schedules can be archived.");
                }
                break;
            }
            case ClusterConfigurationRecordMode.Active:
            {
                var notActive = schedules.Where(s => s.Status != RecurringScheduleRecordStatus.Active).ToList();
                if (notActive.Count > 0)
                {
                    throw new InvalidOperationException(
                        $"Cannot migrate {notActive.Count} recurring schedule(s) not in Active status " +
                        $"(e.g. schedule '{notActive[0].Id}' has status '{notActive[0].Status}'). " +
                        "Only Active recurring schedules can be migrated.");
                }
                break;
            }
            default:
                throw new InvalidOperationException(
                    $"Cluster '{this.ClusterConnConfig.ClusterId}' cannot receive recurring schedules from " +
                    $"another cluster while in ClusterMode '{clusterMode}'. Only Archived and Active clusters can.");
        }

        foreach (var schedule in schedules)
        {
            schedule.ReassignToCluster(this.ClusterConnConfig.ClusterId);
        }

        var insertedIds = await masterRecurringSchedulesRepository.BulkInsertIfNotExistsAsync(schedules);

        // Not inserted means already here, or a row the repository failed without throwing, so check:
        // same rule as ConfirmOnMasterAsync.
        var insertedSet = new HashSet<Guid>(insertedIds);
        var notInserted = schedules.Select(s => s.Id).Where(id => !insertedSet.Contains(id)).ToList();
        var confirmed = new List<Guid>(insertedIds);
        if (notInserted.Count > 0)
        {
            confirmed.AddRange(await masterRecurringSchedulesRepository.QueryExistingIdsAsync(notInserted));
        }

        return confirmed;
    }
}
