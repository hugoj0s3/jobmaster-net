using JobMaster.Sdk;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services.Master;
using Moq;
using JobMaster.Engine.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.UnitTests.Services.Master;

public class MasterRecurringSchedulesServiceTests
{
    [Fact]
    public async Task AddAsync_ShouldDelegateToRepository()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Loose);
        var repo = new Mock<IMasterRecurringSchedulesRepository>(MockBehavior.Strict);

        var id = JobMasterRandomUtil.NewGuid4();
        var raw = new RecurringScheduleRecord(clusterId)
        {
            Id = id,
            JobDefinitionId = "job-def",
            Expression = "* * * * *",
            ExpressionTypeId = "cron",
            CreatedAt = DateTime.UtcNow,
        };

        repo.Setup(x => x.AddAsync(raw)).Returns(Task.CompletedTask);

        var sut = new MasterRecurringSchedulesService(locker.Object, clusterConfig, repo.Object, new Mock<IJobMasterLogger>().Object, new Mock<IClusterStorageExceptionClassifier>().Object);

        await sut.AddAsync(raw);

        repo.Verify(x => x.AddAsync(raw), Times.Once);
        repo.VerifyAll();
    }

    [Fact]
    public void Add_ShouldDelegateToRepository()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Loose);
        var repo = new Mock<IMasterRecurringSchedulesRepository>(MockBehavior.Strict);

        var id = JobMasterRandomUtil.NewGuid4();
        var raw = new RecurringScheduleRecord(clusterId)
        {
            Id = id,
            JobDefinitionId = "job-def",
            Expression = "* * * * *",
            ExpressionTypeId = "cron",
            CreatedAt = DateTime.UtcNow,
        };

        repo.Setup(x => x.Add(raw));

        var sut = new MasterRecurringSchedulesService(locker.Object, clusterConfig, repo.Object, new Mock<IJobMasterLogger>().Object, new Mock<IClusterStorageExceptionClassifier>().Object);

        sut.Add(raw);

        repo.Verify(x => x.Add(raw), Times.Once);
        repo.VerifyAll();
    }

    [Fact]
    public void BulkUpdateStaticDefinitionLastEnsured_WhenIdsEmpty_ShouldDoNothing()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Loose);
        var repo = new Mock<IMasterRecurringSchedulesRepository>(MockBehavior.Strict);

        var sut = new MasterRecurringSchedulesService(locker.Object, clusterConfig, repo.Object, new Mock<IJobMasterLogger>().Object, new Mock<IClusterStorageExceptionClassifier>().Object);

        sut.BulkUpdateStaticDefinitionLastEnsured(new List<string>(), DateTime.UtcNow);

        repo.Verify(x => x.BulkUpdateStaticDefinitionLastEnsuredByStaticIds(It.IsAny<IList<string>>(), It.IsAny<DateTime>()), Times.Never);
    }

    [Fact]
    public async Task BulkInsertIfNotExistsAsync_WhenSameIdTwice_SendsItOnce()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        var repo = new Mock<IMasterRecurringSchedulesRepository>(MockBehavior.Strict);
        var raw = new RecurringScheduleRecord(clusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobDefinitionId = "job-def",
            Expression = "* * * * *",
            ExpressionTypeId = "cron",
            CreatedAt = DateTime.UtcNow,
        };
        IList<RecurringScheduleRecord>? sent = null;
        repo.Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<RecurringScheduleRecord>>()))
            .Callback<IList<RecurringScheduleRecord>>(schedules => sent = schedules)
            .ReturnsAsync(new List<Guid> { raw.Id });

        var sut = new MasterRecurringSchedulesService(new Mock<IMasterDistributedLockerService>().Object, clusterConfig, repo.Object, new Mock<IJobMasterLogger>().Object, new Mock<IClusterStorageExceptionClassifier>().Object);

        await sut.BulkInsertIfNotExistsAsync(new List<RecurringScheduleRecord> { raw, raw });

        sent!.Select(s => s.Id).Should().Equal(raw.Id);
    }

    private static string NewClusterId() => $"c{JobMasterRandomUtil.NewGuid4():N}";

    private static JobMasterClusterConnectionConfig CreateClusterConfig(string clusterId)
        => JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);
}
