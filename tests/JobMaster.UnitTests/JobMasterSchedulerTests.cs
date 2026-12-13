using JobMaster.Sdk;
using JobMaster.Sdk.Services;
using System.Reflection;
using FluentAssertions;
using JobMaster.Extensibility;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Abstractions.Services.Master;
using Moq;
using JobMaster.Engine.RecurrenceExpressions;
using JobMaster.Engine.Scheduling;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests;

public class JobMasterSchedulerTests
{
    
    [Fact]
    public void OnceNow_WhenClusterIdNull_ShouldUseDefaultClusterId_AndSchedule()
    {
        var clusterId = "c";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);

        configServiceMock
            .Setup(x => x.Get())
            .Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        schedulerMock
            .Setup(x => x.Schedule(It.Is<JobRecord>(m => m.ClusterId == clusterId)))
            .Returns((BucketRecord?)null)
            .Verifiable();

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock
            .Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>())
            .Returns(schedulerMock.Object);
        factoryMock
            .Setup(x => x.GetComponent<IMasterClusterConfigurationService>())
            .Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        var ctx = JobMasterScheduler.Instance.OnceNow<TestJobMasterHandler>();

        ctx.ClusterId.Should().Be(clusterId);
        schedulerMock.Verify();
        configServiceMock.Verify();
    }

    [Fact]
    public async Task OnceNowAsync_WhenClusterIdNull_ShouldUseDefaultClusterId_AndScheduleAsync()
    {
        var clusterId = "c";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);

        configServiceMock
            .Setup(x => x.Get())
            .Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        schedulerMock
            .Setup(x => x.ScheduleAsync(It.Is<JobRecord>(m => m.ClusterId == clusterId)))
            .ReturnsAsync((BucketRecord?)null)
            .Verifiable();

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock
            .Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>())
            .Returns(schedulerMock.Object);
        factoryMock
            .Setup(x => x.GetComponent<IMasterClusterConfigurationService>())
            .Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        var ctx = await JobMasterScheduler.Instance.OnceNowAsync<TestJobMasterHandler>();

        ctx.ClusterId.Should().Be(clusterId);
        schedulerMock.Verify();
        configServiceMock.Verify();
    }

    [Fact]
    public void OnceNow_WhenExplicitPriorityIsDisabled_Throws()
    {
        var clusterId = "c-disabled-explicit";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        var clusterCfg = JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);
        clusterCfg.SetDisabledPriorities(new HashSet<JobPriority> { JobPriority.VeryLow });

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock
            .Setup(x => x.Get())
            .Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock
            .Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>())
            .Returns(schedulerMock.Object);
        factoryMock
            .Setup(x => x.GetComponent<IMasterClusterConfigurationService>())
            .Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        JobMasterScheduler.Instance
            .Invoking(s => s.OnceNow<TestJobMasterHandler>(priority: JobPriority.VeryLow))
            .Should().Throw<InvalidOperationException>()
            .WithMessage("*VeryLow*disabled*");
    }

    [Fact]
    public void OnceNow_WhenHandlerAttributePriorityIsDisabled_Throws()
    {
        var clusterId = "c-disabled-attr";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        var clusterCfg = JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);
        clusterCfg.SetDisabledPriorities(new HashSet<JobPriority> { JobPriority.Critical });

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock
            .Setup(x => x.Get())
            .Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock
            .Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>())
            .Returns(schedulerMock.Object);
        factoryMock
            .Setup(x => x.GetComponent<IMasterClusterConfigurationService>())
            .Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        // CriticalPriorityHandler has [JobMasterPriority(Critical)], no explicit priority arg
        JobMasterScheduler.Instance
            .Invoking(s => s.OnceNow<CriticalPriorityHandler>())
            .Should().Throw<InvalidOperationException>()
            .WithMessage("*Critical*disabled*");
    }

    [Fact]
    public void OnceNow_WhenPriorityIsNotDisabled_Schedules()
    {
        var clusterId = "c-enabled-priority";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        var clusterCfg = JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);
        clusterCfg.SetDisabledPriorities(new HashSet<JobPriority> { JobPriority.VeryLow });

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock
            .Setup(x => x.Get())
            .Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        schedulerMock
            .Setup(x => x.Schedule(It.IsAny<JobRecord>()))
            .Returns((BucketRecord?)null)
            .Verifiable();

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock
            .Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>())
            .Returns(schedulerMock.Object);
        factoryMock
            .Setup(x => x.GetComponent<IMasterClusterConfigurationService>())
            .Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        // Medium (default) is not disabled — should succeed
        JobMasterScheduler.Instance
            .Invoking(s => s.OnceNow<TestJobMasterHandler>())
            .Should().NotThrow();

        schedulerMock.Verify();
    }

    [Fact]
    public void AdvancedOnceNow_WithDefinitionAttribute_SchedulesUsingConfigValues()
    {
        var clusterId = "c-advanced-attr";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        JobRecord? scheduled = null;
        schedulerMock
            .Setup(x => x.Schedule(It.IsAny<JobRecord>()))
            .Callback<JobRecord>(m => scheduled = m)
            .Returns((BucketRecord?)null)
            .Verifiable();

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock.Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>()).Returns(schedulerMock.Object);
        factoryMock.Setup(x => x.GetComponent<IMasterClusterConfigurationService>()).Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        var ctx = JobMasterScheduler.Instance.Advanced.OnceNow<TestDefinitionAttribute>(clusterId: clusterId);

        ctx.ClusterId.Should().Be(clusterId);
        scheduled.Should().NotBeNull();
        scheduled!.JobDefinitionId.Should().Be("advanced-defid");
        scheduled.Priority.Should().Be(JobRecordPriority.High);
        scheduled.Timeout.Should().Be(TimeSpan.FromSeconds(42));
        scheduled.WorkerLane.Should().Be("advanced-lane");
        schedulerMock.Verify();
    }

    [Fact]
    public void AdvancedOnceNow_WithConfigObject_SchedulesUsingConfigValues()
    {
        var clusterId = "c-advanced-config";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        JobRecord? scheduled = null;
        schedulerMock
            .Setup(x => x.Schedule(It.IsAny<JobRecord>()))
            .Callback<JobRecord>(m => scheduled = m)
            .Returns((BucketRecord?)null)
            .Verifiable();

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock.Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>()).Returns(schedulerMock.Object);
        factoryMock.Setup(x => x.GetComponent<IMasterClusterConfigurationService>()).Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        var config = new JobDefinitionConfig(
            "orders.process",
            priority: JobPriority.Low,
            timeout: TimeSpan.FromSeconds(10),
            workerLane: "orders");

        var ctx = JobMasterScheduler.Instance.Advanced.OnceNow(config, clusterId: clusterId);

        ctx.ClusterId.Should().Be(clusterId);
        scheduled.Should().NotBeNull();
        scheduled!.JobDefinitionId.Should().Be("orders.process");
        scheduled.Priority.Should().Be(JobRecordPriority.Low);
        scheduled.Timeout.Should().Be(TimeSpan.FromSeconds(10));
        scheduled.WorkerLane.Should().Be("orders");
        schedulerMock.Verify();
    }

    [Fact]
    public void AdvancedOnceNow_WithDefinitionAttribute_PerCallOverrideTakesPrecedenceOverAttributeConfig()
    {
        // Only the TDefinition-generic overload accepts per-call overrides — the JobDefinitionConfig
        // overload does not, since the caller already builds that object with the values they want.
        var clusterId = "c-advanced-override";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        JobRecord? scheduled = null;
        schedulerMock
            .Setup(x => x.Schedule(It.IsAny<JobRecord>()))
            .Callback<JobRecord>(m => scheduled = m)
            .Returns((BucketRecord?)null)
            .Verifiable();

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock.Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>()).Returns(schedulerMock.Object);
        factoryMock.Setup(x => x.GetComponent<IMasterClusterConfigurationService>()).Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        // TestDefinitionAttribute.Config declares Priority = High, Timeout = 42s.
        JobMasterScheduler.Instance.Advanced.OnceNow<TestDefinitionAttribute>(
            priority: JobPriority.Critical,
            timeout: TimeSpan.FromSeconds(99),
            clusterId: clusterId);

        scheduled.Should().NotBeNull();
        scheduled!.JobDefinitionId.Should().Be("advanced-defid");
        scheduled.Priority.Should().Be(JobRecordPriority.Critical);
        scheduled.Timeout.Should().Be(TimeSpan.FromSeconds(99));
    }

    [Fact]
    public void AdvancedRecurring_WithDefinitionAttribute_SchedulesUsingConfigValues()
    {
        var clusterId = "c-advanced-recurring-attr";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        RecurringScheduleRecord? scheduled = null;
        schedulerMock
            .Setup(x => x.Schedule(It.IsAny<RecurringScheduleRecord>()))
            .Callback<RecurringScheduleRecord>(m => scheduled = m)
            .Returns((BucketRecord?)null)
            .Verifiable();

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock.Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>()).Returns(schedulerMock.Object);
        factoryMock.Setup(x => x.GetComponent<IMasterClusterConfigurationService>()).Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        var ctx = JobMasterScheduler.Instance.Advanced.Recurring<TestDefinitionAttribute>(
            new NeverRecursCompiledExpr(),
            clusterId: clusterId);

        ctx.ClusterId.Should().Be(clusterId);
        scheduled.Should().NotBeNull();
        scheduled!.JobDefinitionId.Should().Be("advanced-defid");
        scheduled.Priority.Should().Be(JobRecordPriority.High);
        scheduled.Timeout.Should().Be(TimeSpan.FromSeconds(42));
        scheduled.WorkerLane.Should().Be("advanced-lane");
        schedulerMock.Verify();
    }

    [Fact]
    public void AdvancedRecurring_WithConfigObject_SchedulesUsingConfigValues()
    {
        var clusterId = "c-advanced-recurring-config";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        RecurringScheduleRecord? scheduled = null;
        schedulerMock
            .Setup(x => x.Schedule(It.IsAny<RecurringScheduleRecord>()))
            .Callback<RecurringScheduleRecord>(m => scheduled = m)
            .Returns((BucketRecord?)null)
            .Verifiable();

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock.Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>()).Returns(schedulerMock.Object);
        factoryMock.Setup(x => x.GetComponent<IMasterClusterConfigurationService>()).Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        var config = new JobDefinitionConfig(
            "orders.recur",
            priority: JobPriority.Low,
            timeout: TimeSpan.FromSeconds(15),
            workerLane: "orders");

        var ctx = JobMasterScheduler.Instance.Advanced.Recurring(config, new NeverRecursCompiledExpr(), clusterId: clusterId);

        ctx.ClusterId.Should().Be(clusterId);
        scheduled.Should().NotBeNull();
        scheduled!.JobDefinitionId.Should().Be("orders.recur");
        scheduled.Priority.Should().Be(JobRecordPriority.Low);
        scheduled.Timeout.Should().Be(TimeSpan.FromSeconds(15));
        scheduled.WorkerLane.Should().Be("orders");
        schedulerMock.Verify();
    }

    [Fact]
    public void AdvancedRecurring_WithConfigObject_WhenNoValuesSet_LeavesThemNullForReplanTimeResolution()
    {
        // Recurring schedules defer Priority/Timeout/MaxNumberOfRetries resolution to replan time
        // (RecurringSchedulePlanner), unlike one-time jobs which resolve eagerly — this is intentional so a
        // long-lived recurring schedule picks up config/attribute/cluster-default changes on its next
        // occurrence rather than freezing them in at creation time.
        var clusterId = "c-advanced-recurring-deferred";

        using var _ = new StaticStateScope(new FakeRuntime(started: true));

        JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: true);

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        RecurringScheduleRecord? scheduled = null;
        schedulerMock
            .Setup(x => x.Schedule(It.IsAny<RecurringScheduleRecord>()))
            .Callback<RecurringScheduleRecord>(m => scheduled = m)
            .Returns((BucketRecord?)null)
            .Verifiable();

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock.Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>()).Returns(schedulerMock.Object);
        factoryMock.Setup(x => x.GetComponent<IMasterClusterConfigurationService>()).Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);

        var config = new JobDefinitionConfig("orders.recur.bare");

        JobMasterScheduler.Instance.Advanced.Recurring(config, new NeverRecursCompiledExpr(), clusterId: clusterId);

        scheduled.Should().NotBeNull();
        scheduled!.Priority.Should().BeNull();
        scheduled.Timeout.Should().BeNull();
        scheduled.MaxNumberOfRetries.Should().BeNull();
    }

    // Cluster id precedence: explicit → JobDefinitionConfig.ClusterId / [JobMasterClusterId] → default cluster.

    [Fact]
    public void OnceNow_WhenHandlerHasClusterIdAttribute_UsesAttributeCluster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var defaultCluster = RegisterCluster("c-default", isDefault: true);
        var attrCluster = RegisterCluster(ClusterIdAttrHandler.ClusterId, isDefault: false);

        var ctx = JobMasterScheduler.Instance.OnceNow<ClusterIdAttrHandler>();

        ctx.ClusterId.Should().Be(ClusterIdAttrHandler.ClusterId);
        attrCluster.Jobs.Should().ContainSingle().Which.ClusterId.Should().Be(ClusterIdAttrHandler.ClusterId);
        defaultCluster.Jobs.Should().BeEmpty();
    }

    [Fact]
    public async Task OnceNowAsync_WhenHandlerHasClusterIdAttribute_UsesAttributeCluster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var defaultCluster = RegisterCluster("c-default", isDefault: true);
        var attrCluster = RegisterCluster(ClusterIdAttrHandler.ClusterId, isDefault: false);

        var ctx = await JobMasterScheduler.Instance.OnceNowAsync<ClusterIdAttrHandler>();

        ctx.ClusterId.Should().Be(ClusterIdAttrHandler.ClusterId);
        attrCluster.Jobs.Should().ContainSingle();
        defaultCluster.Jobs.Should().BeEmpty();
    }

    [Fact]
    public void OnceNow_WhenExplicitClusterIdAndAttribute_ExplicitWins()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterCluster("c-default", isDefault: true);
        var attrCluster = RegisterCluster(ClusterIdAttrHandler.ClusterId, isDefault: false);
        var explicitCluster = RegisterCluster("c-explicit", isDefault: false);

        var ctx = JobMasterScheduler.Instance.OnceNow<ClusterIdAttrHandler>(clusterId: "c-explicit");

        ctx.ClusterId.Should().Be("c-explicit");
        explicitCluster.Jobs.Should().ContainSingle();
        attrCluster.Jobs.Should().BeEmpty();
    }

    [Fact]
    public void OnceNow_WhenHandlerHasDefinitionConfigClusterId_UsesConfigCluster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var defaultCluster = RegisterCluster("c-default", isDefault: true);
        var configCluster = RegisterCluster(ClusterIdDefinitionAttribute.ClusterId, isDefault: false);

        var ctx = JobMasterScheduler.Instance.OnceNow<ClusterIdDefinitionHandler>();

        ctx.ClusterId.Should().Be(ClusterIdDefinitionAttribute.ClusterId);
        configCluster.Jobs.Should().ContainSingle();
        defaultCluster.Jobs.Should().BeEmpty();
    }

    [Fact]
    public void OnceNow_WhenAttributeClusterHasPriorityDisabled_ValidatesAgainstAttributeCluster()
    {
        // Guards against validating against the raw (null → default) clusterId argument instead of the
        // resolved one: the default cluster allows Medium, only the attribute cluster disables it.
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterCluster("c-default", isDefault: true);
        var attrCluster = RegisterCluster(ClusterIdAttrHandler.ClusterId, isDefault: false,
            disabledPriorities: new HashSet<JobPriority> { JobPriority.Medium });

        JobMasterScheduler.Instance
            .Invoking(s => s.OnceNow<ClusterIdAttrHandler>())
            .Should().Throw<InvalidOperationException>()
            .WithMessage($"*Medium*disabled*{ClusterIdAttrHandler.ClusterId}*");
        attrCluster.Jobs.Should().BeEmpty();
    }

    [Fact]
    public void Recurring_WhenHandlerHasClusterIdAttribute_UsesAttributeCluster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var defaultCluster = RegisterCluster("c-default", isDefault: true);
        var attrCluster = RegisterCluster(ClusterIdAttrHandler.ClusterId, isDefault: false);

        var ctx = JobMasterScheduler.Instance.Recurring<ClusterIdAttrHandler>(new NeverRecursCompiledExpr());

        ctx.ClusterId.Should().Be(ClusterIdAttrHandler.ClusterId);
        attrCluster.Recurring.Should().ContainSingle().Which.ClusterId.Should().Be(ClusterIdAttrHandler.ClusterId);
        defaultCluster.Recurring.Should().BeEmpty();
    }

    [Fact]
    public void Recurring_WhenHandlerPriorityIsDisabled_Throws_WithoutSaving()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var cluster = RegisterCluster("c-a", isDefault: true, new HashSet<JobPriority> { JobPriority.Critical });

        // No explicit priority: each run would resolve the handler's [JobMasterPriority(Critical)].
        JobMasterScheduler.Instance
            .Invoking(s => s.Recurring<CriticalPriorityHandler>(new NeverRecursCompiledExpr()))
            .Should().Throw<InvalidOperationException>()
            .WithMessage("*Critical*disabled*");

        cluster.Recurring.Should().BeEmpty();
    }

    [Fact]
    public async Task RecurringAsync_WhenHandlerPriorityIsDisabled_Throws()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterCluster("c-a", isDefault: true, new HashSet<JobPriority> { JobPriority.Critical });

        var act = () => JobMasterScheduler.Instance.RecurringAsync<CriticalPriorityHandler>(new NeverRecursCompiledExpr());

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*Critical*disabled*");
    }

    [Fact]
    public void Recurring_WhenHandlerPriorityIsDisabled_ButExplicitPriorityAllowed_Schedules()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var cluster = RegisterCluster("c-a", isDefault: true, new HashSet<JobPriority> { JobPriority.Critical });

        JobMasterScheduler.Instance.Recurring<CriticalPriorityHandler>(new NeverRecursCompiledExpr(), priority: JobPriority.High);

        cluster.Recurring.Should().ContainSingle().Which.Priority.Should().Be(JobRecordPriority.High);
    }

    [Fact]
    public void Recurring_WhenHandlerPriorityAllowed_DoesNotStoreIt()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var cluster = RegisterCluster("c-a", isDefault: true, new HashSet<JobPriority> { JobPriority.VeryLow });

        JobMasterScheduler.Instance.Recurring<CriticalPriorityHandler>(new NeverRecursCompiledExpr());

        // Checked only: still resolved from the handler on each run.
        cluster.Recurring.Should().ContainSingle().Which.Priority.Should().BeNull();
    }

    [Fact]
    public void Recurring_WhenExplicitClusterIdAndAttribute_ExplicitWins()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterCluster("c-default", isDefault: true);
        var attrCluster = RegisterCluster(ClusterIdAttrHandler.ClusterId, isDefault: false);
        var explicitCluster = RegisterCluster("c-explicit", isDefault: false);

        JobMasterScheduler.Instance.Recurring<ClusterIdAttrHandler>(new NeverRecursCompiledExpr(), clusterId: "c-explicit");

        explicitCluster.Recurring.Should().ContainSingle();
        attrCluster.Recurring.Should().BeEmpty();
    }

    [Fact]
    public void AdvancedOnceNow_WithDefinitionAttributeClusterId_UsesConfigCluster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var defaultCluster = RegisterCluster("c-default", isDefault: true);
        var configCluster = RegisterCluster(ClusterIdDefinitionAttribute.ClusterId, isDefault: false);

        var ctx = JobMasterScheduler.Instance.Advanced.OnceNow<ClusterIdDefinitionAttribute>();

        ctx.ClusterId.Should().Be(ClusterIdDefinitionAttribute.ClusterId);
        configCluster.Jobs.Should().ContainSingle();
        defaultCluster.Jobs.Should().BeEmpty();
    }

    [Fact]
    public void AdvancedOnceNow_WithDefinitionAttributeClusterId_PerCallOverrideKeepsConfigCluster()
    {
        // A per-call override (here priority) rebuilds the config in ApplyOverrides — the ClusterId must survive.
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterCluster("c-default", isDefault: true);
        var configCluster = RegisterCluster(ClusterIdDefinitionAttribute.ClusterId, isDefault: false);

        JobMasterScheduler.Instance.Advanced.OnceNow<ClusterIdDefinitionAttribute>(priority: JobPriority.Critical);

        configCluster.Jobs.Should().ContainSingle().Which.Priority.Should().Be(JobRecordPriority.Critical);
    }

    [Fact]
    public void AdvancedOnceNow_WithDefinitionAttributeClusterId_ExplicitWins()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterCluster("c-default", isDefault: true);
        var configCluster = RegisterCluster(ClusterIdDefinitionAttribute.ClusterId, isDefault: false);
        var explicitCluster = RegisterCluster("c-explicit", isDefault: false);

        JobMasterScheduler.Instance.Advanced.OnceNow<ClusterIdDefinitionAttribute>(clusterId: "c-explicit");

        explicitCluster.Jobs.Should().ContainSingle();
        configCluster.Jobs.Should().BeEmpty();
    }

    [Fact]
    public void AdvancedOnceNow_WithConfigObjectClusterId_UsesConfigCluster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var defaultCluster = RegisterCluster("c-default", isDefault: true);
        var configCluster = RegisterCluster("c-config-obj", isDefault: false);

        var config = new JobDefinitionConfig("orders.process", clusterId: "c-config-obj");
        var ctx = JobMasterScheduler.Instance.Advanced.OnceNow(config);

        ctx.ClusterId.Should().Be("c-config-obj");
        configCluster.Jobs.Should().ContainSingle();
        defaultCluster.Jobs.Should().BeEmpty();
    }

    [Fact]
    public void AdvancedOnceNow_WithConfigObjectWithoutClusterId_UsesDefaultCluster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var defaultCluster = RegisterCluster("c-default", isDefault: true);

        var ctx = JobMasterScheduler.Instance.Advanced.OnceNow(new JobDefinitionConfig("orders.process"));

        ctx.ClusterId.Should().Be("c-default");
        defaultCluster.Jobs.Should().ContainSingle();
    }

    [Fact]
    public void AdvancedRecurring_WithDefinitionAttributeClusterId_UsesConfigCluster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var defaultCluster = RegisterCluster("c-default", isDefault: true);
        var configCluster = RegisterCluster(ClusterIdDefinitionAttribute.ClusterId, isDefault: false);

        var ctx = JobMasterScheduler.Instance.Advanced.Recurring<ClusterIdDefinitionAttribute>(new NeverRecursCompiledExpr());

        ctx.ClusterId.Should().Be(ClusterIdDefinitionAttribute.ClusterId);
        configCluster.Recurring.Should().ContainSingle();
        defaultCluster.Recurring.Should().BeEmpty();
    }

    [Fact]
    public void AdvancedRecurring_WithConfigObjectClusterId_ExplicitWins()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterCluster("c-default", isDefault: true);
        var configCluster = RegisterCluster("c-config-obj", isDefault: false);
        var explicitCluster = RegisterCluster("c-explicit", isDefault: false);

        var config = new JobDefinitionConfig("orders.recur", clusterId: "c-config-obj");
        JobMasterScheduler.Instance.Advanced.Recurring(config, new NeverRecursCompiledExpr(), clusterId: "c-explicit");

        explicitCluster.Recurring.Should().ContainSingle();
        configCluster.Recurring.Should().BeEmpty();
    }

    // Cluster ids are matched ignoring case, but what's stored must use the configured casing.

    [Fact]
    public void OnceNow_WhenAttributeClusterIdDiffersInCase_SchedulesOnConfiguredClusterWithItsCasing()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterCluster("c-default", isDefault: true);
        var attrCluster = RegisterCluster(ClusterIdAttrHandler.ClusterId, isDefault: false);

        var ctx = JobMasterScheduler.Instance.OnceNow<UpperCaseClusterIdAttrHandler>();

        ctx.ClusterId.Should().Be(ClusterIdAttrHandler.ClusterId);
        attrCluster.Jobs.Should().ContainSingle().Which.ClusterId.Should().Be(ClusterIdAttrHandler.ClusterId);
    }

    [Fact]
    public void OnceNow_WhenExplicitClusterIdDiffersInCase_UsesConfiguredCasing()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterCluster("c-default", isDefault: true);
        var explicitCluster = RegisterCluster("c-explicit", isDefault: false);

        var ctx = JobMasterScheduler.Instance.OnceNow<TestJobMasterHandler>(clusterId: "C-EXPLICIT");

        ctx.ClusterId.Should().Be("c-explicit");
        explicitCluster.Jobs.Should().ContainSingle().Which.ClusterId.Should().Be("c-explicit");
    }

    [Fact]
    public void CancelJob_WhenClusterIdDiffersInCase_FindsCluster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterCluster("c-default", isDefault: true);

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        var jobId = Guid.NewGuid();
        schedulerMock.Setup(x => x.CancelJob(jobId)).Returns(true);
        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>()).Returns(schedulerMock.Object);
        JobMasterClusterConnectionConfig.Create("c-cancel", "repo", "cnn");
        JobMasterClusterAwareComponentFactories.AddFactory("c-cancel", factoryMock.Object);

        JobMasterScheduler.Instance.CancelJob(jobId, clusterId: "C-Cancel").Should().BeTrue();
    }

    [Fact]
    public void ComponentFactories_LookupIgnoresCase()
    {
        // Callers such as the API's /{clusterId}/... routes pass the raw id straight to GetFactory.
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var factory = new Mock<IJobMasterClusterAwareComponentFactory>().Object;
        JobMasterClusterAwareComponentFactories.AddFactory("c-factory", factory);

        JobMasterClusterAwareComponentFactories.GetFactory("C-Factory").Should().BeSameAs(factory);
        JobMasterClusterAwareComponentFactories.TryGetFactory("C-FACTORY").Should().BeSameAs(factory);
    }

    [Fact]
    public void StaticCollection_WhenProfileClusterIdDiffersInCase_UsesConfiguredCasing()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        JobMasterClusterConnectionConfig.Create("c-profile", "repo", "cnn", isDefault: true);

        var profile = new StaticRecurringSchedulesProfileInfo("profile", "C-PROFILE", workerLane: null);
        var definition = new RecurringScheduleDefinitionCollection(profile, "c-profile")
            .Add(typeof(TestJobMasterHandler), "TimeSpanInterval", "00:06:00")
            .ToReadOnly()
            .Single();

        definition.ClusterId.Should().Be("c-profile");
        definition.Id.Should().StartWith("c-profile:");
    }

    // Receipts (item 6) and ConfirmOnMaster (item 7).

    [Fact]
    public void OnceNow_WhenStoredOnMaster_ReturnsStoredOnMasterReceipt()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var schedulerMock = RegisterMockCluster("c-receipt", isDefault: true);
        schedulerMock.Setup(x => x.Schedule(It.IsAny<JobRecord>())).Returns((BucketRecord?)null);

        var receipt = JobMasterScheduler.Instance.OnceNow<TestJobMasterHandler>();

        receipt.Status.Should().Be(ScheduleReceiptStatus.StoredOnMaster);
        receipt.ClusterId.Should().Be("c-receipt");
        receipt.BucketId.Should().BeNull();
        receipt.AgentWorkerId.Should().BeNull();
        receipt.AgentConnectionId.Should().BeNull();
    }

    [Fact]
    public async Task OnceNowAsync_WhenAcceptedOnTransport_ReturnsReceiptWithBucket()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var schedulerMock = RegisterMockCluster("c-receipt", isDefault: true);
        var bucket = NewBucket("c-receipt");
        Guid? scheduledId = null;
        schedulerMock.Setup(x => x.ScheduleAsync(It.IsAny<JobRecord>()))
            .Callback<JobRecord>(m =>
            {
                m.AssignSavePendingJobToBucket(bucket);
                scheduledId = m.Id;
            })
            .ReturnsAsync(bucket);

        var receipt = await JobMasterScheduler.Instance.OnceNowAsync<TestJobMasterHandler>();

        receipt.Status.Should().Be(ScheduleReceiptStatus.AcceptedOnTransport);
        receipt.BucketId.Should().Be(bucket.Id);
        receipt.AgentWorkerId.Should().Be(bucket.AgentWorkerId);
        receipt.AgentConnectionId.Should().Be(bucket.AgentConnectionId);
        receipt.Context.Id.Should().Be(scheduledId!.Value);
    }

    [Fact]
    public void Recurring_WhenStoredOnMaster_ReturnsStoredOnMasterReceipt()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var schedulerMock = RegisterMockCluster("c-receipt", isDefault: true);
        schedulerMock.Setup(x => x.Schedule(It.IsAny<RecurringScheduleRecord>())).Returns((BucketRecord?)null);

        var receipt = JobMasterScheduler.Instance.Recurring<TestJobMasterHandler>(new NeverRecursCompiledExpr());

        receipt.Status.Should().Be(ScheduleReceiptStatus.StoredOnMaster);
        receipt.AgentConnectionId.Should().BeNull();
    }

    [Fact]
    public void Recurring_WhenAcceptedOnTransport_ReturnsReceiptWithBucket()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var schedulerMock = RegisterMockCluster("c-receipt", isDefault: true);
        var bucket = NewBucket("c-receipt");
        schedulerMock.Setup(x => x.Schedule(It.IsAny<RecurringScheduleRecord>()))
            .Callback<RecurringScheduleRecord>(m => m.AssignPendingRecurringScheduleToBucket(bucket))
            .Returns(bucket);

        var receipt = JobMasterScheduler.Instance.Recurring<TestJobMasterHandler>(new NeverRecursCompiledExpr());

        receipt.Status.Should().Be(ScheduleReceiptStatus.AcceptedOnTransport);
        receipt.BucketId.Should().Be(bucket.Id);
        receipt.AgentConnectionId.Should().Be(bucket.AgentConnectionId);
    }

    [Fact]
    public async Task ConfirmOnMasterAsync_Jobs_SkipsStoredOnMaster_AndGroupsByClusterIgnoringCase()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var clusterA = RegisterMockCluster("c-a", isDefault: true);
        var clusterB = RegisterMockCluster("c-b", isDefault: false);
        var sentToA = new List<IList<JobRecord>>();
        var sentToB = new List<IList<JobRecord>>();
        clusterA.Setup(x => x.ConfirmJobsOnMasterAsync(It.IsAny<IList<JobRecord>>()))
            .Callback<IList<JobRecord>>(sentToA.Add)
            .Returns(Task.CompletedTask);
        clusterB.Setup(x => x.ConfirmJobsOnMasterAsync(It.IsAny<IList<JobRecord>>()))
            .Callback<IList<JobRecord>>(sentToB.Add)
            .Returns(Task.CompletedTask);

        var a1 = NewJobModel("c-a");
        var a2 = NewJobModel("C-A");
        var stored = NewJobModel("c-a");
        var b1 = NewJobModel("c-b");

        await JobMasterScheduler.Instance.Advanced.ConfirmOnMasterAsync(new[]
        {
            new JobScheduleReceipt(ScheduleReceiptStatus.AcceptedOnTransport, a1),
            new JobScheduleReceipt(ScheduleReceiptStatus.AcceptedOnTransport, a2),
            new JobScheduleReceipt(ScheduleReceiptStatus.StoredOnMaster, stored),
            new JobScheduleReceipt(ScheduleReceiptStatus.AcceptedOnTransport, b1),
        });

        sentToA.Should().ContainSingle().Which.Should().BeEquivalentTo(new[] { a1, a2 });
        sentToB.Should().ContainSingle().Which.Should().BeEquivalentTo(new[] { b1 });
    }

    [Fact]
    public async Task ConfirmOnMasterAsync_RecurringSchedules_SkipsStoredOnMaster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var cluster = RegisterMockCluster("c-a", isDefault: true);
        var sent = new List<IList<RecurringScheduleRecord>>();
        cluster.Setup(x => x.ConfirmRecurringSchedulesOnMasterAsync(It.IsAny<IList<RecurringScheduleRecord>>()))
            .Callback<IList<RecurringScheduleRecord>>(sent.Add)
            .Returns(Task.CompletedTask);

        var accepted = NewRecurringModel("c-a");
        var stored = NewRecurringModel("c-a");

        await JobMasterScheduler.Instance.Advanced.ConfirmOnMasterAsync(new[]
        {
            new RecurringScheduleReceipt(ScheduleReceiptStatus.AcceptedOnTransport, accepted),
            new RecurringScheduleReceipt(ScheduleReceiptStatus.StoredOnMaster, stored),
        });

        sent.Should().ContainSingle().Which.Should().BeEquivalentTo(new[] { accepted });
    }

    [Fact]
    public async Task ConfirmOnMasterAsync_WhenAllStoredOnMaster_NeverCallsMaster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterMockCluster("c-a", isDefault: true); // strict mock: any confirm call fails the test

        await new JobScheduleReceipt(ScheduleReceiptStatus.StoredOnMaster, NewJobModel("c-a")).ConfirmOnMasterAsync();
        await new RecurringScheduleReceipt(ScheduleReceiptStatus.StoredOnMaster, NewRecurringModel("c-a")).ConfirmOnMasterAsync();
        await JobMasterScheduler.Instance.Advanced.ConfirmOnMasterAsync(new[]
        {
            new JobScheduleReceipt(ScheduleReceiptStatus.StoredOnMaster, NewJobModel("c-a")),
        });
    }

    [Fact]
    public async Task ReceiptConfirmOnMasterAsync_WhenAcceptedOnTransport_ConfirmsThatJob()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var cluster = RegisterMockCluster("c-a", isDefault: true);
        var job = NewJobModel("c-a");
        cluster.Setup(x => x.ConfirmJobsOnMasterAsync(It.Is<IList<JobRecord>>(l => l.Count == 1 && l[0] == job)))
            .Returns(Task.CompletedTask)
            .Verifiable();

        await new JobScheduleReceipt(ScheduleReceiptStatus.AcceptedOnTransport, job).ConfirmOnMasterAsync();

        cluster.Verify();
    }

    [Fact]
    public async Task ReceiptCancelAsync_WhenAcceptedAndInsertedCancelled_ReturnsTrue_WithoutCancelById()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var cluster = RegisterMockCluster("c-a", isDefault: true); // strict: a cancel by id fails the test
        var job = NewJobModel("c-a");
        cluster.Setup(x => x.InsertCancelledJobAsync(job)).ReturnsAsync(true);

        (await new JobScheduleReceipt(ScheduleReceiptStatus.AcceptedOnTransport, job).CancelAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task ReceiptCancelAsync_WhenAcceptedButAlreadyOnMaster_CancelsByIdOnReceiptCluster()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        RegisterMockCluster("c-default", isDefault: true);
        var cluster = RegisterMockCluster("c-a", isDefault: false);
        var job = NewJobModel("c-a");
        cluster.Setup(x => x.InsertCancelledJobAsync(job)).ReturnsAsync(false);
        cluster.Setup(x => x.CancelJobAsync(job.Id)).ReturnsAsync(false);

        (await new JobScheduleReceipt(ScheduleReceiptStatus.AcceptedOnTransport, job).CancelAsync()).Should().BeFalse();

        cluster.Verify(x => x.CancelJobAsync(job.Id), Times.Once);
    }

    [Fact]
    public async Task ReceiptCancelAsync_WhenStoredOnMaster_OnlyCancelsById()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var cluster = RegisterMockCluster("c-a", isDefault: true); // strict: an insert fails the test
        var job = NewJobModel("c-a");
        cluster.Setup(x => x.CancelJobAsync(job.Id)).ReturnsAsync(true);

        (await new JobScheduleReceipt(ScheduleReceiptStatus.StoredOnMaster, job).CancelAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task RecurringReceiptCancelAsync_WhenAcceptedAndInsertedCancelled_ReturnsTrue_WithoutCancelById()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var cluster = RegisterMockCluster("c-a", isDefault: true);
        var schedule = NewRecurringModel("c-a");
        cluster.Setup(x => x.InsertCancelledRecurringScheduleAsync(schedule)).ReturnsAsync(true);

        (await new RecurringScheduleReceipt(ScheduleReceiptStatus.AcceptedOnTransport, schedule).CancelAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task RecurringReceiptCancelAsync_WhenAcceptedButAlreadyOnMaster_CancelsById()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var cluster = RegisterMockCluster("c-a", isDefault: true);
        var schedule = NewRecurringModel("c-a");
        cluster.Setup(x => x.InsertCancelledRecurringScheduleAsync(schedule)).ReturnsAsync(false);
        cluster.Setup(x => x.CancelRecurringAsync(schedule.Id)).ReturnsAsync(true);

        (await new RecurringScheduleReceipt(ScheduleReceiptStatus.AcceptedOnTransport, schedule).CancelAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task RecurringReceiptCancelAsync_WhenStoredOnMaster_OnlyCancelsById()
    {
        using var _ = new StaticStateScope(new FakeRuntime(started: true));
        var cluster = RegisterMockCluster("c-a", isDefault: true);
        var schedule = NewRecurringModel("c-a");
        cluster.Setup(x => x.CancelRecurringAsync(schedule.Id)).ReturnsAsync(true);

        (await new RecurringScheduleReceipt(ScheduleReceiptStatus.StoredOnMaster, schedule).CancelAsync()).Should().BeTrue();
    }

    private static Mock<IJobMasterSchedulerClusterAware> RegisterMockCluster(string clusterId, bool isDefault)
    {
        var clusterCfg = JobMasterClusterConnectionConfig.Create(clusterId, "repo", "cnn", isDefault);
        clusterCfg.AddAgentConnectionString(name: "a", connectionString: "cnn-agent", repositoryTypeId: "repo-agent");
        clusterCfg.MarkAsReady();

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock.Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>()).Returns(schedulerMock.Object);
        factoryMock.Setup(x => x.GetComponent<IMasterClusterConfigurationService>()).Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);
        return schedulerMock;
    }

    private static BucketRecord NewBucket(string clusterId) => new()
    { ClusterId = clusterId,
        Id = $"{clusterId}.bucket",
        Name = $"{clusterId}.bucket",
        AgentConnectionId = new AgentConnectionIdRecord(clusterId, "a").IdValue,
        AgentWorkerId = "w",
        Status = BucketRecordStatus.Active,
        Priority = JobRecordPriority.Medium,
    };

    private static JobRecord NewJobModel(string clusterId) => new(clusterId)
    {
        Id = Guid.NewGuid(),
        JobDefinitionId = "def",
        TriggerSourceType = JobRecordTriggerSourceType.Once,
        Priority = JobRecordPriority.Medium,
        ScheduledAt = DateTime.UtcNow,
        NextPlanExecutionAt = DateTime.UtcNow,
        Status = JobRecordStatus.PendingSave,
        Timeout = TimeSpan.FromSeconds(5),
        MsgData = "{}",
        CreatedAt = DateTime.UtcNow,
    };

    private static RecurringScheduleRecord NewRecurringModel(string clusterId) => new(clusterId)
    {
        Id = Guid.NewGuid(),
        JobDefinitionId = "def",
        MsgData = "{}",
        CreatedAt = DateTime.UtcNow,
        Priority = JobRecordPriority.Medium,
    };

    [JobMasterClusterId("C-ATTR")]
    private sealed class UpperCaseClusterIdAttrHandler : IJobMasterHandler
    {
        public Task HandleAsync(JobContext job) => Task.CompletedTask;
    }

    private sealed class ScheduledCapture
    {
        public List<JobRecord> Jobs { get; } = new();
        public List<RecurringScheduleRecord> Recurring { get; } = new();
    }

    private static ScheduledCapture RegisterCluster(string clusterId, bool isDefault, ISet<JobPriority>? disabledPriorities = null)
    {
        var clusterCfg = JobMasterClusterConnectionConfig.Create(clusterId, "repo", "cnn", isDefault);
        if (disabledPriorities != null)
        {
            clusterCfg.SetDisabledPriorities(disabledPriorities);
        }

        var capture = new ScheduledCapture();

        var configServiceMock = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        configServiceMock.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)));

        var schedulerMock = new Mock<IJobMasterSchedulerClusterAware>(MockBehavior.Strict);
        schedulerMock.Setup(x => x.Schedule(It.IsAny<JobRecord>())).Callback<JobRecord>(capture.Jobs.Add).Returns((BucketRecord?)null);
        schedulerMock.Setup(x => x.ScheduleAsync(It.IsAny<JobRecord>()))
            .Callback<JobRecord>(capture.Jobs.Add)
            .ReturnsAsync((BucketRecord?)null);
        schedulerMock.Setup(x => x.Schedule(It.IsAny<RecurringScheduleRecord>()))
            .Callback<RecurringScheduleRecord>(capture.Recurring.Add).Returns((BucketRecord?)null);

        var factoryMock = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        factoryMock.SetupGet(x => x.ClusterId).Returns(clusterId);
        factoryMock.Setup(x => x.GetComponent<IJobMasterSchedulerClusterAware>()).Returns(schedulerMock.Object);
        factoryMock.Setup(x => x.GetComponent<IMasterClusterConfigurationService>()).Returns(configServiceMock.Object);

        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factoryMock.Object);
        return capture;
    }

    [JobMasterClusterId(ClusterId)]
    private sealed class ClusterIdAttrHandler : IJobMasterHandler
    {
        public const string ClusterId = "c-attr";
        public Task HandleAsync(JobContext job) => Task.CompletedTask;
    }

    private sealed class ClusterIdDefinitionAttribute : JobDefinitionConfigAttribute, IStaticJobDefinitionConfig
    {
        public const string ClusterId = "c-config";
        public static JobDefinitionConfig Config { get; } = new JobDefinitionConfig("cluster-defid", clusterId: ClusterId);
    }

    [ClusterIdDefinitionAttribute]
    private sealed class ClusterIdDefinitionHandler : IJobMasterHandler
    {
        public Task HandleAsync(JobContext job) => Task.CompletedTask;
    }

    private sealed class TestDefinitionAttribute : JobDefinitionConfigAttribute, IStaticJobDefinitionConfig
    {
        public static JobDefinitionConfig Config { get; } = new JobDefinitionConfig(
            "advanced-defid",
            priority: JobPriority.High,
            timeout: TimeSpan.FromSeconds(42),
            workerLane: "advanced-lane");
    }

    private sealed class TestJobMasterHandler : IJobMasterHandler
    {
        public Task HandleAsync(JobContext job) => Task.CompletedTask;
    }

    [JobMasterPriority(JobPriority.Critical)]
    private sealed class CriticalPriorityHandler : IJobMasterHandler
    {
        public Task HandleAsync(JobContext job) => Task.CompletedTask;
    }

    private sealed class StaticStateScope : IDisposable
    {
        private readonly object? previousRuntime;

        private readonly IDictionary<string, IJobMasterClusterAwareComponentFactory>? factories;
        private readonly List<KeyValuePair<string, IJobMasterClusterAwareComponentFactory>> previousFactories;

        private readonly ISet<JobMasterClusterConnectionConfig>? clusterConfigs;
        private readonly List<JobMasterClusterConnectionConfig> previousClusterConfigs;

        private readonly object? previousDefaultBacking;

        public StaticStateScope(IJobMasterRuntime runtime)
        {
            var runtimeSingletonType = typeof(JobMasterRuntimeSingleton);
            var instanceField = runtimeSingletonType.GetField("_instance", BindingFlags.NonPublic | BindingFlags.Static);
            previousRuntime = instanceField?.GetValue(null);
            instanceField?.SetValue(null, runtime);

            var factoriesType = typeof(JobMasterClusterAwareComponentFactories);
            var factoriesField = factoriesType.GetField("factories", BindingFlags.NonPublic | BindingFlags.Static);
            factories = (IDictionary<string, IJobMasterClusterAwareComponentFactory>?)factoriesField?.GetValue(null);
            previousFactories = factories?.ToList() ?? new List<KeyValuePair<string, IJobMasterClusterAwareComponentFactory>>();
            factories?.Clear();

            var clusterCfgType = typeof(JobMasterClusterConnectionConfig);
            var clusterConfigsField = clusterCfgType.GetField("ClusterConfigs", BindingFlags.NonPublic | BindingFlags.Static);
            clusterConfigs = (ISet<JobMasterClusterConnectionConfig>?)clusterConfigsField?.GetValue(null);
            previousClusterConfigs = clusterConfigs?.ToList() ?? new List<JobMasterClusterConnectionConfig>();
            clusterConfigs?.Clear();

            var defaultBackingField = clusterCfgType.GetField("DefaultBacking", BindingFlags.NonPublic | BindingFlags.Static);
            previousDefaultBacking = defaultBackingField?.GetValue(null);
            defaultBackingField?.SetValue(null, null);
        }

        public void Dispose()
        {
            var runtimeSingletonType = typeof(JobMasterRuntimeSingleton);
            var instanceField = runtimeSingletonType.GetField("_instance", BindingFlags.NonPublic | BindingFlags.Static);
            instanceField?.SetValue(null, previousRuntime);

            factories?.Clear();
            foreach (var kvp in previousFactories)
            {
                factories![kvp.Key] = kvp.Value;
            }

            clusterConfigs?.Clear();
            foreach (var cfg in previousClusterConfigs)
            {
                clusterConfigs!.Add(cfg);
            }

            var clusterCfgType = typeof(JobMasterClusterConnectionConfig);
            var defaultBackingField = clusterCfgType.GetField("DefaultBacking", BindingFlags.NonPublic | BindingFlags.Static);
            defaultBackingField?.SetValue(null, previousDefaultBacking);
        }
    }
}