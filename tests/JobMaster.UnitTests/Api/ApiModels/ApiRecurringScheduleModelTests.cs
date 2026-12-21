using FluentAssertions;
using JobMaster.Api.Models;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.RecurrenceExpressions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Utils;

namespace JobMaster.UnitTests.Api.ApiModels;

public class ApiRecurringScheduleModelTests
{
    // The API maps schedule records itself (it doesn't reference the engine): it must show what the engine reads back.
    [Fact]
    public void FromDomain_ShowsWhatTheEngineReadsFromTheRecord()
    {
        var record = Record();
        var schedule = RecurringScheduleMapper.ToRecurringSchedule(record);

        var api = ApiRecurringScheduleModel.FromDomain(record);

        api.ClusterId.Should().Be(schedule.ClusterId);
        api.Id.Should().Be(schedule.Id.ToBase64());
        api.Expression.Should().Be(schedule.RecurExpression.Expression);
        api.ExpressionTypeId.Should().Be(schedule.RecurExpression.ExpressionTypeId);
        api.JobDefinitionId.Should().Be(schedule.JobDefinitionId);
        api.StaticDefinitionId.Should().Be(schedule.StaticDefinitionId);
        api.ProfileId.Should().Be(schedule.ProfileId);
        ((int)api.Status).Should().Be((int)schedule.Status);
        ((int)api.RecurringScheduleType).Should().Be((int)schedule.RecurringScheduleType);
        api.TerminatedAt.Should().Be(schedule.TerminatedAt);
        api.MsgData.Should().BeEquivalentTo(schedule.MsgData.ToDictionary());
        api.Metadata.Should().BeEquivalentTo(schedule.Metadata!.ToDictionary());
        ((int?)api.Priority).Should().Be((int?)schedule.Priority);
        api.MaxNumberOfRetries.Should().Be(schedule.MaxNumberOfRetries);
        api.Timeout.Should().Be(schedule.Timeout);
        api.CreatedAt.Should().Be(schedule.CreatedAt);
        api.StartAfter.Should().Be(schedule.StartAfter);
        api.EndBefore.Should().Be(schedule.EndBefore);
        api.LastPlanCoverageUntil.Should().Be(schedule.LastPlanCoverageUntil);
        api.LastExecutedPlan.Should().Be(schedule.LastExecutedPlan);
        api.HasFailedOnLastPlanExecution.Should().Be(schedule.HasFailedOnLastPlanExecution);
        api.IsJobCancellationPending.Should().Be(schedule.IsJobCancellationPending);
        api.StaticDefinitionLastEnsured.Should().Be(schedule.StaticDefinitionLastEnsured);
        api.WorkerLane.Should().Be(schedule.WorkerLane);
    }

    [Fact]
    public void FromDomain_StaticSchedule_IsIdleWhenNotEnsuredInTheLastFiveMinutesOrNotActive()
    {
        var recent = Record();
        recent.StaticDefinitionLastEnsured = DateTime.UtcNow.AddMinutes(-1);
        var stale = Record();
        stale.StaticDefinitionLastEnsured = DateTime.UtcNow.AddMinutes(-10);
        var inactive = Record();
        inactive.StaticDefinitionLastEnsured = DateTime.UtcNow;
        inactive.Status = RecurringScheduleRecordStatus.Inactive;
        var dynamicSchedule = Record();
        dynamicSchedule.RecurringScheduleType = RecurringScheduleRecordType.Dynamic;
        dynamicSchedule.Status = RecurringScheduleRecordStatus.Inactive;

        ApiRecurringScheduleModel.FromDomain(recent).IsStaticIdle.Should().BeFalse();
        ApiRecurringScheduleModel.FromDomain(stale).IsStaticIdle.Should().BeTrue();
        ApiRecurringScheduleModel.FromDomain(inactive).IsStaticIdle.Should().BeTrue();
        ApiRecurringScheduleModel.FromDomain(dynamicSchedule).IsStaticIdle.Should().BeFalse();
    }

    private static RecurringScheduleRecord Record() => new("c")
    {
        Id = Guid.Parse("b10c8e9a-0b2f-4c9f-88ea-3d7f7ac6f4d0"),
        Expression = "",
        ExpressionTypeId = NeverRecursExprCompiler.TypeId,
        JobDefinitionId = "def",
        StaticDefinitionId = "staticDef",
        ProfileId = "profile",
        Status = RecurringScheduleRecordStatus.Active,
        RecurringScheduleType = RecurringScheduleRecordType.Static,
        TerminatedAt = new DateTime(2025, 01, 02, 03, 04, 05, DateTimeKind.Utc),
        MsgData = "{\"i\":123,\"s\":\"text\"}",
        Metadata = "{\"m\":\"x\"}",
        Priority = JobRecordPriority.High,
        MaxNumberOfRetries = 3,
        Timeout = TimeSpan.FromSeconds(7),
        CreatedAt = new DateTime(2025, 01, 02, 03, 04, 07, DateTimeKind.Utc),
        StartAfter = new DateTime(2025, 01, 02, 03, 06, 00, DateTimeKind.Utc),
        EndBefore = new DateTime(2025, 01, 03, 00, 00, 00, DateTimeKind.Utc),
        LastPlanCoverageUntil = new DateTime(2025, 01, 05, 00, 00, 00, DateTimeKind.Utc),
        LastExecutedPlan = new DateTime(2025, 01, 04, 00, 00, 00, DateTimeKind.Utc),
        HasFailedOnLastPlanExecution = true,
        IsJobCancellationPending = true,
        StaticDefinitionLastEnsured = new DateTime(2025, 01, 06, 00, 00, 00, DateTimeKind.Utc),
        WorkerLane = "lane",
    };
}
