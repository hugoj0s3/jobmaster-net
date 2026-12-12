using FluentAssertions;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Extensibility;
using JobMaster.RecurrenceExpressions.TimeSpanInterval;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;

namespace JobMaster.UnitTests.Engine.Contracts;

public class StaticRecurringScheduleDefinitionMapperTests
{
    [Fact]
    public void ToRecord_CopiesEveryField_InItsStoredForm()
    {
        var startAfter = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var endBefore = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var definition = new StaticRecurringScheduleDefinition(
            clusterId: "c1",
            jobDefinitionId: "job-def",
            compiledExpr: RecurrenceExprCompilers.Compile(TimeSpanIntervalExprCompiler.TypeId, "00:00:25"),
            id: "static-1",
            priority: JobPriority.High,
            timeout: TimeSpan.FromMinutes(3),
            maxNumberOfRetries: 4,
            startAfter: startAfter,
            endBefore: endBefore,
            metadata: WritableMetadata.New().SetStringValue("m", "x"),
            workerLane: "lane-a");

        var record = StaticRecurringScheduleDefinitionMapper.ToRecord(definition);

        record.ClusterId.Should().Be("c1");
        record.Id.Should().Be("static-1");
        record.JobDefinitionId.Should().Be("job-def");
        record.ExpressionTypeId.Should().Be(TimeSpanIntervalExprCompiler.TypeId);
        record.Expression.Should().Be("00:00:25");
        record.Priority.Should().Be(JobRecordPriority.High);
        record.Timeout.Should().Be(TimeSpan.FromMinutes(3));
        record.MaxNumberOfRetries.Should().Be(4);
        record.StartAfter.Should().Be(startAfter);
        record.EndBefore.Should().Be(endBefore);
        record.Metadata.Should().Be(StorageJson.Serialize(WritableMetadata.New().SetStringValue("m", "x").ToDictionary()));
        record.WorkerLane.Should().Be("lane-a");
    }

    [Fact]
    public void UpdateStaticFromDefinition_CopiesTheDefinitionOntoTheSchedule()
    {
        var schedule = new RecurringScheduleRecord
        {
            ClusterId = "c1",
            Id = Guid.NewGuid(),
            StaticDefinitionId = "static-1",
            RecurringScheduleType = RecurringScheduleRecordType.Static,
            Expression = "old",
            ExpressionTypeId = "old-type",
        };
        var definition = new StaticRecurringScheduleDefinitionRecord
        {
            ClusterId = "c1",
            Id = "static-1",
            JobDefinitionId = "job-def",
            ExpressionTypeId = TimeSpanIntervalExprCompiler.TypeId,
            Expression = "00:00:25",
            Priority = JobRecordPriority.Low,
            Timeout = TimeSpan.FromSeconds(30),
            MaxNumberOfRetries = 2,
            Metadata = "{\"m\":\"x\"}",
            WorkerLane = "lane-a",
        };

        schedule.UpdateStaticFromDefinition(definition);

        schedule.JobDefinitionId.Should().Be("job-def");
        schedule.ExpressionTypeId.Should().Be(TimeSpanIntervalExprCompiler.TypeId);
        schedule.Expression.Should().Be("00:00:25");
        schedule.Priority.Should().Be(JobRecordPriority.Low);
        schedule.Timeout.Should().Be(TimeSpan.FromSeconds(30));
        schedule.MaxNumberOfRetries.Should().Be(2);
        schedule.Metadata.Should().Be("{\"m\":\"x\"}");
        schedule.WorkerLane.Should().Be("lane-a");
        schedule.Status.Should().Be(RecurringScheduleRecordStatus.Active);
    }
}
