using System.Reflection;
using FluentAssertions;
using JobMaster.Extensibility;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.SqlBase.Models.RecurringSchedules;
using JobMaster.Engine.RecurrenceExpressions;
using JobMaster.Sdk.Serialization;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Models;

namespace JobMaster.UnitTests.Engine.Contracts;

public class RecurringScheduleMapperTests
{
    [Fact]
    public void RecurringScheduleRecord_And_SqlRecurringSchedulePersistenceRecord_ShouldHaveMatchingPublicPropertyNames_ForConversion()
    {
        var rawProps = GetRelevantPublicPropertyNames(typeof(RecurringScheduleRecord), "IsValid");
        // MetadataJson is a persistence-only optimization column (avoids a LEFT JOIN on reads) with
        // no record counterpart -- the record's Metadata (string) is what FromPersistence/ToPersistence
        // actually round-trip against it.
        var recordProps = GetRelevantPublicPropertyNames(typeof(SqlRecurringSchedulePersistenceRecord), "MetadataJson");

        static string Normalize(string name)
        {
            return name switch
            {
                nameof(RecurringScheduleRecord.Timeout) => nameof(SqlRecurringSchedulePersistenceRecord.TimeoutTicks),
                _ => name
            };
        }

        var normalizedRaw = rawProps.Select(Normalize).ToHashSet(StringComparer.Ordinal);
        var normalizedRecord = recordProps.Select(Normalize).ToHashSet(StringComparer.Ordinal);

        var missingOnRecord = normalizedRaw.Except(normalizedRecord).OrderBy(x => x).ToArray();
        var missingOnRaw = normalizedRecord.Except(normalizedRaw).OrderBy(x => x).ToArray();

        missingOnRecord.Should().BeEmpty("every public property on RecurringScheduleRecord should exist on SqlRecurringSchedulePersistenceRecord (allowing intentional naming differences)");
        missingOnRaw.Should().BeEmpty("every public property on SqlRecurringSchedulePersistenceRecord should exist on RecurringScheduleRecord (allowing intentional naming differences)");
    }

    [Fact]
    public void ToRecurringSchedule_ThenToRecord_ShouldRoundTripAllRecordProperties()
    {
        var host = new HostIdRecord("c", "host1");
        var raw = new RecurringScheduleRecord("c")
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
            MsgData = "{\"i\":123}",
            Metadata = "{\"m\":\"x\"}",
            Priority = JobRecordPriority.High,
            MaxNumberOfRetries = 3,
            Timeout = TimeSpan.FromSeconds(7),
            BucketId = "bucket",
            AgentConnectionId = new AgentConnectionIdRecord("c", "a").IdValue,
            AgentWorkerId = "w",
            PartitionLockId = Guid.Parse("12000000-0000-0000-0000-000000000000"),
            HostId = host.IdValue,
            HostDisplayName = host.HostDisplayName,
            PartitionLockExpiresAt = new DateTime(2025, 01, 02, 03, 05, 00, DateTimeKind.Utc),
            CreatedAt = new DateTime(2025, 01, 02, 03, 04, 07, DateTimeKind.Utc),
            StartAfter = new DateTime(2025, 01, 02, 03, 06, 00, DateTimeKind.Utc),
            EndBefore = new DateTime(2025, 01, 03, 00, 00, 00, DateTimeKind.Utc),
            LastPlanCoverageUntil = new DateTime(2025, 01, 05, 00, 00, 00, DateTimeKind.Utc),
            LastExecutedPlan = new DateTime(2025, 01, 04, 00, 00, 00, DateTimeKind.Utc),
            HasFailedOnLastPlanExecution = true,
            IsJobCancellationPending = true,
            StaticDefinitionLastEnsured = new DateTime(2025, 01, 06, 00, 00, 00, DateTimeKind.Utc),
            WorkerLane = "lane"
        };

        var entity = RecurringScheduleMapper.ToRecurringSchedule(raw);
        var raw2 = RecurringScheduleMapper.ToRecord(entity);

        foreach (var prop in GetRelevantPublicProperties(typeof(RecurringScheduleRecord), "IsValid"))
        {
            if (IgnoredRawRoundTripPropertyNames.Contains(prop.Name))
                continue;

            var expected = prop.GetValue(raw);
            var actual = prop.GetValue(raw2);

            if (prop.Name is "MsgData" or "Metadata")
            {
                var expectedDict = StorageJson.Deserialize<Dictionary<string, object?>>(expected as string ?? "{}");
                var actualDict = StorageJson.Deserialize<Dictionary<string, object?>>(actual as string ?? "{}");
                actualDict.Should().BeEquivalentTo(expectedDict, $"{prop.Name} should round-trip as a dictionary");
                continue;
            }

            if (prop.PropertyType == typeof(DateTime))
            {
                ((DateTime)actual!).ToUniversalTime().Should().Be(((DateTime)expected!).ToUniversalTime(), $"{prop.Name} should round-trip (UTC)");
                continue;
            }

            if (prop.PropertyType == typeof(DateTime?))
            {
                ((DateTime?)actual)?.ToUniversalTime().Should().Be(((DateTime?)expected)?.ToUniversalTime(), $"{prop.Name} should round-trip (UTC)");
                continue;
            }

            actual.Should().Be(expected, $"{prop.Name} should round-trip");
        }
    }

    [Fact]
    public void RecurringScheduleRecord_And_SqlRecurringSchedulePersistenceRecord_ShouldRoundTripAllPersistenceProperties()
    {
        var record = new SqlRecurringSchedulePersistenceRecord
        {
            ClusterId = "c",
            Id = Guid.Parse("b10c8e9a-0b2f-4c9f-88ea-3d7f7ac6f4d0"),
            Expression = "",
            ExpressionTypeId = NeverRecursExprCompiler.TypeId,
            JobDefinitionId = "def",
            StaticDefinitionId = "staticDef",
            ProfileId = "profile",
            Status = (int)RecurringScheduleStatus.Active,
            RecurringScheduleType = (int)RecurringScheduleType.Static,
            StaticDefinitionLastEnsured = new DateTime(2025, 01, 06, 00, 00, 00, DateTimeKind.Utc),
            TerminatedAt = new DateTime(2025, 01, 02, 03, 04, 05, DateTimeKind.Utc),
            MsgData = "{\"i\":123}",
            Metadata = GenericRecordEntries.FromWritableMetadata(
                "c",
                MasterGenericRecordGroupIds.RecurringScheduleMetadata,
                "e",
                WritableMetadata.New().SetStringValue("m", "x")),
            // A real repository read populates MetadataJson directly (no more LEFT JOIN
            // reconstruction of Metadata) -- FromPersistence reads from this, not Metadata.
            MetadataJson = StorageJson.Serialize(WritableMetadata.New().SetStringValue("m", "x").ToDictionary()),
            Priority = (int)JobPriority.High,
            MaxNumberOfRetries = 3,
            TimeoutTicks = TimeSpan.FromSeconds(7).Ticks,
            BucketId = "bucket",
            AgentConnectionId = "c:a",
            AgentWorkerId = "w",
            PartitionLockId = Guid.Parse("12000000-0000-0000-0000-000000000000"),
            HostId = "c:host1:abc123",
            HostDisplayName = "host1",
            PartitionLockExpiresAt = new DateTime(2025, 01, 02, 03, 05, 00, DateTimeKind.Utc),
            CreatedAt = new DateTime(2025, 01, 02, 03, 04, 07, DateTimeKind.Utc),
            StartAfter = new DateTime(2025, 01, 02, 03, 06, 00, DateTimeKind.Utc),
            EndBefore = new DateTime(2025, 01, 03, 00, 00, 00, DateTimeKind.Utc),
            LastPlanCoverageUntil = new DateTime(2025, 01, 05, 00, 00, 00, DateTimeKind.Utc),
            LastExecutedPlan = new DateTime(2025, 01, 04, 00, 00, 00, DateTimeKind.Utc),
            HasFailedOnLastPlanExecution = true,
            IsJobCancellationPending = true,
            WorkerLane = "lane"
        };

        var raw = SqlRecurringSchedulePersistenceConvertUtil.FromPersistence(record);
        var record2 = SqlRecurringSchedulePersistenceConvertUtil.ToPersistence(raw);

        foreach (var prop in typeof(SqlRecurringSchedulePersistenceRecord).GetProperties(BindingFlags.Instance | BindingFlags.Public))
        {
            if (prop.GetIndexParameters().Length != 0)
                continue;

            var expected = prop.GetValue(record);
            var actual = prop.GetValue(record2);

            if (prop.Name == nameof(SqlRecurringSchedulePersistenceRecord.Metadata))
            {
                var expectedDict = ((GenericRecordEntry?)expected)?.ToReadable().ToDictionary() ?? new Dictionary<string, object?>();
                var actualDict = ((GenericRecordEntry?)actual)?.ToReadable().ToDictionary() ?? new Dictionary<string, object?>();
                actualDict.Should().BeEquivalentTo(expectedDict, "Metadata should round-trip as a dictionary");
                continue;
            }

            if (prop.PropertyType == typeof(DateTime))
            {
                ((DateTime)actual!).ToUniversalTime().Should().Be(((DateTime)expected!).ToUniversalTime(), $"{prop.Name} should round-trip (UTC)");
                continue;
            }

            if (prop.PropertyType == typeof(DateTime?))
            {
                ((DateTime?)actual)?.ToUniversalTime().Should().Be(((DateTime?)expected)?.ToUniversalTime(), $"{prop.Name} should round-trip (UTC)");
                continue;
            }

            actual.Should().Be(expected, $"{prop.Name} should round-trip");
        }
    }

    [Fact]
    public void ToContext_ShouldMapExpectedFields()
    {
        var raw = new RecurringScheduleRecord("c")
        {
            Id = Guid.Parse("b10c8e9a-0b2f-4c9f-88ea-3d7f7ac6f4d0"),
            Expression = "",
            ExpressionTypeId = NeverRecursExprCompiler.TypeId,
            JobDefinitionId = "def",
            ProfileId = "profile",
            CreatedAt = new DateTime(2025, 01, 02, 03, 04, 07, DateTimeKind.Utc),
            RecurringScheduleType = RecurringScheduleRecordType.Dynamic,
            StaticDefinitionId = null,
            StartAfter = new DateTime(2025, 01, 02, 03, 06, 00, DateTimeKind.Utc),
            EndBefore = new DateTime(2025, 01, 03, 00, 00, 00, DateTimeKind.Utc),
            Metadata = "{\"m\":\"x\"}",
            WorkerLane = "lane"
        };

        var ctx = RecurringScheduleMapper.ToContext(raw);

        ctx.Id.Should().Be(raw.Id);
        ctx.ClusterId.Should().Be(raw.ClusterId);
        ctx.ProfileId.Should().Be(raw.ProfileId);
        ctx.CreatedAt.ToUniversalTime().Should().Be(raw.CreatedAt.ToUniversalTime());
        ctx.RecurringScheduleType.Should().Be(raw.RecurringScheduleType.ToPublic());
        ctx.StaticDefinitionId.Should().Be(raw.StaticDefinitionId);
        ctx.JobDefinitionId.Should().Be(raw.JobDefinitionId);
        ctx.StartAfter.Should().Be(raw.StartAfter);
        ctx.EndBefore.Should().Be(raw.EndBefore);
        ctx.WorkerLane.Should().Be(raw.WorkerLane);
        ctx.Metadata.ToDictionary().Should().BeEquivalentTo(new Dictionary<string, object?> { ["m"] = "x" });
    }

    private static readonly HashSet<string> IgnoredRawRoundTripPropertyNames = new(StringComparer.Ordinal)
    {
        "ClusterId"
    };

    private static IEnumerable<PropertyInfo> GetRelevantPublicProperties(Type t, params string[] ignoreNames)
    {
        return t.GetProperties(BindingFlags.Instance | BindingFlags.Public)
            .Where(p => p.GetIndexParameters().Length == 0)
            .Where(p => ignoreNames.Contains(p.Name) == false);
    }

    private static HashSet<string> GetRelevantPublicPropertyNames(Type t, params string[] ignoreNames)
    {
        return GetRelevantPublicProperties(t, ignoreNames)
            .Select(p => p.Name)
            .ToHashSet(StringComparer.Ordinal);
    }
}
