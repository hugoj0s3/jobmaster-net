using JobMaster.Sdk.Utils;
using System.Reflection;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Utils;
using JobMaster.SqlBase.Models.Jobs;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;

namespace JobMaster.UnitTests.Engine.Contracts;

public class JobMapperTests
{
    // Job <-> JobRecord name alignment is enforced at build time by Mapperly (JobMapper, RMG012/RMG020 as errors).

    [Fact]
    public void ToJob_ThenToRecord_ShouldRoundTripAllRecordProperties()
    {
        var raw = new JobRecord("c")
        {
            Id = Guid.Parse("b10c8e9a-0b2f-4c9f-88ea-3d7f7ac6f4d0"),
            JobDefinitionId = "def",
            TriggerSourceType = JobRecordTriggerSourceType.Once,
            BucketId = "bucket",
            AgentConnectionId = new AgentConnectionIdRecord("c", "a").IdValue,
            AgentWorkerId = "w",
            Priority = JobRecordPriority.High,
            ScheduledAt = new DateTime(2025, 01, 02, 03, 04, 05, DateTimeKind.Utc),
            NextPlanExecutionAt = new DateTime(2025, 01, 02, 03, 04, 06, DateTimeKind.Utc),
            MsgData = "{\"i\":123}",
            Metadata = "{\"m\":\"x\"}",
            Status = JobRecordStatus.OnMaster,
            NumberOfFailures = 2,
            Timeout = TimeSpan.FromSeconds(7),
            MaxNumberOfRetries = 3,
            CreatedAt = new DateTime(2025, 01, 02, 03, 04, 07, DateTimeKind.Utc),
            SourceId = Guid.Parse("9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d"),
            PartitionLockId = JobMasterRandomUtil.NewGuid4(),
            PartitionLockExpiresAt = new DateTime(2025, 01, 02, 03, 05, 00, DateTimeKind.Utc),
            ProcessDeadline = new DateTime(2025, 01, 02, 03, 06, 00, DateTimeKind.Utc),
            WorkerLane = "lane"
        };

        var job = JobMapper.ToJob(raw);
        var raw2 = JobMapper.ToRecord(job);

        foreach (var prop in GetRelevantPublicProperties(typeof(JobRecord), "IsValid"))
        {
            if (IgnoredRoundTripPropertyNames.Contains(prop.Name))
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

            if (prop.PropertyType == typeof(AgentConnectionIdRecord))
            {
                ((AgentConnectionIdRecord?)actual)?.IdValue.Should().Be(((AgentConnectionIdRecord?)expected)?.IdValue, $"{prop.Name} should round-trip");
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
    public void JobRecord_And_SqlJobPersistenceRecord_ShouldRoundTripAllPersistenceProperties()
    {
        var record = new SqlJobPersistenceRecord
        {
            ClusterId = "c",
            Id = Guid.Parse("b10c8e9a-0b2f-4c9f-88ea-3d7f7ac6f4d0"),
            JobDefinitionId = "def",
            TriggerSourceType = (int)JobTriggerSourceType.Once,
            BucketId = "bucket",
            AgentConnectionId = "c:a",
            AgentWorkerId = "w",
            Priority = (int)JobPriority.High,
            ScheduledAt = new DateTime(2025, 01, 02, 03, 04, 05, DateTimeKind.Utc),
            NextPlanExecutionAt = new DateTime(2025, 01, 02, 03, 04, 06, DateTimeKind.Utc),
            MsgData = "{\"i\":123}",
            Metadata = GenericRecordEntries.FromWritableMetadata(
                "c",
                "g",
                "e",
                WritableMetadata.New().SetStringValue("m", "x")),
            // A real repository read populates MetadataJson directly (no more LEFT JOIN
            // reconstruction of Metadata) -- FromPersistence reads from this, not Metadata.
            MetadataJson = StorageJson.Serialize(WritableMetadata.New().SetStringValue("m", "x").ToDictionary()),
            Status = (int)JobStatus.OnMaster,
            NumberOfFailures = 2,
            TimeoutTicks = TimeSpan.FromSeconds(7).Ticks,
            MaxNumberOfRetries = 3,
            CreatedAt = new DateTime(2025, 01, 02, 03, 04, 07, DateTimeKind.Utc),
            SourceId = Guid.Parse("9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d"),
            PartitionLockId = JobMasterRandomUtil.NewGuid4(),
            PartitionLockExpiresAt = new DateTime(2025, 01, 02, 03, 05, 00, DateTimeKind.Utc),
            ProcessDeadline = new DateTime(2025, 01, 02, 03, 06, 00, DateTimeKind.Utc),
            WorkerLane = "lane"
        };

        var raw = SqlJobPersistenceConvertUtil.FromPersistence(record);
        var record2 = SqlJobPersistenceConvertUtil.ToPersistence(raw);

        foreach (var prop in typeof(SqlJobPersistenceRecord).GetProperties(BindingFlags.Instance | BindingFlags.Public))
        {
            if (prop.GetIndexParameters().Length != 0)
                continue;

            var expected = prop.GetValue(record);
            var actual = prop.GetValue(record2);

            if (prop.Name == nameof(SqlJobPersistenceRecord.Metadata))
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
    public void Job_ShouldExposeAllJobContextPropertyNames()
    {
        var jobPropNames = GetRelevantPublicPropertyNames(typeof(Job), "IsValid");
        // Set by the engine at run time, not copied from the job.
        var ctxPropNames = GetRelevantPublicPropertyNames(typeof(JobContext), "RecurringSchedule", "CancellationToken");

        var missingOnJob = ctxPropNames.Except(jobPropNames).OrderBy(x => x).ToArray();
        missingOnJob.Should().BeEmpty("Job should contain all JobContext properties (by name)");
    }

    private static readonly HashSet<string> IgnoredRoundTripPropertyNames = new(StringComparer.Ordinal)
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
