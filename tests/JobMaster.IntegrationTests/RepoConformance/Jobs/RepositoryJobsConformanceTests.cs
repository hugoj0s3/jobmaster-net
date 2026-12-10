using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using System.Text.Json;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using System.Diagnostics;
using Xunit;
using Xunit.Abstractions;
using JobMaster.Engine.Models;

namespace JobMaster.IntegrationTests.RepoConformance.Jobs;

// Some providers' Query/AcquireAndFetchAsync/ProbeForAcquireAsync/PurgeFinalizedAsync/BulkUpdateAsync(request)
// don't wait for read freshness after a write (RavenDB deliberately doesn't -- see
// RavenDbMasterJobsRepository's own comments on why), so a write immediately followed by one of those
// reads in the same test needs to accommodate that lag itself rather than assume it. SettleAsync is
// called after seeding, before the read that depends on seeing it -- point lookups (GetAsync/ExistsAsync)
// never need it. No-op by default (SQL providers have no equivalent lag to begin with); overridden per
// provider that actually needs it, so only that provider's test run pays the wait.
public abstract class RepositoryJobsConformanceTests<TFixture>
    where TFixture : RepositoryFixtureBase
{
    protected TFixture Fixture { get; }
    protected ITestOutputHelper Output { get; }

    protected RepositoryJobsConformanceTests(TFixture fixture, ITestOutputHelper output)
    {
        Fixture = fixture;
        Output = output;
    }

    protected virtual Task SettleAsync() => Task.CompletedTask;

    [Fact]
    public async Task AddAndGet_ShouldRoundTrip()
    {
        var now = DateTime.UtcNow;

        var job = NewJob(
            jobDefinitionId: "job-def-rt-" + JobMasterRandomUtil.NewGuid4(),
            status: JobMasterJobStatus.InBucket,
            scheduledAt: now.AddMinutes(1),
            workerLane: "LANE_RT");

        job.BucketId = "bucket-1";
        job.AgentConnectionId = Fixture.AgentConnectionId;
        job.AgentWorkerId = "worker-1";
        job.NumberOfFailures = 2;
        job.MaxNumberOfRetries = 7;
        job.Timeout = TimeSpan.FromSeconds(123);
        job.SourceId = JobMasterRandomUtil.NewGuid4();
        job.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        job.PartitionLockExpiresAt = now.AddMinutes(30);
        job.ProcessDeadline = now.AddMinutes(20);
        job.ProcessStartedAt = now.AddMinutes(-2);
        job.FinalizedAt = now.AddMinutes(-1);
        job.MsgData = "{\"a\":1,\"b\":\"x\"}";
        job.Metadata = "{\"meta_k\":\"meta_v\",\"n\":5}";
        job.HostId = new JobMaster.Engine.Abstractions.Models.Hosts.HostId("host-" + JobMasterRandomUtil.NewGuid4().ToString("N"), "test-host-" + JobMasterRandomUtil.NewGuid4().ToString("N"));

        await Fixture.MasterJobs.AddAsync(job);

        var fromDb = await Fixture.MasterJobs.GetAsync(job.Id);

        Assert.NotNull(fromDb);
        AssertJobEquivalent(job, fromDb!);
        // Version should be initialized on insert
        Assert.False(string.IsNullOrEmpty(fromDb!.Version));
    }

    [Fact]
    public async Task AddAndGet_ShouldRoundTrip_AllMetadataTypes()
    {
        var job = NewJob("job-def-meta-rt-" + JobMasterRandomUtil.NewGuid4());

        var guid = Guid.Parse("8e8fd3b4-1c3b-4a2b-9d86-3c28b7c7f7b1");
        var dt = new DateTime(2025, 06, 15, 10, 30, 0, DateTimeKind.Utc);

        var metadata = WritableMetadata.New()
            .SetStringValue("str", "hello world")
            .SetIntValue("int", 42)
            .SetLongValue("long", 9999999999L)
            .SetShortValue("short", (short)123)
            .SetByteValue("byte", (byte)7)
            .SetCharValue("char", 'Z')
            .SetBoolValue("bool", true)
            .SetDoubleValue("double", 3.14159)
            .SetDecimalValue("decimal", 123.456m)
            .SetDateTimeValue("dt", dt)
            .SetGuidValue("guid", guid);

        job.Metadata = KeyValueBagUtil.Serialize(metadata);

        await Fixture.MasterJobs.AddAsync(job);

        var fromDb = await Fixture.MasterJobs.GetAsync(job.Id);
        Assert.NotNull(fromDb);

        var recovered = KeyValueBagUtil.DeserializeMetadata(fromDb!.Metadata).ToReadable();

        Assert.Equal("hello world", recovered.GetStringValue("str"));
        Assert.Equal(42, recovered.GetIntValue("int"));
        Assert.Equal(9999999999L, recovered.GetLongValue("long"));
        Assert.Equal((short)123, recovered.GetShortValue("short"));
        Assert.Equal((byte)7, recovered.GetByteValue("byte"));
        Assert.Equal('Z', recovered.GetCharValue("char"));
        Assert.True(recovered.GetBoolValue("bool"));
        Assert.Equal(3.14159, recovered.GetDoubleValue("double"), 5);
        Assert.Equal(123.456m, recovered.GetDecimalValue("decimal"));
        Assert.Equal(dt, recovered.GetDateTimeValue("dt"));
        Assert.Equal(DateTimeKind.Utc, recovered.GetDateTimeValue("dt").Kind);
        Assert.Equal(guid, recovered.GetGuidValue("guid"));
    }

    [Fact]
    public async Task Update_ShouldPersistChanges()
    {
        var job = NewJob();
        job.Metadata = "{\"original\":\"meta\"}";
        await Fixture.MasterJobs.AddAsync(job);

        var updated = Clone(job);
        var originalVersion = job.Version;
        updated.JobDefinitionId = job.JobDefinitionId + "-updated";
        updated.Status = JobMasterJobStatus.Succeeded;
        updated.NextPlanExecutionAt = job.NextPlanExecutionAt?.AddMinutes(5);
        updated.WorkerLane = "LANE_UPDATE";
        updated.BucketId = "bucket-updated";
        updated.AgentConnectionId = Fixture.AgentConnectionId;
        updated.AgentWorkerId = "worker-updated";
        updated.NumberOfFailures = 3;
        updated.MaxNumberOfRetries = 9;
        updated.Timeout = TimeSpan.FromSeconds(77);
        updated.SourceId = JobMasterRandomUtil.NewGuid4();
        updated.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        updated.PartitionLockExpiresAt = DateTime.UtcNow.AddMinutes(15);
        updated.ProcessDeadline = DateTime.UtcNow.AddMinutes(5);
        updated.ProcessStartedAt = DateTime.UtcNow.AddMinutes(-10);
        updated.FinalizedAt = DateTime.UtcNow.AddMinutes(-1);
        updated.MsgData = "{\"x\":\"y\"}";
        updated.Metadata = "{\"should\":\"not-persist\"}";
        updated.HostId = new JobMaster.Engine.Abstractions.Models.Hosts.HostId("host-" + JobMasterRandomUtil.NewGuid4().ToString("N"), "updated-host-" + JobMasterRandomUtil.NewGuid4().ToString("N"));

        await Fixture.MasterJobs.UpdateAsync(updated);

        var fromDb = await Fixture.MasterJobs.GetAsync(job.Id);

        Assert.NotNull(fromDb);

        // Metadata is immutable through UpdateAsync — original value must be preserved
        AssertJsonEquivalent(job.Metadata, fromDb!.Metadata);
        Assert.NotEqual(updated.Metadata, fromDb!.Metadata);

        // Restore metadata to original for the full equivalence check on all other fields
        updated.Metadata = job.Metadata;
        AssertJobEquivalent(updated, fromDb!);

        // Version should change on update
        Assert.False(string.IsNullOrEmpty(fromDb!.Version));
        Assert.NotEqual(originalVersion, fromDb!.Version);
    }

    [Fact]
    public async Task Update_ShouldThrow_OnVersionConflict_WhenConcurrent()
    {
        var job = NewJob();
        await Fixture.MasterJobs.AddAsync(job);

        // Load two separate copies to simulate concurrent upserts
        var copyA = await Fixture.MasterJobs.GetAsync(job.Id);
        var copyB = await Fixture.MasterJobs.GetAsync(job.Id);
        Assert.NotNull(copyA);
        Assert.NotNull(copyB);

        // First upsert succeeds and advances the version
        copyA!.JobDefinitionId = copyA.JobDefinitionId + "-A";
        await Fixture.MasterJobs.UpdateAsync(copyA);

        // Second upsert uses stale version — should throw
        copyB!.JobDefinitionId = copyB.JobDefinitionId + "-B";
        await Assert.ThrowsAsync<JobMasterVersionConflictException>(() =>
            Fixture.MasterJobs.UpdateAsync(copyB));
    }

    [Fact]
    public async Task Upsert_ShouldThrow_WhenVersionMismatch()
    {
        var job = NewJob();
        await Fixture.MasterJobs.AddAsync(job);

        var current = await Fixture.MasterJobs.GetAsync(job.Id);
        Assert.NotNull(current);

        var stale = Clone(current!);
        stale.Version = JobMasterRandomUtil.NewGuid4().ToString("N");
        stale.JobDefinitionId = stale.JobDefinitionId + "-STALE";

        await Assert.ThrowsAsync<JobMasterVersionConflictException>(() =>
            Fixture.MasterJobs.UpdateAsync(stale));
    }

    [Fact]
    public async Task Query_ShouldSupport_Status_Filter()
    {
        var def = "defStatus-" + JobMasterRandomUtil.NewGuid4();
        await Fixture.MasterJobs.AddAsync(NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster));
        await Fixture.MasterJobs.AddAsync(NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Succeeded));

        var c = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.Succeeded, CountLimit = 100 };
        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(c);

        Assert.NotEmpty(queried);
        Assert.All(queried, j => Assert.Equal(JobMasterJobStatus.Succeeded, j.Status));
    }

    [Fact]
    public async Task Query_ShouldSupport_ScheduledFrom_Filter()
    {
        var def = "defScheduledFrom-" + JobMasterRandomUtil.NewGuid4();
        var baseTime = DateTime.UtcNow;

        var early = NewJob(jobDefinitionId: def, scheduledAt: baseTime.AddMinutes(1));
        var late = NewJob(jobDefinitionId: def, scheduledAt: baseTime.AddMinutes(10));
        await Fixture.MasterJobs.AddAsync(early);
        await Fixture.MasterJobs.AddAsync(late);

        var c = new JobQueryCriteria { JobDefinitionId = def, NextPlanExecutionAtFrom = baseTime.AddMinutes(5), CountLimit = 100 };
        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(c);

        Assert.Contains(queried, j => j.Id == late.Id);
        Assert.DoesNotContain(queried, j => j.Id == early.Id);
    }

    [Fact]
    public async Task Query_ShouldSupport_ScheduledTo_Filter()
    {
        var def = "defScheduledTo-" + JobMasterRandomUtil.NewGuid4();
        var baseTime = DateTime.UtcNow;

        var early = NewJob(jobDefinitionId: def, scheduledAt: baseTime.AddMinutes(1));
        var late = NewJob(jobDefinitionId: def, scheduledAt: baseTime.AddMinutes(10));
        await Fixture.MasterJobs.AddAsync(early);
        await Fixture.MasterJobs.AddAsync(late);

        var c = new JobQueryCriteria { JobDefinitionId = def, NextPlanExecutionAtTo = baseTime.AddMinutes(5), CountLimit = 100 };
        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(c);

        Assert.Contains(queried, j => j.Id == early.Id);
        Assert.DoesNotContain(queried, j => j.Id == late.Id);
    }

    [Fact]
    public async Task Query_ShouldSupport_ProcessDeadlineTo_Filter()
    {
        var def = "defDeadline-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var within = NewJob(jobDefinitionId: def);
        within.ProcessDeadline = now.AddMinutes(5);
        var after = NewJob(jobDefinitionId: def);
        after.ProcessDeadline = now.AddMinutes(50);

        await Fixture.MasterJobs.AddAsync(within);
        await Fixture.MasterJobs.AddAsync(after);

        var c = new JobQueryCriteria { JobDefinitionId = def, ProcessDeadlineTo = now.AddMinutes(10), CountLimit = 100 };
        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(c);

        Assert.Contains(queried, j => j.Id == within.Id);
        Assert.DoesNotContain(queried, j => j.Id == after.Id);
    }

    [Fact]
    public async Task Query_ShouldSupport_RecurringScheduleId_Filter()
    {
        var def = "defRecurring-" + JobMasterRandomUtil.NewGuid4();
        var sourceId = JobMasterRandomUtil.NewGuid4();

        var match = NewJob(jobDefinitionId: def);
        match.SourceId = sourceId;
        var other = NewJob(jobDefinitionId: def);
        other.SourceId = JobMasterRandomUtil.NewGuid4();

        await Fixture.MasterJobs.AddAsync(match);
        await Fixture.MasterJobs.AddAsync(other);

        var c = new JobQueryCriteria { JobDefinitionId = def, SourceId = sourceId, CountLimit = 100 };
        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(c);

        Assert.Contains(queried, j => j.Id == match.Id);
        Assert.DoesNotContain(queried, j => j.Id == other.Id);
    }

    [Fact]
    public async Task Query_ShouldSupport_JobDefinitionId_Filter()
    {
        var defA = "defA-" + JobMasterRandomUtil.NewGuid4();
        var defB = "defB-" + JobMasterRandomUtil.NewGuid4();
        var a = NewJob(jobDefinitionId: defA);
        var b = NewJob(jobDefinitionId: defB);
        await Fixture.MasterJobs.AddAsync(a);
        await Fixture.MasterJobs.AddAsync(b);

        var c = new JobQueryCriteria { JobDefinitionId = defA, CountLimit = 100 };
        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(c);

        Assert.Contains(queried, j => j.Id == a.Id);
        Assert.DoesNotContain(queried, j => j.Id == b.Id);
    }

    [Fact]
    public async Task Query_ShouldSupport_WorkerLane_Filter()
    {
        var def = "defLane-" + JobMasterRandomUtil.NewGuid4();
        var baseTime = DateTime.UtcNow;

        var lane1 = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: baseTime.AddMinutes(1), workerLane: "LANE_A");
        var lane2 = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: baseTime.AddMinutes(2), workerLane: "LANE_B");

        await Fixture.MasterJobs.AddAsync(lane1);
        await Fixture.MasterJobs.AddAsync(lane2);

        var criteria = new JobQueryCriteria
        {
            JobDefinitionId = def,
            WorkerLane = "LANE_A",
            CountLimit = 100,
            Offset = 0
        };

        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(criteria);

        Assert.All(queried, j => Assert.Equal("LANE_A", j.WorkerLane));
        Assert.Contains(queried, j => j.Id == lane1.Id);
        Assert.DoesNotContain(queried, j => j.Id == lane2.Id);
    }

    [Fact]
    public async Task Query_ShouldSupport_CountLimit_And_Offset()
    {
        var def = "defPaging-" + JobMasterRandomUtil.NewGuid4();
        var baseTime = DateTime.UtcNow;

        var jobs = new List<JobRawModel>();
        for (var i = 0; i < 5; i++)
        {
            var j = NewJob(jobDefinitionId: def, scheduledAt: baseTime.AddMinutes(i));
            jobs.Add(j);
            await Fixture.MasterJobs.AddAsync(j);
        }

        var c = new JobQueryCriteria
        {
            JobDefinitionId = def,
            CountLimit = 2,
            Offset = 1
        };

        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(c);
        Assert.Equal(2, queried.Count);

        var ordered = jobs.OrderBy(x => x.NextPlanExecutionAt).ThenBy(x => x.CreatedAt).Select(x => x.Id).ToList();
        var expected = ordered.Skip(1).Take(2).ToList();
        Assert.Equal(expected, queried.Select(x => x.Id).ToList());
    }

    [Fact]
    public async Task Query_ShouldSupport_MetadataFilters_AllOperations_And_Types()
    {
        var def = "defMeta-" + JobMasterRandomUtil.NewGuid4();

        var t0 = new DateTime(2025, 01, 01, 0, 0, 0, DateTimeKind.Utc);

        var a = NewJob(jobDefinitionId: def);
        a.Metadata = "{\"s\":\"alpha\",\"n\":10,\"dt\":\"2025-01-01T00:00:00Z\",\"g\":\"11111111-1111-1111-1111-111111111111\",\"dec\":10.5}";

        var b = NewJob(jobDefinitionId: def);
        b.Metadata = "{\"s\":\"alphabet\",\"n\":20,\"dt\":\"2025-01-02T00:00:00Z\",\"g\":\"22222222-2222-2222-2222-222222222222\",\"dec\":20.5}";

        var cJob = NewJob(jobDefinitionId: def);
        cJob.Metadata = "{\"s\":\"beta\",\"n\":30,\"dt\":\"2025-01-03T00:00:00Z\",\"g\":\"33333333-3333-3333-3333-333333333333\",\"dec\":30.5}";

        await Fixture.MasterJobs.AddAsync(a);
        await Fixture.MasterJobs.AddAsync(b);
        await Fixture.MasterJobs.AddAsync(cJob);
        await SettleAsync();

        // String operations
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.Eq, Value = "alpha" }, a.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.Neq, Value = "alpha" }, b.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.In, Values = new object?[] { "alpha", "beta" } }, a.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.Contains, Value = "lph" }, a.Id, b.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.StartsWith, Value = "alph" }, a.Id, b.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.EndsWith, Value = "bet" }, b.Id);

        // Numeric operations (int -> ValueInt64)
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Eq, Value = 20 }, b.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Neq, Value = 20 }, a.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.In, Values = new object?[] { 10, 30 } }, a.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Gt, Value = 10 }, b.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Gte, Value = 20 }, b.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Lt, Value = 30 }, a.Id, b.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Lte, Value = 20 }, a.Id, b.Id);

        // DateTime operations (DateTime -> ValueDateTime)
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Eq, Value = t0.AddDays(1) }, b.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Neq, Value = t0.AddDays(1) }, a.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.In, Values = new object?[] { t0, t0.AddDays(2) } }, a.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Gt, Value = t0 }, b.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Gte, Value = t0.AddDays(2) }, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Lt, Value = t0.AddDays(2) }, a.Id, b.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Lte, Value = t0.AddDays(1) }, a.Id, b.Id);

        // Guid operations (Guid -> MetadataGuidValues bucket)
        var g1 = Guid.Parse("11111111-1111-1111-1111-111111111111");
        var g3 = Guid.Parse("33333333-3333-3333-3333-333333333333");
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "g", Operation = GenericFilterOperation.Eq, Value = g1 }, a.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "g", Operation = GenericFilterOperation.Neq, Value = g1 }, b.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "g", Operation = GenericFilterOperation.In, Values = new object?[] { g1, g3 } }, a.Id, cJob.Id);

        // Decimal operations (decimal -> MetadataDecimalValues bucket)
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Eq, Value = 20.5m }, b.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Neq, Value = 20.5m }, a.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.In, Values = new object?[] { 10.5m, 30.5m } }, a.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Gt, Value = 10.5m }, b.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Gte, Value = 20.5m }, b.Id, cJob.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Lt, Value = 30.5m }, a.Id, b.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Lte, Value = 20.5m }, a.Id, b.Id);
    }

    [Fact]
    public async Task Query_MetadataFilter_KeyIgnoresCase()
    {
        var def = "defMetaCase-" + JobMasterRandomUtil.NewGuid4();

        var a = NewJob(jobDefinitionId: def);
        a.Metadata = "{\"Category\":\"billing\"}";
        var b = NewJob(jobDefinitionId: def);
        b.Metadata = "{\"Category\":\"other\"}";

        await Fixture.MasterJobs.AddAsync(a);
        await Fixture.MasterJobs.AddAsync(b);
        await SettleAsync();

        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "category", Operation = GenericFilterOperation.Eq, Value = "billing" }, a.Id);
        await AssertMetadataFilter(def, new GenericRecordValueFilter { Key = "CATEGORY", Operation = GenericFilterOperation.Neq, Value = "billing" }, b.Id);
    }

    [Fact]
    public async Task Query_WorkerLane_Filter_IgnoresCase()
    {
        var def = "defLaneCase-" + JobMasterRandomUtil.NewGuid4();

        var billing = NewJob(jobDefinitionId: def, workerLane: "Lane_Billing");
        var other = NewJob(jobDefinitionId: def, workerLane: "Lane_Other");

        await Fixture.MasterJobs.AddAsync(billing);
        await Fixture.MasterJobs.AddAsync(other);
        await SettleAsync();

        var queried = await Fixture.MasterJobs.QueryAsync(new JobQueryCriteria { JobDefinitionId = def, WorkerLane = "lane_billing", CountLimit = 100 });

        Assert.Equal(new[] { billing.Id }, queried.Select(j => j.Id).ToArray());
        Assert.Equal("Lane_Billing", queried[0].WorkerLane);
    }

    internal async Task AssertMetadataFilter(string jobDefinitionId, GenericRecordValueFilter filter, params Guid[] expectedIds)
    {
        var criteria = new JobQueryCriteria
        {
            JobDefinitionId = jobDefinitionId,
            CountLimit = 100,
            MetadataFilters = new List<GenericRecordValueFilter> { filter }
        };

        var queried = await Fixture.MasterJobs.QueryAsync(criteria);
        var ids = queried.Select(x => x.Id).ToHashSet();

        Assert.Equal(expectedIds.OrderBy(x => x).ToList(), ids.OrderBy(x => x).ToList());
    }

    internal virtual JobRawModel NewJob(
        string? jobDefinitionId = null,
        JobMasterJobStatus status = JobMasterJobStatus.OnMaster,
        DateTime? scheduledAt = null,
        string? workerLane = null)
    {
        var now = DateTime.UtcNow;
        var sched = scheduledAt ?? now;

        var job = new JobRawModel(Fixture.ClusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobDefinitionId = jobDefinitionId ?? ("job-def-" + JobMasterRandomUtil.NewGuid4()),
            TriggerSourceType = JobMasterTriggerSourceType.Once,
            Priority = JobMasterPriority.Medium,
            ScheduledAt = sched,
            NextPlanExecutionAt = sched,
            Status = status,
            Timeout = TimeSpan.FromSeconds(10),
            MaxNumberOfRetries = 0,
            MsgData = "{}",
            CreatedAt = now,
            WorkerLane = workerLane
        };

        if (status.IsFinalStatus())
        {
            job.NextPlanExecutionAt = null;
            job.FinalizedAt = sched;
        }

        return job;
    }

    private static void AssertJobEquivalent(JobRawModel expected, JobRawModel actual)
    {
        Assert.Equal(expected.ClusterId, actual.ClusterId);

        Assert.Equal(expected.Id, actual.Id);
        Assert.Equal(expected.JobDefinitionId, actual.JobDefinitionId);
        Assert.Equal(expected.TriggerSourceType, actual.TriggerSourceType);

        Assert.Equal(expected.BucketId, actual.BucketId);
        Assert.Equal(expected.AgentConnectionId?.IdValue, actual.AgentConnectionId?.IdValue);
        Assert.Equal(expected.AgentWorkerId, actual.AgentWorkerId);

        Assert.Equal(expected.Priority, actual.Priority);
        AssertDateTimeEquivalent(ToUtc(expected.ScheduledAt), ToUtc(actual.ScheduledAt));
        AssertDateTimeEquivalent(ToUtcN(expected.NextPlanExecutionAt), ToUtcN(actual.NextPlanExecutionAt));

        AssertJsonEquivalent(expected.MsgData, actual.MsgData);
        AssertJsonEquivalent(expected.Metadata, actual.Metadata);

        Assert.Equal(expected.Status, actual.Status);
        Assert.Equal(expected.NumberOfFailures, actual.NumberOfFailures);
        Assert.Equal(expected.Timeout, actual.Timeout);
        Assert.Equal(expected.MaxNumberOfRetries, actual.MaxNumberOfRetries);

        AssertDateTimeEquivalent(ToUtc(expected.CreatedAt), ToUtc(actual.CreatedAt));
        Assert.Equal(expected.SourceId, actual.SourceId);

        Assert.Equal(expected.PartitionLockId, actual.PartitionLockId);
        AssertDateTimeEquivalent(ToUtcN(expected.PartitionLockExpiresAt), ToUtcN(actual.PartitionLockExpiresAt));

        AssertDateTimeEquivalent(ToUtcN(expected.ProcessDeadline), ToUtcN(actual.ProcessDeadline));
        AssertDateTimeEquivalent(ToUtcN(expected.ProcessStartedAt), ToUtcN(actual.ProcessStartedAt));
        AssertDateTimeEquivalent(ToUtcN(expected.FinalizedAt), ToUtcN(actual.FinalizedAt));
        Assert.Equal(expected.WorkerLane, actual.WorkerLane);
        Assert.Equal(expected.HostId?.IdValue, actual.HostId?.IdValue);
        Assert.Equal(expected.HostId?.HostDisplayName, actual.HostId?.HostDisplayName);
    }

    private static DateTime ToUtc(DateTime dt) => DateTime.SpecifyKind(dt, DateTimeKind.Utc);
    private static DateTime? ToUtcN(DateTime? dt) => dt.HasValue ? DateTime.SpecifyKind(dt.Value, DateTimeKind.Utc) : null;

    private static void AssertDateTimeEquivalent(DateTime expectedUtc, DateTime actualUtc)
    {
        // Postgres timestamp precision is microseconds; .NET DateTime is 100ns ticks.
        // Allow <= 1 microsecond difference.
        var diff = (expectedUtc - actualUtc).Duration();
        Assert.True(diff <= TimeSpan.FromMilliseconds(600), $"Expected {expectedUtc:O} but was {actualUtc:O} (diff={diff.TotalMilliseconds}ms)");
    }

    private static void AssertDateTimeEquivalent(DateTime? expectedUtc, DateTime? actualUtc)
    {
        if (!expectedUtc.HasValue && !actualUtc.HasValue)
        {
            return;
        }

        Assert.True(expectedUtc.HasValue && actualUtc.HasValue);
        AssertDateTimeEquivalent(expectedUtc!.Value, actualUtc!.Value);
    }

    private static void AssertJsonEquivalent(string? expectedJson, string? actualJson)
    {
        if (string.IsNullOrWhiteSpace(expectedJson) && string.IsNullOrWhiteSpace(actualJson))
        {
            return;
        }

        Assert.False(string.IsNullOrWhiteSpace(expectedJson));
        Assert.False(string.IsNullOrWhiteSpace(actualJson));

        using var expectedDoc = JsonDocument.Parse(expectedJson!);
        using var actualDoc = JsonDocument.Parse(actualJson!);

        Assert.True(JsonElement.DeepEquals(expectedDoc.RootElement, actualDoc.RootElement));
    }

    [Fact]
    public async Task PurgeFinalizedAsync_ShouldDelete_OnlyFinalJobsOlderThanCutoff()
    {
        var def = "defPurgeFinal-" + JobMasterRandomUtil.NewGuid4();
        var baseTime = DateTime.UtcNow.AddHours(-10);
        var cutoff = baseTime.AddMinutes(5);

        var oldSucceeded = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Succeeded, scheduledAt: baseTime.AddMinutes(1));
        oldSucceeded.FinalizedAt = baseTime.AddMinutes(1);

        var oldFailed = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Failed, scheduledAt: baseTime.AddMinutes(3));
        oldFailed.FinalizedAt = baseTime.AddMinutes(3);

        var recentSucceeded = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Succeeded, scheduledAt: baseTime.AddMinutes(10));
        recentSucceeded.FinalizedAt = baseTime.AddMinutes(10);

        var heldOnMaster = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: baseTime.AddMinutes(1));

        await Fixture.MasterJobs.AddAsync(oldSucceeded);
        await Fixture.MasterJobs.AddAsync(oldFailed);
        await Fixture.MasterJobs.AddAsync(recentSucceeded);
        await Fixture.MasterJobs.AddAsync(heldOnMaster);

        var execution = new JobExecution(Fixture.ClusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobId = oldSucceeded.Id,
            StartedAt = baseTime.AddMinutes(1),
            FinalizedAt = baseTime.AddMinutes(1),
            Outcome = JobExecutionOutcomeStatus.Succeeded
        };
        await Fixture.MasterJobs.AddJobExecutionAsync(execution);

        await SettleAsync();
        var deleted = await Fixture.MasterJobs.PurgeFinalizedAsync(cutoff, limit: 100);
        Assert.True(deleted.Count >= 2, $"Expected at least 2 deleted, got {deleted.Count}");

        var remaining = await Fixture.MasterJobs.QueryAsync(new JobQueryCriteria
        {
            JobDefinitionId = def,
            CountLimit = 100
        });

        Assert.DoesNotContain(remaining, j => j.Id == oldSucceeded.Id);
        Assert.DoesNotContain(remaining, j => j.Id == oldFailed.Id);
        Assert.Contains(remaining, j => j.Id == recentSucceeded.Id);
        Assert.Contains(remaining, j => j.Id == heldOnMaster.Id);

        var executions = await Fixture.MasterJobs.QueryJobExecutionsAsync(oldSucceeded.Id);
        Assert.Empty(executions);
    }

    [Fact]
    public async Task PurgeFinalizedAsync_ShouldRespect_Limit()
    {
        var def = "defPurgeFinalLimit-" + JobMasterRandomUtil.NewGuid4();
        var baseTime = DateTime.UtcNow.AddHours(-10);
        var cutoff = baseTime.AddMinutes(50);

        for (var i = 0; i < 10; i++)
        {
            var j = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Succeeded, scheduledAt: baseTime.AddMinutes(i));
            j.FinalizedAt = baseTime.AddMinutes(i);
            await Fixture.MasterJobs.AddAsync(j);
        }

        await SettleAsync();
        var deleted = await Fixture.MasterJobs.PurgeFinalizedAsync(cutoff, limit: 3);
        Assert.True(deleted.Count <= 3, $"Expected at most 3 deleted, got {deleted.Count}");
        Assert.True(deleted.Count >= 1, $"Expected at least 1 deleted, got {deleted.Count}");

        var remaining = await Fixture.MasterJobs.QueryAsync(new JobQueryCriteria
        {
            JobDefinitionId = def,
            CountLimit = 100
        });
        Assert.True(remaining.Count >= 7, $"Expected at least 7 remaining, got {remaining.Count}");
    }

    [Fact]
    public async Task PurgeFinalizedAsync_ShouldNotDelete_NonFinalJobs()
    {
        var def = "defPurgeNonFinal-" + JobMasterRandomUtil.NewGuid4();
        var baseTime = DateTime.UtcNow.AddHours(-10);
        var cutoff = baseTime.AddMinutes(50);

        var heldOnMaster = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: baseTime.AddMinutes(1));
        var assignedToBucket = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.InBucket, scheduledAt: baseTime.AddMinutes(2));
        var processing = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Processing, scheduledAt: baseTime.AddMinutes(3));
        var pendingRetry = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Queued, scheduledAt: baseTime.AddMinutes(4));

        await Fixture.MasterJobs.AddAsync(heldOnMaster);
        await Fixture.MasterJobs.AddAsync(assignedToBucket);
        await Fixture.MasterJobs.AddAsync(processing);
        await Fixture.MasterJobs.AddAsync(pendingRetry);

        await SettleAsync();
        var deleted = await Fixture.MasterJobs.PurgeFinalizedAsync(cutoff, limit: 100);

        var remaining = await Fixture.MasterJobs.QueryAsync(new JobQueryCriteria
        {
            JobDefinitionId = def,
            CountLimit = 100
        });

        Assert.Contains(remaining, j => j.Id == heldOnMaster.Id);
        Assert.Contains(remaining, j => j.Id == assignedToBucket.Id);
        Assert.Contains(remaining, j => j.Id == processing.Id);
        Assert.Contains(remaining, j => j.Id == pendingRetry.Id);
    }

    [Fact]
    public async Task PurgeFinalizedAsync_ShouldDelete_AllFinalStatuses()
    {
        var def = "defPurgeAllFinal-" + JobMasterRandomUtil.NewGuid4();
        var baseTime = DateTime.UtcNow.AddHours(-10);
        var cutoff = baseTime.AddMinutes(50);

        var succeeded = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Succeeded, scheduledAt: baseTime.AddMinutes(1));
        var failed = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Failed, scheduledAt: baseTime.AddMinutes(2));
        var canceled = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Cancelled, scheduledAt: baseTime.AddMinutes(3));

        succeeded.FinalizedAt = succeeded.ScheduledAt;
        failed.FinalizedAt = failed.ScheduledAt;
        canceled.FinalizedAt = canceled.ScheduledAt;

        await Fixture.MasterJobs.AddAsync(succeeded);
        await Fixture.MasterJobs.AddAsync(failed);
        await Fixture.MasterJobs.AddAsync(canceled);

        await SettleAsync();
        var deleted = await Fixture.MasterJobs.PurgeFinalizedAsync(cutoff, limit: 100);
        Assert.True(deleted.Count >= 3, $"Expected at least 3 deleted, got {deleted.Count}");

        var remaining = await Fixture.MasterJobs.QueryAsync(new JobQueryCriteria
        {
            JobDefinitionId = def,
            CountLimit = 100
        });

        Assert.DoesNotContain(remaining, j => j.Id == succeeded.Id);
        Assert.DoesNotContain(remaining, j => j.Id == failed.Id);
        Assert.DoesNotContain(remaining, j => j.Id == canceled.Id);
    }

    [Fact]
    public async Task Query_ShouldReturn_ActivelyLockedJobs()
    {
        // Regression: QueryAsync defaulted to isLocked=false, silently hiding locked jobs.
        var def = "defQueryLocked-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var locked = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster);
        locked.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        locked.PartitionLockExpiresAt = now.AddMinutes(30);

        var unlocked = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster);

        await Fixture.MasterJobs.AddAsync(locked);
        await Fixture.MasterJobs.AddAsync(unlocked);

        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(new JobQueryCriteria { JobDefinitionId = def, CountLimit = 100 });

        Assert.Contains(queried, j => j.Id == locked.Id);
        Assert.Contains(queried, j => j.Id == unlocked.Id);
    }

    [Fact]
    public async Task Query_ShouldReturn_JobsWithExpiredLocks()
    {
        var def = "defQueryExpiredLock-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var expiredLock = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster);
        expiredLock.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        expiredLock.PartitionLockExpiresAt = now.AddMinutes(-10);

        await Fixture.MasterJobs.AddAsync(expiredLock);

        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(new JobQueryCriteria { JobDefinitionId = def, CountLimit = 100 });

        Assert.Contains(queried, j => j.Id == expiredLock.Id);
    }

    [Fact]
    public async Task Query_ShouldReturn_SucceededJob_AfterPartitionLockCleared()
    {
        // Regression: MarkAsSucceeded did not clear PartitionLockId/PartitionLockExpiresAt,
        // so a succeeded job with an active lock was invisible to QueryAsync.
        var def = "defSucceededLock-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var job = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster);
        job.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        job.PartitionLockExpiresAt = now.AddMinutes(30);
        await Fixture.MasterJobs.AddAsync(job);

        job.MarkAsSucceeded();
        await Fixture.MasterJobs.UpdateAsync(job);

        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(new JobQueryCriteria { JobDefinitionId = def, CountLimit = 100 });

        var fromDb = Assert.Single(queried, j => j.Id == job.Id);
        Assert.Equal(JobMasterJobStatus.Succeeded, fromDb.Status);
        Assert.Null(fromDb.PartitionLockId);
        Assert.Null(fromDb.PartitionLockExpiresAt);
    }

    [Fact]
    public async Task AcquireAndFetch_ShouldLockAndReturnMatchingJobs()
    {
        var def = "defAcquire-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var j1 = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(1));
        var j2 = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(2));
        await Fixture.MasterJobs.AddAsync(j1);
        await Fixture.MasterJobs.AddAsync(j2);

        var criteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = 100 };
        var lockId = JobMasterRandomUtil.NewGuid4();
        var expiresAt = now.AddMinutes(30);

        await SettleAsync();
        var acquired = await Fixture.MasterJobs.AcquireAndFetchAsync(criteria, lockId, expiresAt);

        Assert.Equal(2, acquired.Count);
        Assert.All(acquired, j =>
        {
            Assert.Equal(lockId, j.PartitionLockId);
            Assert.NotNull(j.PartitionLockExpiresAt);
        });

        var ids = acquired.Select(x => x.Id).ToHashSet();
        Assert.Contains(j1.Id, ids);
        Assert.Contains(j2.Id, ids);
    }

    [Fact]
    public async Task AcquireAndFetch_ShouldSkipAlreadyLockedJobs()
    {
        var def = "defAcquireSkipLocked-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var locked = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(1));
        locked.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        locked.PartitionLockExpiresAt = now.AddMinutes(30);

        var unlocked = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(2));
        unlocked.PartitionLockId = null;
        unlocked.PartitionLockExpiresAt = null;

        await Fixture.MasterJobs.AddAsync(locked);
        await Fixture.MasterJobs.AddAsync(unlocked);

        var partitionLockId = JobMasterRandomUtil.NewGuid4();
        var criteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = 100 };
        await SettleAsync();
        var acquired = await Fixture.MasterJobs.AcquireAndFetchAsync(criteria, partitionLockId, now.AddMinutes(30));

        Assert.Single(acquired);
        Assert.Equal(unlocked.Id, acquired[0].Id);
        Assert.Equal(partitionLockId, acquired[0].PartitionLockId);
    }

    [Fact]
    public async Task AcquireAndFetch_ShouldReacquireExpiredLocks()
    {
        var def = "defAcquireExpired-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;
        var partitionLockIdExpired = JobMasterRandomUtil.NewGuid4();

        var expiredLock = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(1));
        expiredLock.PartitionLockId = partitionLockIdExpired;
        expiredLock.PartitionLockExpiresAt = now.AddMinutes(-10);

        await Fixture.MasterJobs.AddAsync(expiredLock);
        
        var partitionLockId = JobMasterRandomUtil.NewGuid4();
        var criteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = 100 };
        await SettleAsync();
        var acquired = await Fixture.MasterJobs.AcquireAndFetchAsync(criteria, partitionLockId, now.AddMinutes(30));

        Assert.Single(acquired);
        Assert.Equal(expiredLock.Id, acquired[0].Id);
        Assert.Equal(partitionLockId, acquired[0].PartitionLockId);
    }

    [Fact]
    public async Task AcquireAndFetch_SecondAcquireShouldNotReturnAlreadyAcquiredJobs()
    {
        var def = "defAcquireNoOverlap-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var j1 = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(1));
        var j2 = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(2));
        await Fixture.MasterJobs.AddAsync(j1);
        await Fixture.MasterJobs.AddAsync(j2);

        var criteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = 100 };
        var partitionLockId1 = JobMasterRandomUtil.NewGuid4();
        await SettleAsync();
        var first = await Fixture.MasterJobs.AcquireAndFetchAsync(criteria, partitionLockId1, now.AddMinutes(30));
        Assert.Equal(2, first.Count);

        var partitionLockId2 = JobMasterRandomUtil.NewGuid4();
        var second = await Fixture.MasterJobs.AcquireAndFetchAsync(criteria, partitionLockId2, now.AddMinutes(30));
        Assert.Empty(second);
    }

    [Fact]
    public async Task AcquireAndFetch_ShouldRespectQueryCriteriaFilters()
    {
        var def = "defAcquireFilter-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var match = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(1));
        var noMatch = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.Succeeded, scheduledAt: now.AddMinutes(2));
        noMatch.FinalizedAt = now;

        await Fixture.MasterJobs.AddAsync(match);
        await Fixture.MasterJobs.AddAsync(noMatch);

        var partitionLockId = JobMasterRandomUtil.NewGuid4();
        var criteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = 100 };
        await SettleAsync();
        var acquired = await Fixture.MasterJobs.AcquireAndFetchAsync(criteria, partitionLockId, now.AddMinutes(30));

        Assert.Single(acquired);
        Assert.Equal(match.Id, acquired[0].Id);
    }

    [Fact]
    public async Task AcquireAndFetch_ShouldBumpVersion()
    {
        var def = "defAcquireVersion-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var job = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(1));
        await Fixture.MasterJobs.AddAsync(job);

        var beforeAcquire = await Fixture.MasterJobs.GetAsync(job.Id);
        var originalVersion = beforeAcquire!.Version;

        var partitionLockId = JobMasterRandomUtil.NewGuid4();
        var criteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = 100 };
        await SettleAsync();
        var acquired = await Fixture.MasterJobs.AcquireAndFetchAsync(criteria, partitionLockId, now.AddMinutes(30));

        Assert.Single(acquired);
        Assert.False(string.IsNullOrEmpty(acquired[0].Version));
        Assert.NotEqual(originalVersion, acquired[0].Version);
    }

    [Fact]
    public async Task AcquireAndFetch_ConcurrentCalls_ShouldNotDoubleAcquire_AnyJob()
    {
        var def = "defAcquireConcurrent-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;
        const int jobCount = 100;
        const int callers = 10;

        for (var i = 0; i < jobCount; i++)
        {
            var j = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(i + 1));
            await Fixture.MasterJobs.AddAsync(j);
        }

        var lockIds = Enumerable.Range(0, callers).Select(_ => JobMasterRandomUtil.NewGuid4()).ToArray();
        var criteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = jobCount };

        var tasks = lockIds.Select(id => Fixture.MasterJobs.AcquireAndFetchAsync(criteria, id, now.AddMinutes(30))).ToArray();
        var results = await Task.WhenAll(tasks);

        var allAcquiredIds = results.SelectMany(r => r.Select(j => j.Id)).ToList();

        // No job must appear in more than one caller's result
        Assert.Equal(allAcquiredIds.Count, allAcquiredIds.Distinct().Count());

        // Together all callers must have claimed every job exactly once
        Assert.Equal(jobCount, allAcquiredIds.Count);

        // Each returned job must carry the lockId of the caller that acquired it
        for (var c = 0; c < callers; c++)
        {
            var expectedLockId = lockIds[c];
            Assert.All(results[c], j => Assert.Equal(expectedLockId, j.PartitionLockId));
        }
    }

    [Fact]
    public async Task AcquireAndFetch_ShouldRespectCountLimit()
    {
        var def = "defAcquireLimit-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;
        var partitionLockId1 = JobMasterRandomUtil.NewGuid4();
        var partitionLockId2 = JobMasterRandomUtil.NewGuid4();

        for (var i = 0; i < 5; i++)
        {
            var j = NewJob(jobDefinitionId: def, status: JobMasterJobStatus.OnMaster, scheduledAt: now.AddMinutes(i + 1));
            await Fixture.MasterJobs.AddAsync(j);
        }

        var criteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = 2 };
        await SettleAsync();
        var acquired = await Fixture.MasterJobs.AcquireAndFetchAsync(criteria, partitionLockId1, now.AddMinutes(30));

        Assert.Equal(2, acquired.Count);
        Assert.All(acquired, j => Assert.Equal(partitionLockId1, j.PartitionLockId));

        // Remaining 3 should still be acquirable
        await SettleAsync();
        var second = await Fixture.MasterJobs.AcquireAndFetchAsync(criteria, partitionLockId2, now.AddMinutes(30));
        Assert.Equal(2, second.Count);
        Assert.All(second, j => Assert.Equal(partitionLockId2, j.PartitionLockId));

        // Overlapping IDs should be empty
        var firstIds = acquired.Select(x => x.Id).ToHashSet();
        var secondIds = second.Select(x => x.Id).ToHashSet();
        Assert.Empty(firstIds.Intersect(secondIds));
    }

    // -----------------------------------------------------------------------
    // BulkUpdate (BulkJobUpdateRequest) conformance tests
    // -----------------------------------------------------------------------

    [Fact]
    public async Task BulkUpdate_Request_ShouldApply_SpecifiedFields_ToTargetedJobs_Only()
    {
        var def = "defBulkReq-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var j1 = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(1), "LANE_A");
        var j2 = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(2), "LANE_A");
        var j3 = NewJob(def, JobMasterJobStatus.InBucket, now.AddMinutes(3), "LANE_B");
        j3.BucketId = "bucket-x";
        j3.AgentConnectionId = Fixture.AgentConnectionId;
        j3.AgentWorkerId = "worker-x";

        await Fixture.MasterJobs.AddAsync(j1);
        await Fixture.MasterJobs.AddAsync(j2);
        await Fixture.MasterJobs.AddAsync(j3);

        var request = BulkJobUpdateRequest.Cancel(new[] { j1.Id, j2.Id });
        await SettleAsync();
        await Fixture.MasterJobs.BulkUpdateAsync(request);

        var fromDb1 = await Fixture.MasterJobs.GetAsync(j1.Id);
        var fromDb2 = await Fixture.MasterJobs.GetAsync(j2.Id);
        var fromDb3 = await Fixture.MasterJobs.GetAsync(j3.Id);

        Assert.Equal(JobMasterJobStatus.Cancelled, fromDb1!.Status);
        Assert.Equal(JobMasterJobStatus.Cancelled, fromDb2!.Status);
        // j3 was not in the target set — must be unchanged
        Assert.Equal(JobMasterJobStatus.InBucket, fromDb3!.Status);
        Assert.Equal("bucket-x", fromDb3!.BucketId);
    }

    [Fact]
    public async Task BulkUpdate_Request_ShouldNotChange_NonSpecifiedFields()
    {
        var def = "defBulkReqFields-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var job = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(1), "LANE_KEEP");
        job.Priority = JobMasterPriority.Critical;
        job.Timeout = TimeSpan.FromSeconds(77);
        job.MaxNumberOfRetries = 5;
        job.NumberOfFailures = 2;
        await Fixture.MasterJobs.AddAsync(job);

        // Only update Status; all other fields must survive untouched
        var request = BulkJobUpdateRequest.For(
            new[] { job.Id },
            BulkJobUpdateProperty.For(j => j.Status, JobMasterJobStatus.Cancelled));
        await SettleAsync();
        await Fixture.MasterJobs.BulkUpdateAsync(request);

        var fromDb = await Fixture.MasterJobs.GetAsync(job.Id);

        Assert.Equal(JobMasterJobStatus.Cancelled, fromDb!.Status);
        Assert.Equal("LANE_KEEP", fromDb.WorkerLane);
        Assert.Equal(JobMasterPriority.Critical, fromDb.Priority);
        Assert.Equal(TimeSpan.FromSeconds(77), fromDb.Timeout);
        Assert.Equal(5, fromDb.MaxNumberOfRetries);
        Assert.Equal(2, fromDb.NumberOfFailures);
    }

    [Fact]
    public async Task BulkUpdate_Request_ShouldRespect_ExcludeStatuses()
    {
        var def = "defBulkExclude-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var onMaster  = NewJob(def, JobMasterJobStatus.OnMaster,   now.AddMinutes(1));
        var succeeded = NewJob(def, JobMasterJobStatus.Succeeded,  now.AddMinutes(2));
        var failed    = NewJob(def, JobMasterJobStatus.Failed,     now.AddMinutes(3));
        var cancelled = NewJob(def, JobMasterJobStatus.Cancelled,  now.AddMinutes(4));

        await Fixture.MasterJobs.AddAsync(onMaster);
        await Fixture.MasterJobs.AddAsync(succeeded);
        await Fixture.MasterJobs.AddAsync(failed);
        await Fixture.MasterJobs.AddAsync(cancelled);

        // Cancel excludes all final statuses (Succeeded, Failed, Cancelled)
        var request = BulkJobUpdateRequest.Cancel(new[] { onMaster.Id, succeeded.Id, failed.Id, cancelled.Id });
        await SettleAsync();
        await Fixture.MasterJobs.BulkUpdateAsync(request);

        Assert.Equal(JobMasterJobStatus.Cancelled,  (await Fixture.MasterJobs.GetAsync(onMaster.Id))!.Status);
        Assert.Equal(JobMasterJobStatus.Succeeded,  (await Fixture.MasterJobs.GetAsync(succeeded.Id))!.Status);
        Assert.Equal(JobMasterJobStatus.Failed,     (await Fixture.MasterJobs.GetAsync(failed.Id))!.Status);
        Assert.Equal(JobMasterJobStatus.Cancelled,  (await Fixture.MasterJobs.GetAsync(cancelled.Id))!.Status);
    }

    [Fact]
    public async Task BulkUpdate_Request_ShouldBumpVersion()
    {
        var def = "defBulkVersion-" + JobMasterRandomUtil.NewGuid4();

        var job = NewJob(def, JobMasterJobStatus.OnMaster);
        await Fixture.MasterJobs.AddAsync(job);
        var versionBefore = (await Fixture.MasterJobs.GetAsync(job.Id))!.Version;

        var request = BulkJobUpdateRequest.For(
            new[] { job.Id },
            BulkJobUpdateProperty.For(j => j.Status, JobMasterJobStatus.Cancelled));
        await SettleAsync();
        await Fixture.MasterJobs.BulkUpdateAsync(request);

        var versionAfter = (await Fixture.MasterJobs.GetAsync(job.Id))!.Version;
        Assert.False(string.IsNullOrEmpty(versionAfter));
        Assert.NotEqual(versionBefore, versionAfter);
    }

    [Fact]
    public async Task BulkUpdate_Request_HeldOnMaster_ShouldSkip_OnMasterAndFinalJobs()
    {
        var def = "defBulkHeld-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        // j1 InBucket — should be moved to OnMaster and have fields cleared
        var j1 = NewJob(def, JobMasterJobStatus.InBucket, now.AddMinutes(1));
        j1.BucketId = "bucket-held";
        j1.AgentConnectionId = Fixture.AgentConnectionId;
        j1.AgentWorkerId = "worker-held";
        j1.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        j1.PartitionLockExpiresAt = now.AddMinutes(30);
        j1.ProcessDeadline = now.AddMinutes(10);

        // j2 OnMaster with a ProcessDeadline set — should NOT be touched (excluded by HeldOnMaster)
        var j2 = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(2));
        j2.ProcessDeadline = now.AddMinutes(20);

        // j3 Succeeded (final) — should NOT be revived
        var j3 = NewJob(def, JobMasterJobStatus.Succeeded, now.AddMinutes(3));

        await Fixture.MasterJobs.AddAsync(j1);
        await Fixture.MasterJobs.AddAsync(j2);
        await Fixture.MasterJobs.AddAsync(j3);
        var j2VersionBefore = (await Fixture.MasterJobs.GetAsync(j2.Id))!.Version;

        var request = BulkJobUpdateRequest.HeldOnMaster(new[] { j1.Id, j2.Id, j3.Id });
        await SettleAsync();
        await Fixture.MasterJobs.BulkUpdateAsync(request);

        var fromDb1 = await Fixture.MasterJobs.GetAsync(j1.Id);
        var fromDb2 = await Fixture.MasterJobs.GetAsync(j2.Id);

        Assert.Equal(JobMasterJobStatus.OnMaster, fromDb1!.Status);
        Assert.Null(fromDb1.BucketId);
        Assert.Null(fromDb1.AgentConnectionId);
        Assert.Null(fromDb1.AgentWorkerId);
        Assert.Null(fromDb1.PartitionLockId);
        Assert.Null(fromDb1.PartitionLockExpiresAt);
        Assert.Null(fromDb1.ProcessDeadline);

        // j2 was OnMaster — excluded, version and ProcessDeadline must be unchanged
        Assert.Equal(j2VersionBefore, fromDb2!.Version);
        Assert.NotNull(fromDb2.ProcessDeadline);

        Assert.Equal(JobMasterJobStatus.Succeeded, (await Fixture.MasterJobs.GetAsync(j3.Id))!.Status);
    }

    // -----------------------------------------------------------------------
    // BulkUpdate (IList<JobRawModel>) conformance tests
    // -----------------------------------------------------------------------

    [Fact]
    public async Task BulkUpdate_Models_ShouldPersist_AllChanges()
    {
        var def = "defBulkModels-" + JobMasterRandomUtil.NewGuid4();

        var j1 = NewJob(def, JobMasterJobStatus.OnMaster);
        j1.Metadata = "{\"original\":\"meta\"}";
        var j2 = NewJob(def, JobMasterJobStatus.OnMaster);
        j2.Metadata = "{\"original\":\"meta2\"}";

        await Fixture.MasterJobs.AddAsync(j1);
        await Fixture.MasterJobs.AddAsync(j2);

        j1.Status = JobMasterJobStatus.Succeeded;
        j1.WorkerLane = "LANE_UPD";
        j1.NumberOfFailures = 1;
        j1.Metadata = "{\"should\":\"not-persist\"}";

        j2.Status = JobMasterJobStatus.Failed;
        j2.WorkerLane = "LANE_FAIL";
        j2.Metadata = "{\"should\":\"not-persist2\"}";

        var returned = await Fixture.MasterJobs.BulkUpdateAsync(new[] { j1, j2 });

        Assert.Equal(2, returned.Count);
        var returnedIds = returned.Select(x => x.Id).ToHashSet();
        Assert.Contains(j1.Id, returnedIds);
        Assert.Contains(j2.Id, returnedIds);

        var fromDb1 = await Fixture.MasterJobs.GetAsync(j1.Id);
        var fromDb2 = await Fixture.MasterJobs.GetAsync(j2.Id);

        Assert.Equal(JobMasterJobStatus.Succeeded, fromDb1!.Status);
        Assert.Equal("LANE_UPD", fromDb1.WorkerLane);
        Assert.Equal(1, fromDb1.NumberOfFailures);

        Assert.Equal(JobMasterJobStatus.Failed, fromDb2!.Status);
        Assert.Equal("LANE_FAIL", fromDb2.WorkerLane);

        // Metadata is immutable through BulkUpdateAsync(models) — original must be preserved
        AssertJsonEquivalent("{\"original\":\"meta\"}", fromDb1.Metadata);
        AssertJsonEquivalent("{\"original\":\"meta2\"}", fromDb2.Metadata);
    }

    [Fact]
    public async Task BulkUpdate_Models_ShouldBumpVersion_OnEachJob()
    {
        var def = "defBulkModelsVer-" + JobMasterRandomUtil.NewGuid4();

        var j1 = NewJob(def);
        var j2 = NewJob(def);
        await Fixture.MasterJobs.AddAsync(j1);
        await Fixture.MasterJobs.AddAsync(j2);

        var verBefore1 = (await Fixture.MasterJobs.GetAsync(j1.Id))!.Version;
        var verBefore2 = (await Fixture.MasterJobs.GetAsync(j2.Id))!.Version;

        j1.Status = JobMasterJobStatus.Cancelled;
        j2.Status = JobMasterJobStatus.Cancelled;

        var returned = await Fixture.MasterJobs.BulkUpdateAsync(new[] { j1, j2 });

        Assert.Equal(2, returned.Count);
        // Returned models have the new version assigned
        Assert.All(returned, j => Assert.False(string.IsNullOrEmpty(j.Version)));
        Assert.NotEqual(verBefore1, returned.First(x => x.Id == j1.Id).Version);
        Assert.NotEqual(verBefore2, returned.First(x => x.Id == j2.Id).Version);
    }

    [Fact]
    public async Task BulkUpdate_Models_ShouldReturn_OnlyRows_ThatExist()
    {
        var def = "defBulkModelsExist-" + JobMasterRandomUtil.NewGuid4();

        var real = NewJob(def);
        await Fixture.MasterJobs.AddAsync(real);

        // ghost has a valid model but a random ID that does not exist in DB
        var ghost = NewJob(def);
        ghost.Id = JobMasterRandomUtil.NewGuid4();

        real.Status = JobMasterJobStatus.Cancelled;
        ghost.Status = JobMasterJobStatus.Cancelled;

        var returned = await Fixture.MasterJobs.BulkUpdateAsync(new[] { real, ghost });

        Assert.Single(returned);
        Assert.Equal(real.Id, returned[0].Id);
    }

    [Fact]
    public async Task BulkUpdate_Models_ShouldOnlyUpdate_RowsWithMatchingVersion()
    {
        var def = "defBulkModelsVerMismatch-" + JobMasterRandomUtil.NewGuid4();

        var matching = new List<JobRawModel> { NewJob(def), NewJob(def), NewJob(def) };
        var mismatched = new List<JobRawModel> { NewJob(def), NewJob(def), NewJob(def) };
        foreach (var job in matching.Concat(mismatched))
        {
            await Fixture.MasterJobs.AddAsync(job);
        }

        var mismatchedOriginalVersions = mismatched.ToDictionary(j => j.Id, j => j.Version);

        foreach (var job in matching.Concat(mismatched))
        {
            job.Status = JobMasterJobStatus.Cancelled;
        }
        // Simulate concurrently-modified rows: each carries a version that no longer matches the DB.
        foreach (var job in mismatched)
        {
            job.SetVersion(JobMasterRandomUtil.NewGuid4().ToString("N"));
        }

        var returned = await Fixture.MasterJobs.BulkUpdateAsync(matching.Concat(mismatched).ToList());

        Assert.Equal(3, returned.Count);
        Assert.Equal(matching.Select(j => j.Id).ToHashSet(), returned.Select(j => j.Id).ToHashSet());

        foreach (var job in matching)
        {
            var fromDb = await Fixture.MasterJobs.GetAsync(job.Id);
            Assert.Equal(JobMasterJobStatus.Cancelled, fromDb!.Status);
        }

        foreach (var job in mismatched)
        {
            var fromDb = await Fixture.MasterJobs.GetAsync(job.Id);
            Assert.Equal(JobMasterJobStatus.OnMaster, fromDb!.Status);
            Assert.Equal(mismatchedOriginalVersions[job.Id], fromDb.Version);
        }
    }

    [Fact]
    public async Task BulkUpdate_Models_ShouldHandle_EmptyList()
    {
        var returned = await Fixture.MasterJobs.BulkUpdateAsync(Array.Empty<JobRawModel>());
        Assert.Empty(returned);
    }

    // -----------------------------------------------------------------------
    // Query criteria conformance: one shared dataset, one Theory per criteria
    // -----------------------------------------------------------------------

    private sealed record QueryDataset(
        string Def,
        JobRawModel Unlocked,
        JobRawModel ActiveLock,
        JobRawModel ExpiredLock,
        JobRawModel InBucketHigh,
        JobRawModel ProcessingLow,
        JobRawModel Succeeded,
        JobRawModel Failed,
        JobRawModel Cancelled,
        JobRawModel CriticalA,
        JobRawModel OnMasterB,
        JobRawModel WithSource,
        JobRawModel FarFuture,
        JobRawModel WithDeadline,
        Guid SpecificSourceId);

    private async Task<QueryDataset> CreateQueryDatasetAsync()
    {
        var def = "defQ-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;
        var specificSourceId = JobMasterRandomUtil.NewGuid4();

        var unlocked = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(1), "LANE_A");

        var activeLock = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(2), "LANE_A");
        activeLock.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        activeLock.PartitionLockExpiresAt = now.AddMinutes(30);

        var expiredLock = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(3), "LANE_A");
        expiredLock.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        expiredLock.PartitionLockExpiresAt = now.AddMinutes(-10);

        var inBucketHigh = NewJob(def, JobMasterJobStatus.InBucket, now.AddMinutes(1), "LANE_A");
        inBucketHigh.Priority = JobMasterPriority.High;
        inBucketHigh.BucketId = "bucket-q1";
        inBucketHigh.AgentConnectionId = Fixture.AgentConnectionId;
        inBucketHigh.AgentWorkerId = "worker-q1";

        var processingLow = NewJob(def, JobMasterJobStatus.Processing, now.AddMinutes(1), "LANE_B");
        processingLow.Priority = JobMasterPriority.Low;
        processingLow.BucketId = "bucket-q1";
        processingLow.AgentConnectionId = Fixture.AgentConnectionId;
        processingLow.AgentWorkerId = "worker-q1";
        processingLow.ProcessDeadline = now.AddMinutes(5);

        var succeeded = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(1), "LANE_A");
        succeeded.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        succeeded.PartitionLockExpiresAt = now.AddMinutes(30);
        succeeded.MarkAsSucceeded();

        var failed = NewJob(def, JobMasterJobStatus.Failed, now.AddMinutes(1), "LANE_A");
        var cancelled = NewJob(def, JobMasterJobStatus.Cancelled, now.AddMinutes(1), "LANE_A");

        var criticalA = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(1), "LANE_A");
        criticalA.Priority = JobMasterPriority.Critical;

        var onMasterB = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(1), "LANE_B");

        var withSource = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(1), "LANE_A");
        withSource.SourceId = specificSourceId;

        var farFuture = NewJob(def, JobMasterJobStatus.OnMaster, now.AddHours(2), "LANE_A");

        var withDeadline = NewJob(def, JobMasterJobStatus.Processing, now.AddMinutes(1), "LANE_B");
        withDeadline.BucketId = "bucket-q2";
        withDeadline.AgentConnectionId = Fixture.AgentConnectionId;
        withDeadline.AgentWorkerId = "worker-q2";
        withDeadline.ProcessDeadline = now.AddMinutes(2);

        foreach (var j in new[] { unlocked, activeLock, expiredLock, inBucketHigh, processingLow, succeeded, failed, cancelled, criticalA, onMasterB, withSource, farFuture, withDeadline })
            await Fixture.MasterJobs.AddAsync(j);

        await SettleAsync();
        return new QueryDataset(def, unlocked, activeLock, expiredLock, inBucketHigh, processingLow, succeeded, failed, cancelled, criticalA, onMasterB, withSource, farFuture, withDeadline, specificSourceId);
    }

    [Theory]
    [InlineData("NoFilter")]
    [InlineData("Status_OnMaster")]
    [InlineData("Status_InBucket")]
    [InlineData("Status_Processing")]
    [InlineData("Status_Succeeded")]
    [InlineData("Status_Failed")]
    [InlineData("Status_Cancelled")]
    [InlineData("Priority_High")]
    [InlineData("Priority_Critical")]
    [InlineData("Priority_Low")]
    [InlineData("WorkerLane_A")]
    [InlineData("WorkerLane_B")]
    [InlineData("BucketId")]
    [InlineData("SourceId")]
    [InlineData("NextPlanAt_To")]
    [InlineData("NextPlanAt_From")]
    [InlineData("ProcessDeadlineTo")]
    public async Task Query_AllCriteria(string testCase)
    {
        var d = await CreateQueryDatasetAsync();
        var now = DateTime.UtcNow;

        var (criteria, mustContain, mustNotContain) = testCase switch
        {
            // Regression: QueryAsync must return locked jobs — default isLocked=false was wrong
            "NoFilter" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, CountLimit = 100 },
                new[] { d.Unlocked.Id, d.ActiveLock.Id, d.ExpiredLock.Id, d.Succeeded.Id },
                Array.Empty<Guid>()),

            "Status_OnMaster" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, Status = JobMasterJobStatus.OnMaster, CountLimit = 100 },
                new[] { d.Unlocked.Id, d.ActiveLock.Id, d.ExpiredLock.Id, d.CriticalA.Id, d.OnMasterB.Id },
                new[] { d.InBucketHigh.Id, d.ProcessingLow.Id, d.Succeeded.Id, d.Failed.Id, d.Cancelled.Id }),

            "Status_InBucket" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, Status = JobMasterJobStatus.InBucket, CountLimit = 100 },
                new[] { d.InBucketHigh.Id },
                new[] { d.Unlocked.Id, d.ProcessingLow.Id, d.Succeeded.Id }),

            "Status_Processing" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, Status = JobMasterJobStatus.Processing, CountLimit = 100 },
                new[] { d.ProcessingLow.Id, d.WithDeadline.Id },
                new[] { d.Unlocked.Id, d.InBucketHigh.Id, d.Succeeded.Id }),

            "Status_Succeeded" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, Status = JobMasterJobStatus.Succeeded, CountLimit = 100 },
                new[] { d.Succeeded.Id },
                new[] { d.Unlocked.Id, d.Failed.Id, d.Cancelled.Id }),

            "Status_Failed" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, Status = JobMasterJobStatus.Failed, CountLimit = 100 },
                new[] { d.Failed.Id },
                new[] { d.Unlocked.Id, d.Succeeded.Id, d.Cancelled.Id }),

            "Status_Cancelled" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, Status = JobMasterJobStatus.Cancelled, CountLimit = 100 },
                new[] { d.Cancelled.Id },
                new[] { d.Unlocked.Id, d.Succeeded.Id, d.Failed.Id }),

            "Priority_High" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, Priority = JobMasterPriority.High, CountLimit = 100 },
                new[] { d.InBucketHigh.Id },
                new[] { d.Unlocked.Id, d.CriticalA.Id, d.ProcessingLow.Id }),

            "Priority_Critical" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, Priority = JobMasterPriority.Critical, CountLimit = 100 },
                new[] { d.CriticalA.Id },
                new[] { d.Unlocked.Id, d.InBucketHigh.Id, d.ProcessingLow.Id }),

            "Priority_Low" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, Priority = JobMasterPriority.Low, CountLimit = 100 },
                new[] { d.ProcessingLow.Id },
                new[] { d.Unlocked.Id, d.InBucketHigh.Id, d.CriticalA.Id }),

            "WorkerLane_A" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, WorkerLane = "LANE_A", CountLimit = 100 },
                new[] { d.Unlocked.Id, d.ActiveLock.Id, d.ExpiredLock.Id, d.InBucketHigh.Id, d.CriticalA.Id },
                new[] { d.OnMasterB.Id, d.ProcessingLow.Id, d.WithDeadline.Id }),

            "WorkerLane_B" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, WorkerLane = "LANE_B", CountLimit = 100 },
                new[] { d.OnMasterB.Id, d.ProcessingLow.Id, d.WithDeadline.Id },
                new[] { d.Unlocked.Id, d.InBucketHigh.Id, d.CriticalA.Id }),

            "BucketId" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, BucketId = "bucket-q1", CountLimit = 100 },
                new[] { d.InBucketHigh.Id, d.ProcessingLow.Id },
                new[] { d.Unlocked.Id, d.WithDeadline.Id }),

            "SourceId" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, SourceId = d.SpecificSourceId, CountLimit = 100 },
                new[] { d.WithSource.Id },
                new[] { d.Unlocked.Id, d.ActiveLock.Id }),

            "NextPlanAt_To" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, NextPlanExecutionAtTo = now.AddMinutes(90), CountLimit = 100 },
                new[] { d.Unlocked.Id, d.ActiveLock.Id, d.ExpiredLock.Id },
                new[] { d.FarFuture.Id }),

            "NextPlanAt_From" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, NextPlanExecutionAtFrom = now.AddMinutes(90), CountLimit = 100 },
                new[] { d.FarFuture.Id },
                new[] { d.Unlocked.Id, d.ActiveLock.Id }),

            "ProcessDeadlineTo" => (
                new JobQueryCriteria { JobDefinitionId = d.Def, ProcessDeadlineTo = now.AddMinutes(3), CountLimit = 100 },
                new[] { d.WithDeadline.Id },
                new[] { d.ProcessingLow.Id }),

            _ => throw new ArgumentException($"Unknown test case: {testCase}")
        };

        var results = await Fixture.MasterJobs.QueryAsync(criteria);
        var ids = results.Select(j => j.Id).ToHashSet();

        foreach (var id in mustContain)
            Assert.Contains(id, ids);
        foreach (var id in mustNotContain)
            Assert.DoesNotContain(id, ids);
    }

    [Fact]
    public async Task ProbeForAcquire_ShouldExclude_ActivelyLockedJobs_And_Include_ExpiredLocks()
    {
        // ProbeForBucketAssignment intentionally uses isLocked=false — verify it counts correctly
        var def = "defProbe-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var unlocked = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(1));
        var activeLock = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(2));
        activeLock.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        activeLock.PartitionLockExpiresAt = now.AddMinutes(30);
        var expiredLock = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(3));
        expiredLock.PartitionLockId = JobMasterRandomUtil.NewGuid4();
        expiredLock.PartitionLockExpiresAt = now.AddMinutes(-10);

        await Fixture.MasterJobs.AddAsync(unlocked);
        await Fixture.MasterJobs.AddAsync(activeLock);
        await Fixture.MasterJobs.AddAsync(expiredLock);

        var criteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = 100 };
        await SettleAsync();
        var probe = await Fixture.MasterJobs.ProbeForAcquireAsync(criteria);

        Assert.Equal(2, probe.Count);
        Assert.NotNull(probe.MinNextPlanExecutionAt);
    }

    [Fact]
    public async Task ProbeForAcquire_ShouldIgnoreNullNextPlanExecutionAt_InMin()
    {
        // NextPlanExecutionAt is cleared on finalization. MIN() over a mix of null/non-null values must
        // ignore the nulls (standard SQL aggregate semantics) rather than treating null as the smallest
        // value -- a matching finalized job must not make the whole probe report "no next execution time".
        var def = "defProbeNullNpe-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        var withValue = NewJob(def, JobMasterJobStatus.OnMaster, now.AddMinutes(5));
        var finalized = NewJob(def, JobMasterJobStatus.Succeeded, now.AddMinutes(1));
        Assert.Null(finalized.NextPlanExecutionAt);

        await Fixture.MasterJobs.AddAsync(withValue);
        await Fixture.MasterJobs.AddAsync(finalized);

        // No Status filter — both the OnMaster job and the finalized (null NextPlanExecutionAt) job match.
        var criteria = new JobQueryCriteria { JobDefinitionId = def, CountLimit = 100 };
        await SettleAsync();
        var probe = await Fixture.MasterJobs.ProbeForAcquireAsync(criteria);

        Assert.Equal(2, probe.Count);
        Assert.NotNull(probe.MinNextPlanExecutionAt);
        // Sub-millisecond precision isn't guaranteed to round-trip identically across providers
        // (e.g. Postgres' microsecond storage vs .NET's 100ns ticks), so compare with a small tolerance.
        Assert.True(
            (withValue.NextPlanExecutionAt!.Value - probe.MinNextPlanExecutionAt!.Value).Duration() < TimeSpan.FromMilliseconds(5),
            $"Expected ~{withValue.NextPlanExecutionAt.Value:O}, got {probe.MinNextPlanExecutionAt.Value:O}");
    }

    // -----------------------------------------------------------------------
    // BulkInsertIfNotExistsAsync conformance tests
    // -----------------------------------------------------------------------

    [Fact]
    public async Task BulkInsertIfNotExists_ShouldInsert_NewFinalizedJobs()
    {
        var def = "defBulkInsertNew-" + JobMasterRandomUtil.NewGuid4();

        var j1 = NewJob(def, JobMasterJobStatus.Succeeded);
        j1.Metadata = "{\"testIdentifier\":\"bulk-insert-j1\"}";
        var j2 = NewJob(def, JobMasterJobStatus.Failed);
        j2.Metadata = "{\"testIdentifier\":\"bulk-insert-j2\"}";
        // Receipt cancel inserts a not-yet-saved job already cancelled.
        var j3 = NewJob(def, JobMasterJobStatus.Cancelled);

        await Fixture.MasterJobs.BulkInsertIfNotExistsAsync(new[] { j1, j2, j3 }, Array.Empty<JobExecution>());

        var fromDb1 = await Fixture.MasterJobs.GetAsync(j1.Id);
        var fromDb2 = await Fixture.MasterJobs.GetAsync(j2.Id);
        var fromDb3 = await Fixture.MasterJobs.GetAsync(j3.Id);

        Assert.NotNull(fromDb1);
        Assert.NotNull(fromDb2);
        Assert.Equal(JobMasterJobStatus.Succeeded, fromDb1!.Status);
        Assert.Equal(JobMasterJobStatus.Failed, fromDb2!.Status);
        Assert.Equal(JobMasterJobStatus.Cancelled, Assert.IsType<JobRawModel>(fromDb3).Status);
        Assert.False(string.IsNullOrEmpty(fromDb1.Version));
        Assert.False(string.IsNullOrEmpty(fromDb2.Version));

        // Metadata lives in a separate generic-record table, not a column on the job row itself --
        // must be copied by BulkInsertIfNotExistsAsync too, not just the row (the migrate/archive
        // flows that call this rely on it to preserve TestIdentifier and any user-set metadata).
        AssertJsonEquivalent(j1.Metadata, fromDb1.Metadata);
        AssertJsonEquivalent(j2.Metadata, fromDb2.Metadata);

        await SettleAsync();
        var queried = await Fixture.MasterJobs.QueryAsync(new JobQueryCriteria
        {
            JobDefinitionId = def,
            CountLimit = 100,
            MetadataFilters = new List<GenericRecordValueFilter>
            {
                new() { Key = "testIdentifier", Operation = GenericFilterOperation.Eq, Value = "bulk-insert-j1" }
            }
        });
        Assert.Equal(j1.Id, Assert.Single(queried).Id);
    }

    [Fact]
    public async Task BulkInsertIfNotExists_ShouldPersist_AllMetadataAndMsgDataTypes()
    {
        var def = "defBulkInsertMetaMsg-" + JobMasterRandomUtil.NewGuid4();

        var guid1 = Guid.Parse("8e8fd3b4-1c3b-4a2b-9d86-3c28b7c7f7b1");
        var dt1 = new DateTime(2025, 06, 15, 10, 30, 0, DateTimeKind.Utc);
        var guid2 = Guid.Parse("9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d");
        var dt2 = new DateTime(2025, 03, 10, 08, 15, 0, DateTimeKind.Utc);

        var j1 = NewJob(def, JobMasterJobStatus.Succeeded);
        j1.Metadata = KeyValueBagUtil.Serialize(WritableMetadata.New()
            .SetStringValue("str", "j1-meta")
            .SetIntValue("int", 1)
            .SetLongValue("long", 111L)
            .SetShortValue("short", (short)11)
            .SetByteValue("byte", (byte)1)
            .SetCharValue("char", 'A')
            .SetBoolValue("bool", true)
            .SetDoubleValue("double", 1.1)
            .SetDecimalValue("decimal", 1.11m)
            .SetDateTimeValue("dt", dt1)
            .SetGuidValue("guid", guid1));
        j1.MsgData = KeyValueBagUtil.Serialize(new MessageData()
            .SetStringValue("mstr", "j1-msg")
            .SetIntValue("mint", 10)
            .SetBoolValue("mbool", true)
            .SetDateTimeValue("mdt", dt1)
            .SetGuidValue("mguid", guid1));

        var j2 = NewJob(def, JobMasterJobStatus.Failed);
        j2.Metadata = KeyValueBagUtil.Serialize(WritableMetadata.New()
            .SetStringValue("str", "j2-meta")
            .SetIntValue("int", 2)
            .SetLongValue("long", 222L)
            .SetShortValue("short", (short)22)
            .SetByteValue("byte", (byte)2)
            .SetCharValue("char", 'B')
            .SetBoolValue("bool", false)
            .SetDoubleValue("double", 2.2)
            .SetDecimalValue("decimal", 2.22m)
            .SetDateTimeValue("dt", dt2)
            .SetGuidValue("guid", guid2));
        j2.MsgData = KeyValueBagUtil.Serialize(new MessageData()
            .SetStringValue("mstr", "j2-msg")
            .SetIntValue("mint", 20)
            .SetBoolValue("mbool", false)
            .SetDateTimeValue("mdt", dt2)
            .SetGuidValue("mguid", guid2));

        await Fixture.MasterJobs.BulkInsertIfNotExistsAsync(new[] { j1, j2 }, Array.Empty<JobExecution>());

        var fromDb1 = await Fixture.MasterJobs.GetAsync(j1.Id);
        var fromDb2 = await Fixture.MasterJobs.GetAsync(j2.Id);
        Assert.NotNull(fromDb1);
        Assert.NotNull(fromDb2);

        var meta1 = KeyValueBagUtil.DeserializeMetadata(fromDb1!.Metadata).ToReadable();
        Assert.Equal("j1-meta", meta1.GetStringValue("str"));
        Assert.Equal(1, meta1.GetIntValue("int"));
        Assert.Equal(111L, meta1.GetLongValue("long"));
        Assert.Equal((short)11, meta1.GetShortValue("short"));
        Assert.Equal((byte)1, meta1.GetByteValue("byte"));
        Assert.Equal('A', meta1.GetCharValue("char"));
        Assert.True(meta1.GetBoolValue("bool"));
        Assert.Equal(1.1, meta1.GetDoubleValue("double"));
        Assert.Equal(1.11m, meta1.GetDecimalValue("decimal"));
        Assert.Equal(dt1, meta1.GetDateTimeValue("dt"));
        Assert.Equal(guid1, meta1.GetGuidValue("guid"));

        var msg1 = KeyValueBagUtil.DeserializeMessageData(fromDb1.MsgData).ToReadable();
        Assert.Equal("j1-msg", msg1.GetStringValue("mstr"));
        Assert.Equal(10, msg1.GetIntValue("mint"));
        Assert.True(msg1.GetBoolValue("mbool"));
        Assert.Equal(dt1, msg1.GetDateTimeValue("mdt"));
        Assert.Equal(guid1, msg1.GetGuidValue("mguid"));

        var meta2 = KeyValueBagUtil.DeserializeMetadata(fromDb2!.Metadata).ToReadable();
        Assert.Equal("j2-meta", meta2.GetStringValue("str"));
        Assert.Equal(2, meta2.GetIntValue("int"));
        Assert.Equal(222L, meta2.GetLongValue("long"));
        Assert.Equal((short)22, meta2.GetShortValue("short"));
        Assert.Equal((byte)2, meta2.GetByteValue("byte"));
        Assert.Equal('B', meta2.GetCharValue("char"));
        Assert.False(meta2.GetBoolValue("bool"));
        Assert.Equal(2.2, meta2.GetDoubleValue("double"));
        Assert.Equal(2.22m, meta2.GetDecimalValue("decimal"));
        Assert.Equal(dt2, meta2.GetDateTimeValue("dt"));
        Assert.Equal(guid2, meta2.GetGuidValue("guid"));

        var msg2 = KeyValueBagUtil.DeserializeMessageData(fromDb2.MsgData).ToReadable();
        Assert.Equal("j2-msg", msg2.GetStringValue("mstr"));
        Assert.Equal(20, msg2.GetIntValue("mint"));
        Assert.False(msg2.GetBoolValue("mbool"));
        Assert.Equal(dt2, msg2.GetDateTimeValue("mdt"));
        Assert.Equal(guid2, msg2.GetGuidValue("mguid"));
    }

    [Fact]
    public async Task BulkInsertIfNotExists_ShouldLeaveExistingJobs_Untouched()
    {
        var def = "defBulkInsertExisting-" + JobMasterRandomUtil.NewGuid4();

        var existing = NewJob(def, JobMasterJobStatus.Succeeded);
        await Fixture.MasterJobs.AddAsync(existing);
        var originalVersion = (await Fixture.MasterJobs.GetAsync(existing.Id))!.Version;

        // Same Id as the already-persisted job but a different payload -- if
        // BulkInsertIfNotExistsAsync overwrote existing rows instead of skipping them, this would
        // show up as a changed WorkerLane/Version below.
        var conflicting = Clone(existing);
        conflicting.WorkerLane = "SHOULD_NOT_PERSIST";
        conflicting.Metadata = "{\"should\":\"not-persist\"}";

        var brandNew = NewJob(def, JobMasterJobStatus.Cancelled);

        await Fixture.MasterJobs.BulkInsertIfNotExistsAsync(new[] { conflicting, brandNew }, Array.Empty<JobExecution>());

        var fromDbExisting = await Fixture.MasterJobs.GetAsync(existing.Id);
        Assert.NotNull(fromDbExisting);
        Assert.Equal(originalVersion, fromDbExisting!.Version);
        Assert.NotEqual("SHOULD_NOT_PERSIST", fromDbExisting.WorkerLane);
        // Metadata is guarded the same way as the row itself (WHERE NOT EXISTS keyed on the parent
        // entry) -- the conflicting copy's metadata must not have overwritten the original's.
        Assert.DoesNotContain("not-persist", fromDbExisting.Metadata ?? string.Empty);

        var fromDbNew = await Fixture.MasterJobs.GetAsync(brandNew.Id);
        Assert.NotNull(fromDbNew);
        Assert.Equal(JobMasterJobStatus.Cancelled, fromDbNew!.Status);
    }

    [Fact]
    public async Task BulkInsertIfNotExists_EmptyList_ShouldNoOp()
    {
        // Should not throw and should not touch anything else in the same cluster.
        await Fixture.MasterJobs.BulkInsertIfNotExistsAsync(Array.Empty<JobRawModel>(), Array.Empty<JobExecution>());
    }

    [Fact]
    public async Task BulkInsertIfNotExists_ShouldInsert_OnMasterJobs_AndReturnOnlyInsertedIds()
    {
        // ConfirmOnMaster path: non-final (held on master) rows, and the return value must tell which were inserted.
        var def = "defBulkInsertOnMaster-" + JobMasterRandomUtil.NewGuid4();

        var existing = NewJob(def, JobMasterJobStatus.OnMaster);
        await Fixture.MasterJobs.AddAsync(existing);

        var new1 = NewJob(def, JobMasterJobStatus.OnMaster);
        var new2 = NewJob(def, JobMasterJobStatus.OnMaster);

        var inserted = await Fixture.MasterJobs.BulkInsertIfNotExistsAsync(
            new[] { Clone(existing), new1, new2 }, Array.Empty<JobExecution>());

        Assert.Equal(new[] { new1.Id, new2.Id }.OrderBy(x => x), inserted.OrderBy(x => x));
        Assert.Equal(JobMasterJobStatus.OnMaster, (await Fixture.MasterJobs.GetAsync(new1.Id))!.Status);
        Assert.Equal(JobMasterJobStatus.OnMaster, (await Fixture.MasterJobs.GetAsync(new2.Id))!.Status);
    }

    [Fact]
    public async Task BulkInsertIfNotExists_InsertedModels_CanBeBulkUpdatedRightAway()
    {
        // The save path dispatches the models it just inserted; the engine's version-checked update must match them.
        var def = "defBulkInsertThenUpdate-" + JobMasterRandomUtil.NewGuid4();
        var job1 = NewJob(def, JobMasterJobStatus.OnMaster);
        var job2 = NewJob(def, JobMasterJobStatus.OnMaster);

        await Fixture.MasterJobs.BulkInsertIfNotExistsAsync(new[] { job1, job2 }, Array.Empty<JobExecution>());

        var updated = await Fixture.MasterJobs.BulkUpdateAsync(new List<JobRawModel> { job1, job2 });

        Assert.Equal(new[] { job1.Id, job2.Id }.OrderBy(x => x), updated.Select(x => x.Id).OrderBy(x => x));
    }

    [Fact]
    public async Task BulkInsertIfNotExists_ConcurrentWritersOfTheSameRows_ShouldNotThrow_AndInsertEachRowOnce()
    {
        // Several writers insert the same rows at once, each in its own order, so some of them hit another's commit
        // between the pre-read and the insert (duplicate key / deadlock): that must fall back, not throw.
        // Metadata on every row: its entries are what collide when the guarded row insert alone would skip silently.
        const int rows = 30, writers = 6, rounds = 5;
        var def = "defBulkInsertConcurrent-" + JobMasterRandomUtil.NewGuid4();

        for (var round = 0; round < rounds; round++)
        {
            var jobs = Enumerable.Range(0, rows).Select(_ => NewJobWithMetadata(def)).ToList();

            var results = await Task.WhenAll(Enumerable.Range(0, writers).Select(_ => Task.Run(() =>
                Fixture.MasterJobs.BulkInsertIfNotExistsAsync(
                    jobs.Select(j => Clone(j)).OrderBy(_ => Guid.NewGuid()).ToList(), Array.Empty<JobExecution>()))));

            var reportedInserted = results.SelectMany(r => r).ToList();
            var ids = jobs.Select(j => j.Id).ToList();
            Assert.Equal(ids.OrderBy(x => x), reportedInserted.OrderBy(x => x)); // each row by exactly one writer
            Assert.Equal(rows, (await Fixture.MasterJobs.QueryExistingIdsAsync(ids)).Count);
        }
    }

    private JobRawModel NewJobWithMetadata(string def)
    {
        var job = NewJob(def, JobMasterJobStatus.OnMaster);
        job.Metadata = "{\"race\":\"yes\"}";
        return job;
    }

    [Fact]
    public async Task QueryExistingIds_ShouldReturnOnlyIdsOnMaster()
    {
        var def = "defQueryExistingIds-" + JobMasterRandomUtil.NewGuid4();
        var j1 = NewJob(def, JobMasterJobStatus.OnMaster);
        var j2 = NewJob(def, JobMasterJobStatus.Succeeded);
        await Fixture.MasterJobs.AddAsync(j1);
        await Fixture.MasterJobs.AddAsync(j2);
        var missing = JobMasterRandomUtil.NewGuid4();

        var existing = await Fixture.MasterJobs.QueryExistingIdsAsync(new[] { j1.Id, missing, j2.Id });

        Assert.Equal(new[] { j1.Id, j2.Id }.OrderBy(x => x), existing.OrderBy(x => x));
    }

    [Fact]
    public async Task QueryExistingIds_ShouldIgnore_OtherClusterIds()
    {
        // Same database and tables, another cluster: its rows must not count as existing here.
        var def = "defQueryExistingIdsOther-" + JobMasterRandomUtil.NewGuid4();
        var mine = NewJob(def, JobMasterJobStatus.OnMaster);
        await Fixture.MasterJobs.AddAsync(mine);

        var otherClusterId = Fixture.OtherClusterMasterJobs.ClusterConnConfig.ClusterId;
        var others = Clone(NewJob(def, JobMasterJobStatus.OnMaster), otherClusterId);
        await Fixture.OtherClusterMasterJobs.AddAsync(others);
        Assert.NotNull(await Fixture.OtherClusterMasterJobs.GetAsync(others.Id));

        var existing = await Fixture.MasterJobs.QueryExistingIdsAsync(new[] { mine.Id, others.Id });

        Assert.Equal(new[] { mine.Id }, existing);
    }

    [Fact]
    public async Task QueryExistingIds_EmptyList_ShouldReturnEmpty()
    {
        var existing = await Fixture.MasterJobs.QueryExistingIdsAsync(Array.Empty<Guid>());

        Assert.Empty(existing);
    }

    [Fact]
    public async Task BulkInsertIfNotExists_ShouldCopy_JobExecutions_ForNewlyInsertedJobs()
    {
        var def = "defBulkInsertExec-" + JobMasterRandomUtil.NewGuid4();
        var job = NewJob(def, JobMasterJobStatus.Succeeded);
        var now = DateTime.UtcNow;

        var execution1 = new JobExecution(Fixture.ClusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobId = job.Id,
            StartedAt = now.AddMinutes(-2),
            FinalizedAt = now.AddMinutes(-1),
            AgentConnectionId = Fixture.AgentConnectionId,
            AgentWorkerId = "worker-1",
            BucketId = "bucket-1",
            OutcomeMessage = "attempt 1 failed",
            Outcome = JobExecutionOutcomeStatus.Failed,
        };
        var execution2 = new JobExecution(Fixture.ClusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobId = job.Id,
            StartedAt = now.AddSeconds(-30),
            FinalizedAt = now,
            OutcomeMessage = "Job execution completed successfully.",
            Outcome = JobExecutionOutcomeStatus.Succeeded,
        };

        await Fixture.MasterJobs.BulkInsertIfNotExistsAsync(new[] { job }, new[] { execution1, execution2 });
        await SettleAsync();

        var fromDb = (await Fixture.MasterJobs.QueryJobExecutionsAsync(job.Id)).OrderBy(e => e.StartedAt).ToList();
        Assert.Equal(2, fromDb.Count);

        Assert.Equal(execution1.Id, fromDb[0].Id);
        Assert.Equal(execution1.AgentWorkerId, fromDb[0].AgentWorkerId);
        Assert.Equal(execution1.BucketId, fromDb[0].BucketId);
        Assert.Equal(execution1.OutcomeMessage, fromDb[0].OutcomeMessage);
        Assert.Equal(execution1.Outcome, fromDb[0].Outcome);

        Assert.Equal(execution2.Id, fromDb[1].Id);
        Assert.Equal(execution2.Outcome, fromDb[1].Outcome);
    }

    [Fact]
    public async Task BulkInsertIfNotExists_ShouldNotDuplicate_JobExecutions_ForExistingJobs()
    {
        var def = "defBulkInsertExecExisting-" + JobMasterRandomUtil.NewGuid4();
        var job = NewJob(def, JobMasterJobStatus.Succeeded);

        // Job already exists on this cluster, with no executions.
        await Fixture.MasterJobs.AddAsync(job);

        var fabricatedExecution = new JobExecution(Fixture.ClusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobId = job.Id,
            StartedAt = DateTime.UtcNow,
            FinalizedAt = DateTime.UtcNow,
            Outcome = JobExecutionOutcomeStatus.Succeeded,
        };

        // Same job id, already exists -- BulkInsertIfNotExistsAsync must skip it, and skip its execution too.
        var conflicting = Clone(job);
        await Fixture.MasterJobs.BulkInsertIfNotExistsAsync(new[] { conflicting }, new[] { fabricatedExecution });

        var fromDb = await Fixture.MasterJobs.QueryJobExecutionsAsync(job.Id);
        Assert.Empty(fromDb);
    }

    [Fact]
    public async Task QueryJobExecutionsForJobsAsync_ShouldReturnExecutions_AcrossMultipleJobs()
    {
        var def = "defQueryExecMulti-" + JobMasterRandomUtil.NewGuid4();
        var job1 = NewJob(def, JobMasterJobStatus.Succeeded);
        var job2 = NewJob(def, JobMasterJobStatus.Failed);
        var unrelatedJob = NewJob(def, JobMasterJobStatus.Succeeded);

        var exec1 = new JobExecution(Fixture.ClusterId) { Id = JobMasterRandomUtil.NewGuid4(), JobId = job1.Id, Outcome = JobExecutionOutcomeStatus.Succeeded };
        var exec2 = new JobExecution(Fixture.ClusterId) { Id = JobMasterRandomUtil.NewGuid4(), JobId = job2.Id, Outcome = JobExecutionOutcomeStatus.Failed };
        var execUnrelated = new JobExecution(Fixture.ClusterId) { Id = JobMasterRandomUtil.NewGuid4(), JobId = unrelatedJob.Id, Outcome = JobExecutionOutcomeStatus.Succeeded };

        await Fixture.MasterJobs.AddJobExecutionAsync(exec1);
        await Fixture.MasterJobs.AddJobExecutionAsync(exec2);
        await Fixture.MasterJobs.AddJobExecutionAsync(execUnrelated);
        await SettleAsync();

        var results = await Fixture.MasterJobs.QueryJobExecutionsForJobsAsync(new[] { job1.Id, job2.Id });

        Assert.Equal(2, results.Count);
        Assert.Contains(results, e => e.Id == exec1.Id);
        Assert.Contains(results, e => e.Id == exec2.Id);
        Assert.DoesNotContain(results, e => e.Id == execUnrelated.Id);
    }

    private static JobRawModel Clone(JobRawModel job, string? clusterId = null)
    {
        return new JobRawModel(clusterId ?? job.ClusterId)
        {
            Id = job.Id,
            JobDefinitionId = job.JobDefinitionId,
            TriggerSourceType = job.TriggerSourceType,
            BucketId = job.BucketId,
            AgentConnectionId = job.AgentConnectionId,
            AgentWorkerId = job.AgentWorkerId,
            Priority = job.Priority,
            ScheduledAt = job.ScheduledAt,
            NextPlanExecutionAt = job.NextPlanExecutionAt,
            MsgData = job.MsgData,
            Metadata = job.Metadata,
            Status = job.Status,
            NumberOfFailures = job.NumberOfFailures,
            Timeout = job.Timeout,
            MaxNumberOfRetries = job.MaxNumberOfRetries,
            CreatedAt = job.CreatedAt,
            SourceId = job.SourceId,
            PartitionLockId = job.PartitionLockId,
            PartitionLockExpiresAt = job.PartitionLockExpiresAt,
            ProcessDeadline = job.ProcessDeadline,
            ProcessStartedAt = job.ProcessStartedAt,
            FinalizedAt = job.FinalizedAt,
            WorkerLane = job.WorkerLane,
            Version = job.Version,
            HostId = job.HostId
        };
    }

    // Diagnostic, not a correctness assertion beyond "did it actually claim what we seeded" -- measures
    // AcquireAndFetchAsync's own round-trip latency in isolation (single caller, no repository-type
    // throttler contention, no AssignJobsToBucketsRunner cadence gate), so results are comparable across providers
    // by reading each one's own test output rather than via any shared assertion.
    [Theory(Skip = MeasureTestsSkipReason)]
    [InlineData(100)]
    [InlineData(1000)]
    [InlineData(5000)]
    public async Task Measure_AcquireAndFetchAsync_Latency(int jobCount)
    {
        var elapsedMs = await MeasureAcquireOnceAsync(jobCount);
        Output.WriteLine($"jobCount={jobCount} elapsedMs={elapsedMs:F1}");
    }

    // Repeated (see `iterations` below), not a single sample -- the first few samples include connection/JIT warmup (and,
    // observed for Postgres, a stale-planner-statistics cliff right after a large bulk insert), later
    // ones reflect steady-state cost. 1000 is the realistic TransferBatchSize default; 5000 shows how
    // the acquire cost scales beyond it. Each iteration seeds a fresh, uniquely-JobDefinitionId-scoped
    // pool of jobCount*poolMultiplier jobs (see MeasureAcquireOnceAsync) and only acquires jobCount of
    // them, so the underlying table/collection keeps growing across iterations -- this measures acquire
    // cost as accumulated data volume grows, not against a size held constant across iterations.
    [Theory(Skip = MeasureTestsSkipReason)]
    [InlineData(1000)]
    [InlineData(5000)]
    public async Task Measure_AcquireAndFetchAsync_Latency_Repeated(int jobCount)
    {
        const int iterations = 5;
        var samples = new List<double>(iterations);
        for (var i = 0; i < iterations; i++)
        {
            samples.Add(await MeasureAcquireOnceAsync(jobCount));
        }

        var sorted = samples.OrderBy(s => s).ToList();
        double Percentile(double p) => sorted[(int)Math.Clamp(Math.Ceiling(p * sorted.Count) - 1, 0, sorted.Count - 1)];

        Output.WriteLine($"{jobCount}-job acquire latency, {iterations} samples (ms): {string.Join(", ", samples.Select(s => s.ToString("F1")))}");
        Output.WriteLine($"min={sorted[0]:F1} p50={Percentile(0.50):F1} p90={Percentile(0.90):F1} p99={Percentile(0.99):F1} mean={samples.Average():F1} max={sorted[^1]:F1}");
    }

    // TODO: these Measure_* diagnostic/benchmark methods don't belong in a conformance test class --
    // move them (and MeasureAcquireOnceAsync/ReportLatencySamples) into their own dedicated
    // benchmark-style class, not run as part of the regular conformance suite. Skipped for now.
    private const string MeasureTestsSkipReason = "Diagnostic/benchmark, not a conformance test -- run manually. TODO: move to a dedicated class.";

    private async Task<double> MeasureAcquireOnceAsync(int jobCount)
    {
        var def = "acquire-timing-" + JobMasterRandomUtil.NewGuid4();
        var now = DateTime.UtcNow;

        // Pool is PoolMultiplier times larger than what's actually being claimed -- simulates a realistic
        // backlog where AcquireAndFetchAsync has to select N out of a much larger candidate set, not just
        // grab everything that happens to exist. CountLimit below stays at jobCount; only the seed size
        // and poll target scale with PoolMultiplier.
        const int poolMultiplier = 10;
        var poolSize = jobCount * poolMultiplier;

        var jobs = new List<JobRawModel>(poolSize);
        for (var i = 0; i < poolSize; i++)
        {
            jobs.Add(new JobRawModel(Fixture.ClusterId)
            {
                Id = JobMasterRandomUtil.NewGuid4(),
                JobDefinitionId = def,
                TriggerSourceType = JobMasterTriggerSourceType.Once,
                Priority = JobMasterPriority.Medium,
                ScheduledAt = now,
                NextPlanExecutionAt = now.AddTicks(i), // stable, distinct ordering
                Status = JobMasterJobStatus.OnMaster,
                Timeout = TimeSpan.FromSeconds(10),
                MaxNumberOfRetries = 0,
                MsgData = "{}",
                CreatedAt = now,
            });
        }

        // Seed in bounded partitions, each its own BulkInsertIfNotExistsAsync call/transaction, instead
        // of one call for the whole pool. SqlMasterJobsRepository.BulkInsertIfNotExistsAsync already
        // batches its round-trips internally, but wraps the ENTIRE input list in a single transaction --
        // for a 500,000-row pool that's one transaction spanning thousands of sequential round-trips,
        // pathologically slow on SQL (long-running-transaction lock/WAL pressure, blocks autovacuum).
        // 50 is a fixed literal here, deliberately not the repository type's own MaxBatchSize
        // (OperationThrottlerSettingsTemplateFactory.GetMasterMaxBatchSize) -- that's now
        // per-repository-type configurable, and this seed's partition size is an independent test
        // concern, not tied to whatever the production batch size ends up being for a given provider.
        // Partitions are inserted concurrently (bounded) -- each partition is an independent
        // insert-if-not-exists against disjoint, freshly-generated ids, so there's no cross-partition
        // ordering/consistency requirement forcing this to be sequential, and running them one at a time
        // was the actual bottleneck at this seed volume (thousands of round-trips, each paying full
        // network/connection latency with nothing else happening concurrently).
        const int seedPartitionSize = 50;
        const int seedMaxDegreeOfParallelism = 10;
        await Parallel.ForEachAsync(
            jobs.Partition(seedPartitionSize),
            new ParallelOptions { MaxDegreeOfParallelism = seedMaxDegreeOfParallelism },
            async (partition, _) => await Fixture.MasterJobs.BulkInsertIfNotExistsAsync(partition.ToList(), Array.Empty<JobExecution>()));

        var probeCriteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = poolSize };
        var acquireCriteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = jobCount };

        // Poll for the FULL pool (not just jobCount) via ProbeForAcquireAsync (read-only, same
        // isLocked:false WHERE-building and index selection as AcquireAndFetchAsync's own candidate
        // query) instead of a fixed SettleAsync() wait or Count() -- Count() builds its WHERE without the
        // lock filter, so it can hit a completely different (dynamic auto-)index than the one the real
        // acquire call below will use, making it an unreliable freshness proxy. This wait happens before
        // the stopwatch starts, so it doesn't pollute the measured acquire latency below.
        var deadline = DateTime.UtcNow.AddSeconds(120);
        while ((await Fixture.MasterJobs.ProbeForAcquireAsync(probeCriteria)).Count < poolSize)
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException($"Seeded {poolSize} jobs never became fully visible within 120s.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100));
        }

        var sw = Stopwatch.StartNew();
        var acquired = await Fixture.MasterJobs.AcquireAndFetchAsync(acquireCriteria, JobMasterRandomUtil.NewGuid4(), now.AddMinutes(30));
        sw.Stop();

        Assert.Equal(jobCount, acquired.Count);
        return sw.Elapsed.TotalMilliseconds;
    }

    // Diagnostic, not a correctness assertion -- measures the 3 core bulk-write paths' latency against a
    // 100K-row backlog. Step 1 (insert) is timed once as a whole partitioned/parallel batch; steps 2/3
    // are repeated on disjoint 50-row partitions so each sample reflects a similarly-sized, previously-
    // untouched slice of the pool rather than the same 50 rows updated over and over.
    [Fact(Skip = MeasureTestsSkipReason)]
    public async Task Measure_BulkOperations_Latency()
    {
        var def = "bulk-metrics-" + JobMasterRandomUtil.NewGuid4();
        const int totalRecords = 100_000;
        const int partitionSize = 50;
        const int sampleIterations = 5;
        var now = DateTime.UtcNow;

        var jobs = new List<JobRawModel>(totalRecords);
        for (var i = 0; i < totalRecords; i++)
        {
            jobs.Add(new JobRawModel(Fixture.ClusterId)
            {
                Id = JobMasterRandomUtil.NewGuid4(),
                JobDefinitionId = def,
                TriggerSourceType = JobMasterTriggerSourceType.Once,
                Priority = JobMasterPriority.Medium,
                ScheduledAt = now,
                NextPlanExecutionAt = now.AddTicks(i),
                Status = JobMasterJobStatus.OnMaster,
                Timeout = TimeSpan.FromSeconds(10),
                MaxNumberOfRetries = 0,
                MsgData = "{}",
                CreatedAt = now,
            });
        }

        // Step 1: bulk insert, partitioned by 50 and run with bounded concurrency -- same rationale as
        // MeasureAcquireOnceAsync's seeding above: a single sequential/one-giant-transaction insert at
        // this volume is the actual bottleneck on SQL providers, not the database itself (see
        // SqlMasterJobsRepository.BulkInsertIfNotExistsAsync's single-transaction-per-call behavior).
        var insertSw = Stopwatch.StartNew();
        await Parallel.ForEachAsync(
            jobs.Partition(partitionSize),
            new ParallelOptions { MaxDegreeOfParallelism = 10 },
            async (partition, _) => await Fixture.MasterJobs.BulkInsertIfNotExistsAsync(partition.ToList(), Array.Empty<JobExecution>()));
        insertSw.Stop();
        Output.WriteLine($"BulkInsertIfNotExistsAsync: {totalRecords} jobs via {totalRecords / partitionSize} partitions of {partitionSize}, {insertSw.Elapsed.TotalMilliseconds:F1}ms total");

        var poolCriteria = new JobQueryCriteria { JobDefinitionId = def, Status = JobMasterJobStatus.OnMaster, CountLimit = totalRecords };
        var deadline = DateTime.UtcNow.AddSeconds(120);
        while ((await Fixture.MasterJobs.ProbeForAcquireAsync(poolCriteria)).Count < totalRecords)
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException($"Seeded {totalRecords} jobs never became fully visible within 120s.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100));
        }

        // Fetch a disjoint working set once, up front, so the timed calls below only pay for the
        // bulk-update round trip itself -- 2*sampleIterations*partitionSize rows, request-based
        // partitions first, then list-based ones, all disjoint so no sample updates rows a previous
        // sample already touched.
        var workingSetSize = sampleIterations * partitionSize * 2;
        var workingSet = await Fixture.MasterJobs.QueryAsync(new JobQueryCriteria
        {
            JobDefinitionId = def,
            Status = JobMasterJobStatus.OnMaster,
            CountLimit = workingSetSize,
        });
        Assert.Equal(workingSetSize, workingSet.Count);

        // Step 2: BulkUpdateAsync(request) -- set-based, no CAS/version needed, only the target ids
        // matter.
        var requestSamples = new List<double>(sampleIterations);
        for (var i = 0; i < sampleIterations; i++)
        {
            var idsPartition = workingSet.Skip(i * partitionSize).Take(partitionSize).Select(j => j.Id).ToList();
            var request = BulkJobUpdateRequest.For(idsPartition, BulkJobUpdateProperty.For(j => j.Priority, JobMasterPriority.High));

            var sw = Stopwatch.StartNew();
            await Fixture.MasterJobs.BulkUpdateAsync(request);
            sw.Stop();
            requestSamples.Add(sw.Elapsed.TotalMilliseconds);
        }

        ReportLatencySamples($"BulkUpdateAsync(request), partitions of {partitionSize}", requestSamples);

        // Step 3: BulkUpdateAsync(list) -- per-row CAS, needs each model's current Version (already
        // populated on the workingSet instances fetched above, not re-fetched here) so every row's
        // optimistic-concurrency check succeeds.
        var listSamples = new List<double>(sampleIterations);
        for (var i = 0; i < sampleIterations; i++)
        {
            var offset = sampleIterations * partitionSize + i * partitionSize;
            var modelsPartition = workingSet.Skip(offset).Take(partitionSize).ToList();
            foreach (var model in modelsPartition)
            {
                model.WorkerLane = "BULK_METRICS_LANE";
            }

            var sw = Stopwatch.StartNew();
            var updated = await Fixture.MasterJobs.BulkUpdateAsync(modelsPartition);
            sw.Stop();
            Assert.Equal(partitionSize, updated.Count);
            listSamples.Add(sw.Elapsed.TotalMilliseconds);
        }

        ReportLatencySamples($"BulkUpdateAsync(list), partitions of {partitionSize}", listSamples);
    }

    private void ReportLatencySamples(string label, IReadOnlyList<double> samples)
    {
        var sorted = samples.OrderBy(s => s).ToList();
        double Percentile(double p) => sorted[(int)Math.Clamp(Math.Ceiling(p * sorted.Count) - 1, 0, sorted.Count - 1)];

        Output.WriteLine($"{label}, {samples.Count} samples (ms): {string.Join(", ", samples.Select(s => s.ToString("F1")))}");
        Output.WriteLine($"min={sorted[0]:F1} p50={Percentile(0.50):F1} p90={Percentile(0.90):F1} p99={Percentile(0.99):F1} mean={samples.Average():F1} max={sorted[^1]:F1}");
    }
}
