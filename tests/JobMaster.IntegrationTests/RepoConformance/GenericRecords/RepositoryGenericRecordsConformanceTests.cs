using JobMaster.Sdk.Utils;
using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Utils;
using Xunit;
using JobMaster.Engine.Models;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;

namespace JobMaster.IntegrationTests.RepoConformance.GenericRecords;

public abstract class RepositoryGenericRecordsConformanceTests<TFixture>
    where TFixture : RepositoryFixtureBase
{
    protected TFixture Fixture { get; }

    protected RepositoryGenericRecordsConformanceTests(TFixture fixture)
    {
        Fixture = fixture;
    }

    [Fact]
    public async Task InsertAndGet_ShouldRoundTrip_AllSupportedValueTypes()
    {
        var groupId = "GenericRecordTestGroup";
        var entryId = "entry-" + JobMasterRandomUtil.NewGuid4().ToString("N");

        var now = DateTime.UtcNow;
        var expiresAt = now.AddHours(1);

        var record = NewEntry(groupId, entryId);
        record.CreatedAt = now;
        record.ExpiresAt = expiresAt;

        record.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["s"] = "alpha",
            ["n"] = 10L,
            ["d"] = 12.34m,
            ["b"] = true,
            ["dt"] = new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc),
            ["g"] = Guid.Parse("11111111-1111-1111-1111-111111111111"),
            ["null"] = null,
        };

        await Fixture.MasterGenericRecords.InsertAsync(record);

        var fromDb = await Fixture.MasterGenericRecords.GetAsync(groupId, entryId, includeExpired: true);
        Assert.NotNull(fromDb);

        AssertEntryEquivalent(record, fromDb!);
    }

    [Fact]
    public async Task Upsert_ShouldRoundTrip_ClusterConfigurationRetrySettings()
    {
        // Stored at startup for the API / dashboard: the delays list must survive each provider's value storage.
        // Own entry id, so the fixture's real cluster configuration isn't overwritten.
        var model = new ClusterConfigurationModel(Fixture.ClusterId)
        {
            RetryDelays = new List<TimeSpan> { TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(5), TimeSpan.FromHours(1) },
            RetryInterceptor = "MyApp.Billing.BillingRetryInterceptor",
        };
        var entryId = "retry-settings-" + JobMasterRandomUtil.NewGuid4().ToString("N");
        var entry = GenericRecordEntries.Create(Fixture.ClusterId, MasterGenericRecordGroupIds.ClusterConfiguration, entryId, model);

        await Fixture.MasterGenericRecords.UpsertAsync(entry);

        var fromDb = await Fixture.MasterGenericRecords.GetAsync(MasterGenericRecordGroupIds.ClusterConfiguration, entryId);
        Assert.NotNull(fromDb);
        var restored = fromDb!.ToObject<ClusterConfigurationModel>();
        Assert.Equal(model.RetryDelays, restored.RetryDelays);
        Assert.Equal(model.RetryInterceptor, restored.RetryInterceptor);
    }

    [Fact]
    public async Task Update_ShouldPersist_Values_And_HeaderFields()
    {
        var groupId = "GenericRecordTestGroup";
        var entryId = "entry-" + JobMasterRandomUtil.NewGuid4().ToString("N");

        var record = NewEntry(groupId, entryId);
        record.CreatedAt = DateTime.UtcNow.AddMinutes(-5);
        record.ExpiresAt = DateTime.UtcNow.AddHours(1);
        record.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["k"] = "v1",
            ["n"] = 1L,
        };

        await Fixture.MasterGenericRecords.InsertAsync(record);

        record.ExpiresAt = DateTime.UtcNow.AddHours(2);
        record.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["k"] = "v2",
            ["n"] = 2L,
            ["dt"] = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc)
        };

        await Fixture.MasterGenericRecords.UpsertAsync(record);

        var fromDb = await Fixture.MasterGenericRecords.GetAsync(groupId, entryId, includeExpired: true);
        Assert.NotNull(fromDb);

        AssertEntryEquivalent(record, fromDb!);
    }

    [Fact]
    public async Task Insert_WhenTheEntryExists_ThrowsWhatTheClassifierReportsAsDuplicate_AndKeepsIt()
    {
        var groupId = "GenericRecordTestGroup";
        var entryId = "entry-" + JobMasterRandomUtil.NewGuid4().ToString("N");

        // Expired, but not deleted yet: still a duplicate.
        var first = NewEntry(groupId, entryId);
        first.ExpiresAt = DateTime.UtcNow.AddMinutes(-1);
        first.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["k"] = "first" };
        await Fixture.MasterGenericRecords.InsertAsync(first);

        var second = NewEntry(groupId, entryId);
        second.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["k"] = "second" };

        // What the services rely on: the cluster's classifier reports it as a duplicate, whatever the provider throws.
        var classifier = JobMasterClusterAwareComponentFactories.GetFactory(Fixture.ClusterId)
            .GetComponent<IClusterStorageExceptionClassifier>();
        var asyncError = await Record.ExceptionAsync(() => Fixture.MasterGenericRecords.InsertAsync(second));
        var syncError = Record.Exception(() => Fixture.MasterGenericRecords.Insert(second));
        Assert.Equal(StorageErrorKind.DuplicateKey, classifier.Classify(asyncError!));
        Assert.Equal(StorageErrorKind.DuplicateKey, classifier.Classify(syncError!));

        var fromDb = await Fixture.MasterGenericRecords.GetAsync(groupId, entryId, includeExpired: true);
        Assert.NotNull(fromDb);
        Assert.Equal("first", fromDb!.Values["k"]);
    }

    [Fact]
    public async Task Upsert_ShouldInsertThenUpdate()
    {
        var groupId = "GenericRecordTestGroup";
        var entryId = "entry-" + JobMasterRandomUtil.NewGuid4().ToString("N");

        var record = NewEntry(groupId, entryId);
        record.CreatedAt = DateTime.UtcNow.AddMinutes(-2);
        record.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["k"] = "v1",
        };

        await Fixture.MasterGenericRecords.UpsertAsync(record);

        record.Values["k"] = "v2";
        record.ExpiresAt = DateTime.UtcNow.AddMinutes(5);

        await Fixture.MasterGenericRecords.UpsertAsync(record);

        var fromDb = await Fixture.MasterGenericRecords.GetAsync(groupId, entryId, includeExpired: true);
        Assert.NotNull(fromDb);
        AssertEntryEquivalent(record, fromDb!);
    }

    [Fact]
    public async Task Delete_ShouldRemove_Entry_And_Values()
    {
        var groupId = "GenericRecordTestGroup";
        var entryId = "entry-" + JobMasterRandomUtil.NewGuid4().ToString("N");

        var record = NewEntry(groupId, entryId);
        record.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["k"] = "v",
        };

        await Fixture.MasterGenericRecords.InsertAsync(record);

        await Fixture.MasterGenericRecords.DeleteAsync(groupId, entryId);

        var fromDb = await Fixture.MasterGenericRecords.GetAsync(groupId, entryId, includeExpired: true);
        Assert.Null(fromDb);
    }

    [Fact]
    public async Task Query_ShouldSupport_AllCriteriaFields()
    {
        var groupId = "GR_Criteria_" + JobMasterRandomUtil.NewGuid4().ToString("N");

        var baseTime = DateTime.UtcNow.AddHours(-1);

        var e1 = NewEntry(groupId, "e1_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        e1.CreatedAt = baseTime.AddMinutes(1);
        e1.ExpiresAt = baseTime.AddHours(10);
        e1.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["s"] = "alpha",
            ["n"] = 10L,
        };

        var e2 = NewEntry(groupId, "e2_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        e2.CreatedAt = baseTime.AddMinutes(2);
        e2.ExpiresAt = baseTime.AddMinutes(-10); // expired
        e2.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["s"] = "alphabet",
            ["n"] = 20L,
        };

        var e3 = NewEntry(groupId, "e3_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        e3.CreatedAt = baseTime.AddMinutes(3);
        e3.ExpiresAt = null;
        e3.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["s"] = "beta",
            ["n"] = 30L,
        };

        await Fixture.MasterGenericRecords.InsertAsync(e1);
        await Fixture.MasterGenericRecords.InsertAsync(e2);
        await Fixture.MasterGenericRecords.InsertAsync(e3);

        // includeExpired=false should exclude expired
        var q1 = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria
        {
            IncludeExpired = false,
            OrderBy = GenericRecordQueryOrderByTypeId.CreatedAtAsc
        });
        Assert.DoesNotContain(q1, x => x.EntryId == e2.EntryId);

        // includeExpired=true should include expired
        var q2 = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria
        {
            IncludeExpired = true,
            OrderBy = GenericRecordQueryOrderByTypeId.CreatedAtAsc
        });
        Assert.Contains(q2, x => x.EntryId == e2.EntryId);

        // EntryIds filter
        var q4 = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria
        {
            EntryIds = new List<string> { e1.EntryId },
            IncludeExpired = true
        });
        Assert.Single(q4);
        Assert.Equal(e1.EntryId, q4[0].EntryId);

        // CreatedAt range (add small buffer for SQL Server datetime rounding)
        var q5 = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria
        {
            CreatedAtFrom = baseTime.AddMinutes(2).AddMilliseconds(-10),
            CreatedAtTo = baseTime.AddMinutes(3).AddSeconds(1).AddMilliseconds(10),
            IncludeExpired = true
        });
        Assert.Contains(q5, x => x.EntryId == e2.EntryId);
        Assert.Contains(q5, x => x.EntryId == e3.EntryId);
        Assert.DoesNotContain(q5, x => x.EntryId == e1.EntryId);

        // ExpiresAt range (only those with ExpiresAt not null)
        var q6 = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria
        {
            ExpiresAtFrom = baseTime.AddHours(9),
            ExpiresAtTo = baseTime.AddHours(11),
            IncludeExpired = true
        });
        Assert.Contains(q6, x => x.EntryId == e1.EntryId);
        Assert.DoesNotContain(q6, x => x.EntryId == e2.EntryId);
        Assert.DoesNotContain(q6, x => x.EntryId == e3.EntryId);

        // Paging + order
        var ordered = (await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria
        {
            IncludeExpired = true,
            OrderBy = GenericRecordQueryOrderByTypeId.CreatedAtAsc
        })).Select(x => x.EntryId).ToList();

        var paged = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria
        {
            IncludeExpired = true,
            OrderBy = GenericRecordQueryOrderByTypeId.CreatedAtAsc,
            Limit = 1,
            Offset = 1
        });

        Assert.Single(paged);
        Assert.Equal(ordered.Skip(1).First(), paged[0].EntryId);
    }

    [Fact]
    public async Task Query_ShouldSupport_MetadataFilters_AllOperations_And_Types()
    {
        var groupId = "GR_Meta_" + JobMasterRandomUtil.NewGuid4().ToString("N");

        var t0 = new DateTime(2025, 01, 01, 0, 0, 0, DateTimeKind.Utc);

        var g1 = Guid.Parse("11111111-1111-1111-1111-111111111111");
        var g2 = Guid.Parse("22222222-2222-2222-2222-222222222222");
        var g3 = Guid.Parse("33333333-3333-3333-3333-333333333333");

        var a = NewEntry(groupId, "a_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        a.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["s"] = "alpha",
            ["n"] = 10L,
            ["dt"] = t0,
            ["g"] = g1,
            ["dec"] = 10.5m,
        };

        var b = NewEntry(groupId, "b_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        b.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["s"] = "alphabet",
            ["n"] = 20L,
            ["dt"] = t0.AddDays(1),
            ["g"] = g2,
            ["dec"] = 20.5m,
        };

        var c = NewEntry(groupId, "c_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        c.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["s"] = "beta",
            ["n"] = 30L,
            ["dt"] = t0.AddDays(2),
            ["g"] = g3,
            ["dec"] = 30.5m,
        };

        await Fixture.MasterGenericRecords.InsertAsync(a);
        await Fixture.MasterGenericRecords.InsertAsync(b);
        await Fixture.MasterGenericRecords.InsertAsync(c);

        // String operations
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.Eq, Value = "alpha" }, a.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.Neq, Value = "alpha" }, b.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.In, Values = new object?[] { "alpha", "beta" } }, a.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.Contains, Value = "lph" }, a.EntryId, b.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.StartsWith, Value = "alph" }, a.EntryId, b.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "s", Operation = GenericFilterOperation.EndsWith, Value = "bet" }, b.EntryId);

        // Numeric operations
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Eq, Value = 20 }, b.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Neq, Value = 20 }, a.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.In, Values = new object?[] { 10, 30 } }, a.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Gt, Value = 10 }, b.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Gte, Value = 20 }, b.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Lt, Value = 30 }, a.EntryId, b.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "n", Operation = GenericFilterOperation.Lte, Value = 20 }, a.EntryId, b.EntryId);

        // DateTime operations
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Eq, Value = t0.AddDays(1) }, b.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Neq, Value = t0.AddDays(1) }, a.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.In, Values = new object?[] { t0, t0.AddDays(2) } }, a.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Gt, Value = t0 }, b.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Gte, Value = t0.AddDays(2) }, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Lt, Value = t0.AddDays(2) }, a.EntryId, b.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dt", Operation = GenericFilterOperation.Lte, Value = t0.AddDays(1) }, a.EntryId, b.EntryId);

        // Guid operations
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "g", Operation = GenericFilterOperation.Eq, Value = g1 }, a.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "g", Operation = GenericFilterOperation.Neq, Value = g1 }, b.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "g", Operation = GenericFilterOperation.In, Values = new object?[] { g1, g3 } }, a.EntryId, c.EntryId);

        // Decimal operations
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Eq, Value = 20.5m }, b.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Neq, Value = 20.5m }, a.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.In, Values = new object?[] { 10.5m, 30.5m } }, a.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Gt, Value = 10.5m }, b.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Gte, Value = 20.5m }, b.EntryId, c.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Lt, Value = 30.5m }, a.EntryId, b.EntryId);
        await AssertGenericFilter(groupId, new GenericRecordValueFilter { Key = "dec", Operation = GenericFilterOperation.Lte, Value = 20.5m }, a.EntryId, b.EntryId);
    }

    [Fact]
    public async Task Query_Neq_ShouldInclude_RecordsWithoutTheKey()
    {
        // Regression test: Neq must return records that don't have the filtered key at all,
        // not just records that have the key set to a different value. The bug was that the
        // old EXISTS clause required the key row to exist, so key-less records were silently
        // excluded and the filter returned zero rows.
        var groupId = "GR_Neq_MissingKey_" + JobMasterRandomUtil.NewGuid4().ToString("N");

        // has "type" = 1
        var withType1 = NewEntry(groupId, "withType1_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        withType1.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["type"] = 1L };

        // has "type" = 2  (the value we filter out)
        var withType2 = NewEntry(groupId, "withType2_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        withType2.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["type"] = 2L };

        // has no "type" key at all — must be included by Neq
        var withoutType = NewEntry(groupId, "withoutType_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        withoutType.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["other"] = "x" };

        await Fixture.MasterGenericRecords.InsertAsync(withType1);
        await Fixture.MasterGenericRecords.InsertAsync(withType2);
        await Fixture.MasterGenericRecords.InsertAsync(withoutType);

        // Neq 2: should return withType1 (type=1) and withoutType (no type key), NOT withType2
        await AssertGenericFilter(
            groupId,
            new GenericRecordValueFilter { Key = "type", Operation = GenericFilterOperation.Neq, Value = 2L },
            withType1.EntryId, withoutType.EntryId);
    }

    [Fact]
    public async Task BulkInsert_ShouldInsertMultipleRecords()
    {
        var groupId = "GenericRecordTestGroup_Bulk";
        var baseTime = DateTime.UtcNow.AddHours(-10);

        var entries = new List<GenericRecordEntry>();

        for (var i = 0; i < 5; i++)
        {
            var e = NewEntry(groupId, $"e{i}-" + JobMasterRandomUtil.NewGuid4().ToString("N"));
            e.CreatedAt = baseTime.AddMinutes(i);
            e.ExpiresAt = baseTime.AddHours(5);
            e.Values = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["i"] = (long)i
            };
            entries.Add(e);
        }

        await Fixture.MasterGenericRecords.BulkInsertAsync(entries);

        var remaining = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria { IncludeExpired = true });
        Assert.True(remaining.Count >= 5);
    }

    [Fact]
    public async Task DeleteExpiredAsync_ShouldDelete_OnlyExpiredRecords()
    {
        var groupId = "GR_DelExp_" + JobMasterRandomUtil.NewGuid4().ToString("N");
        var now = DateTime.UtcNow;

        var expired1 = NewEntry(groupId, "expired1_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        expired1.ExpiresAt = now.AddMinutes(-10);
        expired1.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["status"] = "expired" };

        var expired2 = NewEntry(groupId, "expired2_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        expired2.ExpiresAt = now.AddMinutes(-5);
        expired2.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["status"] = "expired" };

        var notExpired = NewEntry(groupId, "notExpired_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        notExpired.ExpiresAt = now.AddHours(1);
        notExpired.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["status"] = "active" };

        var noExpiry = NewEntry(groupId, "noExpiry_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        noExpiry.ExpiresAt = null;
        noExpiry.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["status"] = "permanent" };

        await Fixture.MasterGenericRecords.InsertAsync(expired1);
        await Fixture.MasterGenericRecords.InsertAsync(expired2);
        await Fixture.MasterGenericRecords.InsertAsync(notExpired);
        await Fixture.MasterGenericRecords.InsertAsync(noExpiry);

        var deleted = await Fixture.MasterGenericRecords.DeleteExpiredAsync(now, limit: 100);
        Assert.True(deleted >= 2, $"Expected at least 2 deleted, got {deleted}");

        var remaining = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria { IncludeExpired = true });
        Assert.DoesNotContain(remaining, r => r.EntryId == expired1.EntryId);
        Assert.DoesNotContain(remaining, r => r.EntryId == expired2.EntryId);
        Assert.Contains(remaining, r => r.EntryId == notExpired.EntryId);
        Assert.Contains(remaining, r => r.EntryId == noExpiry.EntryId);
    }

    [Fact]
    public async Task DeleteExpiredAsync_ShouldRespect_Limit()
    {
        var groupId = "GR_DelExpLim_" + JobMasterRandomUtil.NewGuid4().ToString("N");
        var now = DateTime.UtcNow;

        for (var i = 0; i < 10; i++)
        {
            var e = NewEntry(groupId, $"expired{i}_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
            e.ExpiresAt = now.AddMinutes(-i - 1);
            e.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["i"] = (long)i };
            await Fixture.MasterGenericRecords.InsertAsync(e);
        }

        var deleted = await Fixture.MasterGenericRecords.DeleteExpiredAsync(now, limit: 3);
        Assert.True(deleted <= 3, $"Expected at most 3 deleted, got {deleted}");
        Assert.True(deleted >= 1, $"Expected at least 1 deleted, got {deleted}");

        var remaining = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria { IncludeExpired = true });
        Assert.True(remaining.Count >= 7, $"Expected at least 7 remaining, got {remaining.Count}");
    }

    [Fact]
    public async Task DeleteByCreatedAtAsync_ShouldDelete_OnlyRecordsOlderThanCutoff()
    {
        var groupId = "GR_DelByCreated_" + JobMasterRandomUtil.NewGuid4().ToString("N");
        var baseTime = DateTime.UtcNow.AddHours(-10);
        var cutoff = baseTime.AddMinutes(5);

        var old1 = NewEntry(groupId, "old1_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        old1.CreatedAt = baseTime.AddMinutes(1);
        old1.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["age"] = "old" };

        var old2 = NewEntry(groupId, "old2_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        old2.CreatedAt = baseTime.AddMinutes(3);
        old2.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["age"] = "old" };

        var recent1 = NewEntry(groupId, "recent1_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        recent1.CreatedAt = baseTime.AddMinutes(10);
        recent1.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["age"] = "recent" };

        var recent2 = NewEntry(groupId, "recent2_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
        recent2.CreatedAt = baseTime.AddMinutes(20);
        recent2.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["age"] = "recent" };

        await Fixture.MasterGenericRecords.InsertAsync(old1);
        await Fixture.MasterGenericRecords.InsertAsync(old2);
        await Fixture.MasterGenericRecords.InsertAsync(recent1);
        await Fixture.MasterGenericRecords.InsertAsync(recent2);

        var deleted = await Fixture.MasterGenericRecords.DeleteByCreatedAtAsync(groupId, cutoff, limit: 100);
        Assert.True(deleted >= 2, $"Expected at least 2 deleted, got {deleted}");

        var remaining = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria { IncludeExpired = true });
        Assert.DoesNotContain(remaining, r => r.EntryId == old1.EntryId);
        Assert.DoesNotContain(remaining, r => r.EntryId == old2.EntryId);
        Assert.Contains(remaining, r => r.EntryId == recent1.EntryId);
        Assert.Contains(remaining, r => r.EntryId == recent2.EntryId);
    }

    [Fact]
    public async Task DeleteByCreatedAtAsync_ShouldRespect_Limit()
    {
        var groupId = "GR_DelCreatedLim_" + JobMasterRandomUtil.NewGuid4().ToString("N");
        var baseTime = DateTime.UtcNow.AddHours(-10);
        var cutoff = baseTime.AddMinutes(50);

        for (var i = 0; i < 10; i++)
        {
            var e = NewEntry(groupId, $"old{i}_" + JobMasterRandomUtil.NewGuid4().ToString("N"));
            e.CreatedAt = baseTime.AddMinutes(i);
            e.Values = new Dictionary<string, object?>(StringComparer.Ordinal) { ["i"] = (long)i };
            await Fixture.MasterGenericRecords.InsertAsync(e);
            await Task.Delay(250);
        }

        var deleted = await Fixture.MasterGenericRecords.DeleteByCreatedAtAsync(groupId, cutoff, limit: 4);
        Assert.True(deleted <= 4, $"Expected at most 4 deleted, got {deleted}");
        Assert.True(deleted >= 1, $"Expected at least 1 deleted, got {deleted}");

        var remaining = await Fixture.MasterGenericRecords.QueryAsync(groupId, new GenericRecordQueryCriteria { IncludeExpired = true });
        Assert.True(remaining.Count >= 6, $"Expected at least 6 remaining, got {remaining.Count}");
    }

    internal async Task AssertGenericFilter(string groupId, GenericRecordValueFilter filter, params string[] expectedEntryIds)
    {
        var criteria = new GenericRecordQueryCriteria
        {
            IncludeExpired = true,
            Filters = new List<GenericRecordValueFilter> { filter },
            Limit = 100,
            Offset = 0,
            OrderBy = GenericRecordQueryOrderByTypeId.CreatedAtAsc
        };

        var queried = await Fixture.MasterGenericRecords.QueryAsync(groupId, criteria);
        var ids = queried.Select(x => x.EntryId).OrderBy(x => x).ToList();
        var expected = expectedEntryIds.OrderBy(x => x).ToList();

        Assert.Equal(expected, ids);
    }

    internal GenericRecordEntry NewEntry(string groupId, string entryId)
    {
        return GenericRecordEntries.FromWritableMetadata(
            Fixture.ClusterId,
            groupId,
            entryId,
            new Metadata(new Dictionary<string, object?>()),
            expiresAt: null);
    }

    private static void AssertEntryEquivalent(GenericRecordEntry expected, GenericRecordEntry actual)
    {
        Assert.Equal(expected.ClusterId, actual.ClusterId);
        Assert.Equal(expected.GroupId, actual.GroupId);
        Assert.Equal(expected.EntryId, actual.EntryId);
        Assert.Equal(expected.RecordUniqueId, actual.RecordUniqueId);

        AssertDateTimeEquivalent(ToUtc(expected.CreatedAt), ToUtc(actual.CreatedAt));
        AssertDateTimeEquivalent(ToUtcN(expected.ExpiresAt), ToUtcN(actual.ExpiresAt));

        Assert.Equal(expected.Values.Count, actual.Values.Count);

        foreach (var kv in expected.Values)
        {
            Assert.True(actual.Values.ContainsKey(kv.Key));
            AssertValueEquivalent(kv.Value, actual.Values[kv.Key]);
        }
    }

    private static void AssertValueEquivalent(object? expected, object? actual)
    {
        if (expected is null && actual is null)
        {
            return;
        }

        Assert.True(expected is not null && actual is not null);

        if (expected is DateTime edt)
        {
            Assert.True(actual is DateTime);
            AssertDateTimeEquivalent(ToUtc(edt), ToUtc((DateTime)actual));
            return;
        }

        if (expected is Guid eg)
        {
            Assert.True(actual is Guid);
            Assert.Equal(eg, (Guid)actual);
            return;
        }

        if (expected is long el)
        {
            if (actual is int ai)
            {
                Assert.Equal(el, (long)ai);
                return;
            }
            Assert.True(actual is long);
            Assert.Equal(el, (long)actual);
            return;
        }

        if (expected is decimal ed)
        {
            Assert.True(actual is decimal);
            Assert.Equal(ed, (decimal)actual);
            return;
        }

        Assert.Equal(expected, actual);
    }

    private static DateTime ToUtc(DateTime dt) => DateTime.SpecifyKind(dt, DateTimeKind.Utc);
    private static DateTime? ToUtcN(DateTime? dt) => dt.HasValue ? DateTime.SpecifyKind(dt.Value, DateTimeKind.Utc) : null;

    private static void AssertDateTimeEquivalent(DateTime expectedUtc, DateTime actualUtc)
    {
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
}
