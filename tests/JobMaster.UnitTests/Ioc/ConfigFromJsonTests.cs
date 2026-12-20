using System.Text;
using FluentAssertions;
using JobMaster.Configuration;
using JobMaster.Engine.Ioc.Setup;
using JobMaster.SqlBase;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.UnitTests.Ioc;

public class ConfigFromJsonTests
{
    // ── helpers ──────────────────────────────────────────────────────────────

    private static ClusterConfigBuilder Builder() =>
        new(null, new ServiceCollection());

    // ── cluster-level fields ─────────────────────────────────────────────────

    [Fact]
    public void ConfigFromJson_String_MapsClusterFields()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "Default": true,
            "Mode": "Migrating",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "TransientThreshold": "00:01:00",
            "DefaultJobTimeout": "00:05:00",
            "DefaultMaxRetryCount": 5,
            "MaxMessageByteSize": 65536,
            "IanaTimeZoneId": "America/New_York"
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);
        var d = b.clusterDefinition;

        d.ClusterId.Should().Be("Cluster-1");
        d.IsDefault.Should().BeTrue();
        d.ClusterMode.Should().Be(ClusterMode.Migrating);
        d.RepoType.Should().Be("Postgres");
        d.ConnString.Should().Be("Host=localhost;");
        d.TransientThreshold.Should().Be(TimeSpan.FromMinutes(1));
        d.DefaultJobTimeout.Should().Be(TimeSpan.FromMinutes(5));
        d.DefaultMaxRetryCount.Should().Be(5);
        d.MaxMessageByteSize.Should().Be(65536);
        d.IanaTimeZoneId.Should().Be("America/New_York");
        d.IsStandalone.Should().BeFalse();
    }

    [Fact]
    public void ConfigFromJson_String_MapsDataRetentionTtl()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "DataRetentionTtl": "30.00:00:00"
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.DataRetentionTtl.Should().Be(TimeSpan.FromDays(30));
    }

    [Fact]
    public void ConfigFromJson_String_WhenDataRetentionTtlAbsent_LeavesItUnset()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;"
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.DataRetentionTtl.Should().BeNull();
    }

    [Theory]
    [InlineData("00:00:00")]
    [InlineData("-1.00:00:00")]
    public void ConfigFromJson_String_WhenDataRetentionTtlZeroOrNegative_SetsTimeSpanZero(string ttlValue)
    {
        var json = $$"""
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "DataRetentionTtl": "{{ttlValue}}"
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.DataRetentionTtl.Should().Be(TimeSpan.Zero);
    }

    [Fact]
    public void ConfigFromJson_String_WhenDataRetentionTtlBelowMinimum_Throws()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "DataRetentionTtl": "00:01:00"
        }
        """;

        var b = Builder();
        b.Invoking(x => x.ConfigFromJson(json))
            .Should().Throw<ArgumentException>();
    }

    [Fact]
    public void RetainDataForever_SetsTimeSpanZero()
    {
        var b = Builder();
        b.RetainDataForever();

        b.clusterDefinition.DataRetentionTtl.Should().Be(TimeSpan.Zero);
    }

    [Fact]
    public void DataRetentionTtl_WhenPositiveAndBelowMinimum_Throws()
    {
        var b = Builder();
        b.Invoking(x => x.DataRetentionTtl(TimeSpan.FromMinutes(1)))
            .Should().Throw<ArgumentException>();
    }

    [Fact]
    public void DataRetentionTtl_WhenNegative_SetsTimeSpanZero()
    {
        var b = Builder();
        b.DataRetentionTtl(TimeSpan.FromHours(-1));

        b.clusterDefinition.DataRetentionTtl.Should().Be(TimeSpan.Zero);
    }

    [Fact]
    public void ConfigFromJson_String_WhenDefaultFalse_DoesNotSetDefault()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "Default": false
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.IsDefault.Should().BeFalse();
    }

    // ── agent connections ────────────────────────────────────────────────────

    [Fact]
    public void ConfigFromJson_RepoTypesInAnyCasing_UseTheBuiltInCasing()
    {
        // Matched ignoring case (ConnectionOptions included, so the binder lookup is exercised too); stored with the
        // built-in casing, hybrid id included.
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "postgres",
            "ConnectionString": "Host=localhost;",
            "ConnectionOptions": { "TablePrefix": "Custom_" },
            "AgentConnections": [
                { "Name": "Nats-1", "RepoType": "NATSJETSTREAM", "ConnectionString": "nats://localhost" },
                {
                    "Name": "Hybrid-1",
                    "Transport": { "RepoType": "natsjetstream", "ConnectionString": "nats://localhost" },
                    "Execution": { "RepoType": "ravendb", "ConnectionString": "Urls=http://localhost:8080;Database=Db" }
                }
            ]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);
        var d = b.clusterDefinition;

        d.RepoType.Should().Be("Postgres");
        d.AgentConnections[0].AgentRepoType.Should().Be("NatsJetStream");
        d.AgentConnections[1].AgentRepoType.Should().Be("hybrid:NatsJetStream&&RavenDB");
    }

    [Theory]
    [InlineData("""{ "Name": "Nats-1", "RepositoryType": "NatsJetStream", "ConnectionString": "nats://localhost" }""")]
    [InlineData("""{ "Name": "Nats-1", "Transport": { "RepositoryType": "NatsJetStream" }, "Execution": { "RepoType": "RavenDB" } }""")]
    [InlineData("""{ "Name": "Nats-1", "Transport": { "RepoType": "NatsJetStream" }, "Execution": { "RepositoryType": "RavenDB" } }""")]
    public void ConfigFromJson_String_WhenAgentUsesRepositoryType_ThrowsRenamedMessage(string agentJson)
    {
        var json = $$"""
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "AgentConnections": [ {{agentJson}} ]
        }
        """;

        var act = () => Builder().ConfigFromJson(json);

        act.Should().Throw<ArgumentException>().WithMessage("*'Nats-1'*'RepositoryType'*renamed to 'RepoType'*");
    }

    [Fact]
    public void ConfigFromJson_String_MapsAgentConnections()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "AgentConnections": [
                { "Name": "Nats-1",    "RepoType": "NatsJetStream", "ConnectionString": "nats://localhost" },
                { "Name": "Pg-Agent-1","RepoType": "Postgres",      "ConnectionString": "Host=agent;" }
            ]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);
        var agents = b.clusterDefinition.AgentConnections;

        agents.Should().HaveCount(2);

        agents[0].AgentConnectionName.Should().Be("Nats-1");
        agents[0].AgentRepoType.Should().Be("NatsJetStream");
        agents[0].AgentConnString.Should().Be("nats://localhost");

        agents[1].AgentConnectionName.Should().Be("Pg-Agent-1");
        agents[1].AgentRepoType.Should().Be("Postgres");
        agents[1].AgentConnString.Should().Be("Host=agent;");
    }

    [Fact]
    public void ConfigFromJson_String_AgentConnection_ProtectConnectionChanges_Override()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "AgentConnections": [
                { "Name": "Nats-1", "RepoType": "NatsJetStream", "ConnectionString": "nats://localhost", "ProtectConnectionChanges": false }
            ]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.AgentConnections[0].ProtectConnectionChanges.Should().BeFalse();
    }

    // ── worker fields ────────────────────────────────────────────────────────

    [Fact]
    public void ConfigFromJson_String_MapsWorkerFields()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "Workers": [
                {
                    "WorkerName": "Worker-1",
                    "AgentConnectionName": "Nats-1",
                    "WorkerLane": "Lane-A",
                    "TransferBatchSize": 500,
                    "BucketBufferSize": 100,
                    "WorkerMode": "Execution",
                    "ParallelismFactor": 2.0,
                    "SkipWarmUpTime": true,
                    "BucketQtyConfig": {
                        "Medium": 2,
                        "High": 3
                    }
                }
            ]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);
        var w = b.clusterDefinition.Workers[0];

        w.WorkerName.Should().Be("Worker-1");
        w.AgentConnectionName.Should().Be("Nats-1");
        w.WorkerLane.Should().Be("Lane-A");
        w.TransferBatchSize.Should().Be(500);
        w.BucketBufferSize.Should().Be(100);
        w.Mode.Should().Be(AgentWorkerMode.Execution);
        w.ParallelismFactor.Should().Be(2.0);
        w.SkipWarmUpTime.Should().BeTrue();
        w.BucketQty[JobPriority.Medium].Should().Be(2);
        w.BucketQty[JobPriority.High].Should().Be(3);
    }

    [Fact]
    public void ConfigFromJson_String_TransferBatchSize_MapsCorrectly()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "Workers": [{ "TransferBatchSize": 300 }]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.Workers[0].TransferBatchSize.Should().Be(300);
    }

    [Fact]
    public void ConfigFromJson_String_WhenTransferBatchSizeAbsent_UsesDefault()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "Workers": [{}]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.Workers[0].TransferBatchSize.Should().Be(JobMasterDefaults.Worker.TransferBatchSize);
    }

    [Fact]
    public void ConfigFromJson_String_MultipleWorkersAndAgents_MapsAll()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "AgentConnections": [
                { "Name": "Nats-1", "RepoType": "NatsJetStream", "ConnectionString": "nats://localhost" },
                { "Name": "Pg-1",   "RepoType": "Postgres",      "ConnectionString": "Host=agent;" }
            ],
            "Workers": [
                { "AgentConnectionName": "Nats-1", "WorkerMode": "Full" },
                { "AgentConnectionName": "Nats-1", "WorkerMode": "Drain" }
            ]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.AgentConnections.Should().HaveCount(2);
        b.clusterDefinition.Workers.Should().HaveCount(2);
        b.clusterDefinition.Workers[0].Mode.Should().Be(AgentWorkerMode.Full);
        b.clusterDefinition.Workers[1].Mode.Should().Be(AgentWorkerMode.Drain);
    }

    // ── standalone mode ──────────────────────────────────────────────────────

    [Fact]
    public void ConfigFromJson_String_StandaloneCluster_MapsFields()
    {
        const string json = """
        {
            "Standalone": true,
            "ClusterId": "Cluster-Standalone-1",
            "Default": true,
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "IanaTimeZoneId": "UTC",
            "Workers": [
                { "WorkerName": "sa-worker", "WorkerLane": "billing", "ParallelismFactor": 2.5, "TransferBatchSize": 300 }
            ]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);
        var d = b.clusterDefinition;

        d.IsStandalone.Should().BeTrue();
        d.ClusterId.Should().Be("Cluster-Standalone-1");
        d.IsDefault.Should().BeTrue();
        d.RepoType.Should().Be("Postgres");
        d.ConnString.Should().Be("Host=localhost;");
        d.IanaTimeZoneId.Should().Be("UTC");
        d.Workers.Should().HaveCount(1);
        d.Workers[0].WorkerName.Should().Be("sa-worker");
        d.Workers[0].WorkerLane.Should().Be("billing");
        d.Workers[0].ParallelismFactor.Should().Be(2.5);
        d.Workers[0].TransferBatchSize.Should().Be(300);
        d.AgentConnections.Should().BeEmpty();
    }

    [Fact]
    public void ConfigFromJson_String_StandaloneCluster_AppliesConnectionOptions()
    {
        const string json = """
        {
            "Standalone": true,
            "ClusterId": "Cluster-Standalone-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "ConnectionOptions": { "TablePrefix": "Custom_" },
            "Workers": [ { "WorkerName": "sa-worker" } ]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.AdditionalConnConfig!
            .TryGetValue<string>(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.TablePrefixKey)
            .Should().Be("Custom_");
    }

    // ── enum case-insensitivity ──────────────────────────────────────────────

    [Theory]
    [InlineData("active",   ClusterMode.Active)]
    [InlineData("MIGRATING",  ClusterMode.Migrating)]
    [InlineData("Archived", ClusterMode.Archived)]
    public void ConfigFromJson_String_ClusterModeCaseInsensitive(string mode, ClusterMode expected)
    {
        var json = $$"""
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "Mode": "{{mode}}"
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.ClusterMode.Should().Be(expected);
    }

    [Theory]
    [InlineData("full",        AgentWorkerMode.Full)]
    [InlineData("EXECUTION",   AgentWorkerMode.Execution)]
    [InlineData("Drain",       AgentWorkerMode.Drain)]
    [InlineData("coordinator", AgentWorkerMode.Coordinator)]
    public void ConfigFromJson_String_WorkerModeCaseInsensitive(string mode, AgentWorkerMode expected)
    {
        var json = $$"""
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "Workers": [{ "WorkerMode": "{{mode}}" }]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.Workers[0].Mode.Should().Be(expected);
    }

    [Theory]
    [InlineData("verylow",  JobPriority.VeryLow)]
    [InlineData("LOW",      JobPriority.Low)]
    [InlineData("Medium",   JobPriority.Medium)]
    [InlineData("HIGH",     JobPriority.High)]
    [InlineData("critical", JobPriority.Critical)]
    public void ConfigFromJson_String_BucketQtyConfigKeysCaseInsensitive(string key, JobPriority expected)
    {
        var json = $$"""
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "Workers": [{ "BucketQtyConfig": { "{{key}}": 4 } }]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.Workers[0].BucketQty[expected].Should().Be(4);
    }

    // ── TimeSpan parsing ─────────────────────────────────────────────────────

    [Theory]
    [InlineData("00:01:00",  60)]
    [InlineData("00:10:00",  600)]
    [InlineData("01:00:00",  3600)]
    public void ConfigFromJson_String_TransientThreshold_ParsedAsTimeSpan(string value, int expectedSeconds)
    {
        var json = $$"""
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "TransientThreshold": "{{value}}"
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.TransientThreshold.Should().Be(TimeSpan.FromSeconds(expectedSeconds));
    }

    // ── IConfiguration overload ──────────────────────────────────────────────

    [Fact]
    public void ConfigFromJson_IConfiguration_MapsClusterAndWorkerFields()
    {
        var values = new Dictionary<string, string?>
        {
            ["ClusterId"]                      = "Cluster-Config",
            ["RepoType"]                       = "Postgres",
            ["ConnectionString"]               = "Host=localhost;",
            ["Default"]                        = "true",
            ["DefaultMaxRetryCount"]           = "7",
            ["IanaTimeZoneId"]                 = "Europe/London",
            ["Workers:0:TransferBatchSize"]      = "400",
            ["Workers:0:WorkerMode"]           = "Drain",
            ["Workers:0:AgentConnectionName"]  = "Nats-1",
            ["AgentConnections:0:Name"]              = "Nats-1",
            ["AgentConnections:0:RepoType"]    = "NatsJetStream",
            ["AgentConnections:0:ConnectionString"]  = "nats://localhost"
        };

        var config = new ConfigurationBuilder().AddInMemoryCollection(values).Build();
        var b = Builder();
        b.ConfigFromJson(config);
        var d = b.clusterDefinition;

        d.ClusterId.Should().Be("Cluster-Config");
        d.RepoType.Should().Be("Postgres");
        d.ConnString.Should().Be("Host=localhost;");
        d.IsDefault.Should().BeTrue();
        d.DefaultMaxRetryCount.Should().Be(7);
        d.IanaTimeZoneId.Should().Be("Europe/London");
        d.Workers.Should().HaveCount(1);
        d.Workers[0].TransferBatchSize.Should().Be(400);
        d.Workers[0].Mode.Should().Be(AgentWorkerMode.Drain);
        d.AgentConnections.Should().HaveCount(1);
        d.AgentConnections[0].AgentConnectionName.Should().Be("Nats-1");
    }

    // ── Stream overload ──────────────────────────────────────────────────────

    [Fact]
    public void ConfigFromJson_Stream_MapsFields()
    {
        const string json = """
        {
            "ClusterId": "Cluster-Stream",
            "RepoType": "Postgres",
            "ConnectionString": "Host=stream;",
            "Workers": [{ "WorkerMode": "Full" }]
        }
        """;

        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));
        var b = Builder();
        b.ConfigFromJson(stream);
        var d = b.clusterDefinition;

        d.ClusterId.Should().Be("Cluster-Stream");
        d.RepoType.Should().Be("Postgres");
        d.ConnString.Should().Be("Host=stream;");
        d.Workers[0].Mode.Should().Be(AgentWorkerMode.Full);
    }

    // ── file path overload ───────────────────────────────────────────────────

    [Fact]
    public void ConfigFromJson_FilePath_LoadsAndMapsFields()
    {
        const string json = """
        {
            "ClusterId": "Cluster-File",
            "RepoType": "Postgres",
            "ConnectionString": "Host=file;",
            "DefaultMaxRetryCount": 9
        }
        """;

        var tempFile = Path.ChangeExtension(Path.GetTempFileName(), ".json");
        try
        {
            File.WriteAllText(tempFile, json);
            var b = Builder();
            b.ConfigFromJson(tempFile);

            b.clusterDefinition.ClusterId.Should().Be("Cluster-File");
            b.clusterDefinition.DefaultMaxRetryCount.Should().Be(9);
        }
        finally
        {
            File.Delete(tempFile);
        }
    }

    // ── chaining ─────────────────────────────────────────────────────────────

    [Fact]
    public void ConfigFromJson_ReturnsSelector_AllowsFurtherChaining()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;"
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json).DefaultMaxRetryCount(99);

        b.clusterDefinition.DefaultMaxRetryCount.Should().Be(99);
    }

    // ── fluent selector (non-JSON) ───────────────────────────────────────────

    [Fact]
    public void DataRetentionTtl_SetViaFluentSelector_UpdatesClusterDefinition()
    {
        var b = Builder();
        b.ClusterId("Cluster-1").DataRetentionTtl(TimeSpan.FromDays(7));

        b.clusterDefinition.DataRetentionTtl.Should().Be(TimeSpan.FromDays(7));
    }

    [Fact]
    public void ClusterDataRetentionTtl_SetViaStandaloneSelector_UpdatesClusterDefinition()
    {
        var b = Builder();
        IClusterStandaloneConfigSelector standalone = b.UseStandaloneCluster();
        standalone.DataRetentionTtl(TimeSpan.FromDays(14));

        b.clusterDefinition.DataRetentionTtl.Should().Be(TimeSpan.FromDays(14));
    }

    // ── archive target: saved value vs this app's ────────────────────────────

    [Fact]
    public void ArchiveTarget_WhenRetentionIsSetWithoutTarget_ClearsTheSavedOne()
    {
        var fluent = Builder();
        fluent.DataRetentionTtl(TimeSpan.FromDays(7));
        var json = Builder();
        json.ConfigFromJson("""{ "ClusterId": "Cluster-1", "DataRetentionTtl": "7.00:00:00" }""");
        var forever = Builder();
        forever.DataRetentionTtl(TimeSpan.FromDays(7), "archive").RetainDataForever();

        fluent.clusterDefinition.ResolveTargetArchivedClusterId("saved").Should().BeNull();
        json.clusterDefinition.ResolveTargetArchivedClusterId("saved").Should().BeNull();
        forever.clusterDefinition.ResolveTargetArchivedClusterId("saved").Should().BeNull();
    }

    [Fact]
    public void ArchiveTarget_WhenRetentionIsNotSet_KeepsTheSavedOne()
    {
        Builder().clusterDefinition.ResolveTargetArchivedClusterId("saved").Should().Be("saved");
    }

    [Fact]
    public void ArchiveTarget_WhenSet_ReplacesTheSavedOne()
    {
        var withRetention = Builder();
        withRetention.DataRetentionTtl(TimeSpan.FromDays(7), "archive");
        var targetOnly = Builder();
        targetOnly.ConfigFromJson("""{ "ClusterId": "Cluster-1", "TargetArchivedClusterId": "archive" }""");

        withRetention.clusterDefinition.ResolveTargetArchivedClusterId("saved").Should().Be("archive");
        targetOnly.clusterDefinition.ResolveTargetArchivedClusterId("saved").Should().Be("archive");
    }

    // ── worker buffer lead time ──────────────────────────────────────────────

    [Theory]
    [InlineData(31_000, "*at most 00:00:30*")]
    [InlineData(100, "*at least 00:00:00.25*")]
    public void BucketBufferLeadTime_OutOfRange_ThrowsWithTheLimit(int milliseconds, string message)
    {
        var act = () => Builder().AddWorker("w").BucketBufferLeadTime(TimeSpan.FromMilliseconds(milliseconds));

        act.Should().Throw<ArgumentException>().WithMessage(message);
    }

    // ── default max retries ──────────────────────────────────────────────────

    [Fact]
    public void DefaultMaxRetryCount_Negative_Throws()
    {
        var fluent = () => Builder().DefaultMaxRetryCount(-1);
        var standalone = () => Builder().UseStandaloneCluster().DefaultMaxRetryCount(-1);
        var json = () => Builder().ConfigFromJson("""{ "ClusterId": "Cluster-1", "DefaultMaxRetryCount": -1 }""");

        fluent.Should().Throw<ArgumentException>().WithMessage("*DefaultMaxRetryCount*");
        standalone.Should().Throw<ArgumentException>().WithMessage("*DefaultMaxRetryCount*");
        json.Should().Throw<ArgumentException>().WithMessage("*DefaultMaxRetryCount*");
    }

    // ── message size limit ───────────────────────────────────────────────────

    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    public void MaxMessageByteSize_NotPositive_Throws(int value)
    {
        var fluent = () => Builder().MaxMessageByteSize(value);
        var standalone = () => Builder().UseStandaloneCluster().MaxMessageByteSize(value);
        var json = () => Builder().ConfigFromJson($$"""{ "ClusterId": "Cluster-1", "MaxMessageByteSize": {{value}} }""");

        fluent.Should().Throw<ArgumentException>().WithMessage("*MaxMessageByteSize*");
        standalone.Should().Throw<ArgumentException>().WithMessage("*MaxMessageByteSize*");
        json.Should().Throw<ArgumentException>().WithMessage("*MaxMessageByteSize*");
    }

    [Fact]
    public void MaxMessageByteSize_IntMaxValue_IsAccepted()
    {
        var b = Builder();
        b.MaxMessageByteSize(int.MaxValue);

        b.clusterDefinition.MaxMessageByteSize.Should().Be(int.MaxValue);
    }

    // ── invalid enum ─────────────────────────────────────────────────────────

    [Fact]
    public void ConfigFromJson_InvalidClusterMode_Throws()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "Mode": "NotAMode"
        }
        """;

        var b = Builder();
        var act = () => b.ConfigFromJson(json);

        act.Should().Throw<ArgumentException>().WithMessage("*NotAMode*");
    }

    [Fact]
    public void ConfigFromJson_InvalidWorkerMode_Throws()
    {
        const string json = """
        {
            "ClusterId": "Cluster-1",
            "RepoType": "Postgres",
            "ConnectionString": "Host=localhost;",
            "Workers": [{ "WorkerMode": "Turbo" }]
        }
        """;

        var b = Builder();
        var act = () => b.ConfigFromJson(json);

        act.Should().Throw<ArgumentException>().WithMessage("*Turbo*");
    }

    // ── DisabledPriorities ────────────────────────────────────────────────────

    [Fact]
    public void ConfigFromJson_String_MapsDisabledPriorities()
    {
        const string json = """
        {
            "DisabledPriorities": ["VeryLow", "Critical"]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.DisabledPriorities.Should().BeEquivalentTo(
            new[] { JobPriority.VeryLow, JobPriority.Critical });
    }

    [Fact]
    public void ConfigFromJson_String_DisabledPrioritiesCaseInsensitive()
    {
        const string json = """
        {
            "DisabledPriorities": ["verylow", "CRITICAL"]
        }
        """;

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.DisabledPriorities.Should().BeEquivalentTo(
            new[] { JobPriority.VeryLow, JobPriority.Critical });
    }

    [Fact]
    public void ConfigFromJson_String_WhenDisabledPrioritiesAbsent_LeavesSetEmpty()
    {
        const string json = "{}";

        var b = Builder();
        b.ConfigFromJson(json);

        b.clusterDefinition.DisabledPriorities.Should().BeEmpty();
    }

    [Fact]
    public void ConfigFromJson_String_DisabledPriority_Medium_Throws()
    {
        const string json = """
        {
            "DisabledPriorities": ["Medium"]
        }
        """;

        var b = Builder();
        b.Invoking(x => x.ConfigFromJson(json))
            .Should().Throw<ArgumentException>()
            .WithMessage("*Medium*");
    }

    [Fact]
    public void ConfigFromJson_String_DisabledPriority_InvalidValue_Throws()
    {
        const string json = """
        {
            "DisabledPriorities": ["Extreme"]
        }
        """;

        var b = Builder();
        b.Invoking(x => x.ConfigFromJson(json))
            .Should().Throw<ArgumentException>()
            .WithMessage("*Extreme*");
    }
}
