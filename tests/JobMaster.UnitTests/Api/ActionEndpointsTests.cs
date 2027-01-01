using FluentAssertions;
using JobMaster.Api;
using JobMaster.Api.AspNetCore;
using JobMaster.Api.AspNetCore.Internals;
using JobMaster.Api.Endpoints;
using JobMaster.Api.Models;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Services;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Moq;
using System.Text.Json;
using JobMaster.Sdk.Utils;
using Microsoft.AspNetCore.Http.HttpResults;
using ApiJobPriority = JobMaster.Api.Models.JobPriority;

namespace JobMaster.UnitTests.Api;

public class ActionEndpointsTests
{
    private const string ClusterId = "cluster";
    private static readonly Guid JobId = Guid.NewGuid();
    private static readonly string Id = JobId.ToString("N");

    private readonly Mock<IJobMasterSchedulerClusterAware> actions = new(MockBehavior.Strict);
    private readonly Mock<IMasterJobsService> jobs = new();
    private readonly Mock<IMasterRecurringSchedulesService> schedules = new();
    private readonly Mock<IMasterAgentWorkersService> workers = new(MockBehavior.Strict);
    private readonly ApiClusters clusters;

    public ActionEndpointsTests()
    {
        var appClusters = new Mock<IJobMasterClusters>();
        appClusters.Setup(c => c.GetComponent<IJobMasterSchedulerClusterAware>(ClusterId)).Returns(actions.Object);
        appClusters.Setup(c => c.GetComponent<IMasterJobsService>(ClusterId)).Returns(jobs.Object);
        appClusters.Setup(c => c.GetComponent<IMasterRecurringSchedulesService>(ClusterId)).Returns(schedules.Object);
        appClusters.Setup(c => c.GetComponent<IMasterAgentWorkersService>(ClusterId)).Returns(workers.Object);
        var options = new JobMasterApiOptions();
        options.SetActions(JobMasterApiActions.Jobs | JobMasterApiActions.RecurringSchedules | JobMasterApiActions.Workers);
        clusters = new ApiClusters(appClusters.Object, Options.Create(options));
    }

    [Theory]
    [InlineData(true, false, StatusCodes.Status204NoContent)]
    [InlineData(false, false, StatusCodes.Status404NotFound)]
    [InlineData(false, true, StatusCodes.Status409Conflict)]
    public async Task CancelJob_FalseIsAnsweredByWhetherTheJobExists(bool cancelled, bool jobExists, int expected)
    {
        actions.Setup(a => a.CancelJobAsync(JobId)).ReturnsAsync(cancelled);
        SetupJob(jobExists);

        var result = await JobsEndpoints.CancelJobAsync(ClusterId, Id, clusters, CancellationToken.None);

        StatusOf(result).Should().Be(expected);
    }

    [Theory]
    [InlineData(JobAbortRecordResult.Accepted, StatusCodes.Status202Accepted)]
    [InlineData(JobAbortRecordResult.NotAccepted, StatusCodes.Status409Conflict)]
    [InlineData(JobAbortRecordResult.NotFound, StatusCodes.Status404NotFound)]
    public async Task AbortJob_MapsTheResult(JobAbortRecordResult abortResult, int expected)
    {
        actions.Setup(a => a.TryAbortJobAsync(JobId)).ReturnsAsync(abortResult);

        var result = await JobsEndpoints.AbortJobAsync(ClusterId, Id, clusters, CancellationToken.None);

        StatusOf(result).Should().Be(expected);
    }

    [Fact]
    public async Task UnknownCluster_OrBadId_DoesNotCallTheAction()
    {
        var unknownCluster = await JobsEndpoints.AbortJobAsync("other", Id, clusters, CancellationToken.None);
        var badId = await JobsEndpoints.AbortJobAsync(ClusterId, "not-an-id!", clusters, CancellationToken.None);

        StatusOf(unknownCluster).Should().Be(StatusCodes.Status404NotFound);
        StatusOf(badId).Should().Be(StatusCodes.Status400BadRequest);
    }

    [Theory]
    [InlineData(true, false, StatusCodes.Status204NoContent)]
    [InlineData(false, false, StatusCodes.Status404NotFound)]
    [InlineData(false, true, StatusCodes.Status409Conflict)]
    public async Task RescheduleJob_FalseIsAnsweredByWhetherTheJobExists(bool rescheduled, bool jobExists, int expected)
    {
        actions.Setup(a => a.RescheduleAsync(JobId, It.IsAny<DateTime>())).ReturnsAsync(rescheduled);
        SetupJob(jobExists);

        var result = await JobsEndpoints.RescheduleJobAsync(ClusterId, Id, Reschedule(DateTime.UtcNow), clusters, CancellationToken.None);

        StatusOf(result).Should().Be(expected);
    }

    [Fact]
    public async Task RescheduleJob_WithoutATime_IsBadRequest()
    {
        var noBody = await JobsEndpoints.RescheduleJobAsync(ClusterId, Id, null, clusters, CancellationToken.None);
        var noTime = await JobsEndpoints.RescheduleJobAsync(ClusterId, Id, new ApiRescheduleJobRequest(), clusters, CancellationToken.None);

        StatusOf(noBody).Should().Be(StatusCodes.Status400BadRequest);
        StatusOf(noTime).Should().Be(StatusCodes.Status400BadRequest);
    }

    [Fact]
    public async Task RescheduleJob_TooSoon_IsBadRequest_WithTheSchedulersMessage()
    {
        actions.Setup(a => a.RescheduleAsync(JobId, It.IsAny<DateTime>()))
            .ThrowsAsync(new ArgumentException("earliest allowed: X", "scheduledAt"));

        var result = await JobsEndpoints.RescheduleJobAsync(ClusterId, Id, Reschedule(DateTime.UtcNow), clusters, CancellationToken.None);

        StatusOf(result).Should().Be(StatusCodes.Status400BadRequest);
        ((IValueHttpResult)result).Value.Should().BeOfType<string>().Which.Should().Contain("earliest allowed: X");
    }

    [Fact]
    public async Task RescheduleJob_OnAnArchivedCluster_IsConflict()
    {
        actions.Setup(a => a.RescheduleAsync(JobId, It.IsAny<DateTime>()))
            .ThrowsAsync(new InvalidOperationException("Cluster mode is archived"));

        var result = await JobsEndpoints.RescheduleJobAsync(ClusterId, Id, Reschedule(DateTime.UtcNow), clusters, CancellationToken.None);

        StatusOf(result).Should().Be(StatusCodes.Status409Conflict);
    }

    [Fact]
    public async Task RescheduleJob_ATimeWithoutZone_IsReadAsUtc()
    {
        var unspecified = new DateTime(2027, 1, 2, 3, 4, 5, DateTimeKind.Unspecified);
        var expected = DateTime.SpecifyKind(unspecified, DateTimeKind.Utc);
        actions.Setup(a => a.RescheduleAsync(JobId, It.Is<DateTime>(d => d == expected && d.Kind == DateTimeKind.Utc)))
            .ReturnsAsync(true);

        var result = await JobsEndpoints.RescheduleJobAsync(ClusterId, Id, Reschedule(unspecified), clusters, CancellationToken.None);

        StatusOf(result).Should().Be(StatusCodes.Status204NoContent);
    }

    [Theory]
    [InlineData(true, false, StatusCodes.Status204NoContent)]
    [InlineData(false, false, StatusCodes.Status404NotFound)]
    [InlineData(false, true, StatusCodes.Status409Conflict)]
    public async Task CancelRecurringSchedule_FalseIsAnsweredByWhetherTheScheduleExists(bool cancelled, bool exists, int expected)
    {
        actions.Setup(a => a.CancelRecurringAsync(JobId)).ReturnsAsync(cancelled);
        var schedule = exists ? new RecurringScheduleRecord(ClusterId) { Id = JobId } : null;
        schedules.Setup(s => s.GetAsync(JobId)).ReturnsAsync(schedule);

        var result = await RecurringSchedulesEndpoints.CancelRecurringScheduleAsync(ClusterId, Id, clusters, CancellationToken.None);

        StatusOf(result).Should().Be(expected);
    }

    [Theory]
    [InlineData(WorkerStopResult.Accepted, StatusCodes.Status202Accepted)]
    [InlineData(WorkerStopResult.NotAccepted, StatusCodes.Status409Conflict)]
    [InlineData(WorkerStopResult.NotFound, StatusCodes.Status404NotFound)]
    public async Task StopWorker_Graceful_PassesThePeriod_AndMapsTheResult(WorkerStopResult stopResult, int expected)
    {
        var period = TimeSpan.FromMinutes(7);
        workers.Setup(w => w.TryStopGracefullyAsync("w1", period)).ReturnsAsync(stopResult);
        var request = new ApiStopWorkerRequest { Mode = ApiWorkerStopMode.Graceful, GracePeriod = period };

        var result = await WorkersEndpoints.StopWorkerAsync(ClusterId, "w1", request, clusters, CancellationToken.None);

        StatusOf(result).Should().Be(expected);
    }

    [Fact]
    public async Task StopWorker_Immediate()
    {
        workers.Setup(w => w.TryStopImmediatelyAsync("w1")).ReturnsAsync(WorkerStopResult.Accepted);
        var request = new ApiStopWorkerRequest { Mode = ApiWorkerStopMode.Immediate };

        var result = await WorkersEndpoints.StopWorkerAsync(ClusterId, "w1", request, clusters, CancellationToken.None);

        StatusOf(result).Should().Be(StatusCodes.Status202Accepted);
    }

    // 0: no body, 1: no mode, 2: unknown mode, 3: immediate with a grace period.
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task StopWorker_BadRequest_SendsNothing(int badCase)
    {
        var requests = new ApiStopWorkerRequest?[]
        {
            null,
            new ApiStopWorkerRequest(),
            new ApiStopWorkerRequest { Mode = (ApiWorkerStopMode)9 },
            new ApiStopWorkerRequest { Mode = ApiWorkerStopMode.Immediate, GracePeriod = TimeSpan.FromMinutes(10) },
        };

        var result = await WorkersEndpoints.StopWorkerAsync(ClusterId, "w1", requests[badCase], clusters, CancellationToken.None);

        StatusOf(result).Should().Be(StatusCodes.Status400BadRequest);
    }

    [Fact]
    public async Task StopWorker_PeriodRefusedByTheService_IsBadRequest()
    {
        var period = TimeSpan.FromMinutes(1);
        workers.Setup(w => w.TryStopGracefullyAsync("w1", period))
            .ThrowsAsync(new ArgumentException("at least 5 minutes", "period"));
        var request = new ApiStopWorkerRequest { Mode = ApiWorkerStopMode.Graceful, GracePeriod = period };

        var result = await WorkersEndpoints.StopWorkerAsync(ClusterId, "w1", request, clusters, CancellationToken.None);

        StatusOf(result).Should().Be(StatusCodes.Status400BadRequest);
    }

    [Fact]
    public async Task ScheduleJob_PassesEveryValue_AndAnswers201WithTheJobAndItsLocation()
    {
        JobScheduleRequestRecord? sent = null;
        actions.Setup(a => a.ScheduleJobAsync(It.IsAny<JobScheduleRequestRecord>()))
            .Callback<JobScheduleRequestRecord>(r => sent = r)
            .ReturnsAsync(new JobRecord(ClusterId) { Id = JobId, JobDefinitionId = "send-email" });
        var request = NewScheduleRequest();
        request.ScheduledAt = new DateTime(2027, 1, 5, 10, 0, 0, DateTimeKind.Unspecified);

        var result = await JobsEndpoints.ScheduleJobAsync(ClusterId, request, clusters, JobsRequest(), CancellationToken.None);

        StatusOf(result).Should().Be(StatusCodes.Status201Created);
        var created = (Created<ApiJobModel>)result;
        created.Value!.Id.Should().Be(JobId.ToBase64());
        created.Location.Should().Be($"/jm-api/{ClusterId}/jobs/{JobId.ToBase64()}");
        sent!.JobDefinitionId.Should().Be("send-email");
        sent.ScheduledAt.Should().Be(new DateTime(2027, 1, 5, 10, 0, 0, DateTimeKind.Utc), "a time without a zone is UTC");
        sent.ScheduledAt.Kind.Should().Be(DateTimeKind.Utc);
        sent.Priority.Should().Be(JobRecordPriority.High);
        sent.Timeout.Should().Be(TimeSpan.FromMinutes(5));
        sent.MaxNumberOfRetries.Should().Be(0);
        sent.WorkerLane.Should().BeNull();
        sent.Metadata.Should().BeNull();
    }

    [Fact]
    public async Task ScheduleJob_MsgData_IsReadLikeStoredData()
    {
        JobScheduleRequestRecord? sent = null;
        actions.Setup(a => a.ScheduleJobAsync(It.IsAny<JobScheduleRequestRecord>()))
            .Callback<JobScheduleRequestRecord>(r => sent = r)
            .ReturnsAsync(new JobRecord(ClusterId) { Id = JobId });
        var request = NewScheduleRequest();
        request.MsgData = Json("""{ "count": 2, "when": "2027-01-05T10:00:00Z", "address": { "city": "Porto" } }""");

        await JobsEndpoints.ScheduleJobAsync(ClusterId, request, clusters, JobsRequest(), CancellationToken.None);

        sent!.MsgData!["count"].Should().Be(2L);
        sent.MsgData["when"].Should().Be(new DateTime(2027, 1, 5, 10, 0, 0, DateTimeKind.Utc));
        sent.MsgData["address"].Should().BeOfType<string>().Which.Should().Contain("Porto");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(8)]
    public async Task ScheduleJob_AMissingOrInvalidValue_IsBadRequest_AndSchedulesNothing(int badCase)
    {
        var request = NewScheduleRequest();
        switch (badCase)
        {
            case 0: request = null; break;
            case 1: request.JobDefinitionId = " "; break;
            case 2: request.ScheduledAt = null; break;
            case 3: request.Priority = null; break;
            case 4: request.Priority = (ApiJobPriority)9; break;
            case 5: request.Timeout = null; break;
            case 6: request.MaxNumberOfRetries = null; break;
            case 7: request.MsgData = Json("[1, 2]"); break;
            case 8: request.Metadata = Json("\"text\""); break;
        }

        var result = await JobsEndpoints.ScheduleJobAsync(ClusterId, request, clusters, JobsRequest(), CancellationToken.None);

        StatusOf(result).Should().Be(StatusCodes.Status400BadRequest);
    }

    [Fact]
    public async Task ScheduleJob_ABadValue_IsBadRequest_AndARefusalByTheCluster_IsConflict()
    {
        var badValue = NewScheduleRequest();
        var disabledPriority = NewScheduleRequest();
        disabledPriority.Priority = ApiJobPriority.Low;
        actions.Setup(a => a.ScheduleJobAsync(It.Is<JobScheduleRequestRecord>(r => r.Priority == JobRecordPriority.High)))
            .ThrowsAsync(new ArgumentException("Timeout must be more than zero."));
        actions.Setup(a => a.ScheduleJobAsync(It.Is<JobScheduleRequestRecord>(r => r.Priority == JobRecordPriority.Low)))
            .ThrowsAsync(new InvalidOperationException("Priority Low is disabled on cluster 'cluster'."));

        var badValueResult = await JobsEndpoints.ScheduleJobAsync(ClusterId, badValue, clusters, JobsRequest(), CancellationToken.None);
        var disabledResult = await JobsEndpoints.ScheduleJobAsync(ClusterId, disabledPriority, clusters, JobsRequest(), CancellationToken.None);

        StatusOf(badValueResult).Should().Be(StatusCodes.Status400BadRequest);
        StatusOf(disabledResult).Should().Be(StatusCodes.Status409Conflict);
    }

    [Fact]
    public async Task ScheduleRecurring_PassesTheValues_KeepsNullsNull_AndAnswers201()
    {
        var scheduleId = Guid.NewGuid();
        RecurringScheduleRequestRecord? sent = null;
        actions.Setup(a => a.ScheduleRecurringAsync(It.IsAny<RecurringScheduleRequestRecord>()))
            .Callback<RecurringScheduleRequestRecord>(r => sent = r)
            .ReturnsAsync(new RecurringScheduleRecord(ClusterId) { Id = scheduleId, JobDefinitionId = "report" });
        var request = NewRecurringRequest();
        request.StartAfter = new DateTime(2027, 2, 1, 8, 0, 0, DateTimeKind.Unspecified);

        var result = await RecurringSchedulesEndpoints.ScheduleRecurringAsync(ClusterId, request, clusters, CollectionRequest("recurring-schedules"), CancellationToken.None);

        StatusOf(result).Should().Be(StatusCodes.Status201Created);
        var created = (Created<ApiRecurringScheduleModel>)result;
        created.Location.Should().Be($"/jm-api/{ClusterId}/recurring-schedules/{scheduleId.ToBase64()}");
        sent!.JobDefinitionId.Should().Be("report");
        sent.ExpressionTypeId.Should().Be("TimeSpanInterval");
        sent.Expression.Should().Be("00:05:00");
        sent.StartAfter.Should().Be(new DateTime(2027, 2, 1, 8, 0, 0, DateTimeKind.Utc));
        sent.StartAfter!.Value.Kind.Should().Be(DateTimeKind.Utc);
        sent.Priority.Should().BeNull();
        sent.Timeout.Should().BeNull();
        sent.MaxNumberOfRetries.Should().BeNull();
        sent.EndBefore.Should().BeNull();
        sent.MsgData!["region"].Should().Be("eu");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public async Task ScheduleRecurring_AMissingOrInvalidValue_IsBadRequest_AndSchedulesNothing(int badCase)
    {
        var request = NewRecurringRequest();
        switch (badCase)
        {
            case 0: request = null; break;
            case 1: request.JobDefinitionId = null; break;
            case 2: request.ExpressionTypeId = ""; break;
            case 3: request.Expression = " "; break;
            case 4: request.Priority = (ApiJobPriority)0; break;
            case 5: request.MsgData = Json("[]"); break;
        }

        var result = await RecurringSchedulesEndpoints.ScheduleRecurringAsync(ClusterId, request, clusters, CollectionRequest("recurring-schedules"), CancellationToken.None);

        StatusOf(result).Should().Be(StatusCodes.Status400BadRequest);
    }

    [Fact]
    public async Task ScheduleRecurring_ABadExpression_IsBadRequest_AndARefusalByTheCluster_IsConflict()
    {
        var badExpression = NewRecurringRequest();
        badExpression.Expression = "nope";
        var archived = NewRecurringRequest();
        actions.Setup(a => a.ScheduleRecurringAsync(It.Is<RecurringScheduleRequestRecord>(r => r.Expression == "nope")))
            .ThrowsAsync(new ArgumentException("Invalid interval."));
        actions.Setup(a => a.ScheduleRecurringAsync(It.Is<RecurringScheduleRequestRecord>(r => r.Expression == "00:05:00")))
            .ThrowsAsync(new InvalidOperationException("Cluster mode is archived"));

        var badResult = await RecurringSchedulesEndpoints.ScheduleRecurringAsync(ClusterId, badExpression, clusters, CollectionRequest("recurring-schedules"), CancellationToken.None);
        var archivedResult = await RecurringSchedulesEndpoints.ScheduleRecurringAsync(ClusterId, archived, clusters, CollectionRequest("recurring-schedules"), CancellationToken.None);

        StatusOf(badResult).Should().Be(StatusCodes.Status400BadRequest);
        StatusOf(archivedResult).Should().Be(StatusCodes.Status409Conflict);
    }

    [Fact]
    public async Task AClusterWithoutTheGroup_IsNotFound_AndNothingIsCalled()
    {
        var options = new JobMasterApiOptions();
        options.SetActions(JobMasterApiActions.Jobs | JobMasterApiActions.Workers);
        options.SetClusterActions(ClusterId, JobMasterApiActions.Workers);
        var readOnlyJobs = new ApiClusters(AppClustersWith(ClusterId, workers.Object), Options.Create(options));
        var request = new ApiStopWorkerRequest { Mode = ApiWorkerStopMode.Immediate };
        workers.Setup(w => w.TryStopImmediatelyAsync("w1")).ReturnsAsync(WorkerStopResult.Accepted);

        var abort = await JobsEndpoints.AbortJobAsync(ClusterId, Id, readOnlyJobs, CancellationToken.None);
        var stop = await WorkersEndpoints.StopWorkerAsync(ClusterId, "w1", request, readOnlyJobs, CancellationToken.None);

        StatusOf(abort).Should().Be(StatusCodes.Status404NotFound);
        StatusOf(stop).Should().Be(StatusCodes.Status202Accepted);
    }

    [Fact]
    public void AClusterSetting_WinsOverSetActions_WhateverTheOrder()
    {
        var options = new JobMasterApiOptions();
        options.SetClusterActions("a", JobMasterApiActions.ReadOnly);
        options.SetActions(JobMasterApiActions.Workers);
        options.SetActions(JobMasterApiActions.Jobs);
        options.SetClusterActions("B", JobMasterApiActions.Workers);
        options.SetClusterActions("b", JobMasterApiActions.RecurringSchedules);

        options.GetClusterActions("A").Should().Be(JobMasterApiActions.ReadOnly);
        options.GetClusterActions("b").Should().Be(JobMasterApiActions.RecurringSchedules);
        options.GetClusterActions("c").Should().Be(JobMasterApiActions.Jobs);
    }

    [Fact]
    public void ByDefault_NoActionRouteIsMapped()
    {
        var routes = MappedPostRoutes(new JobMasterApiOptions());

        routes.Should().BeEmpty();
    }

    [Theory]
    [InlineData(JobMasterApiActions.Jobs, new[] { "/jobs/", "/jobs/{id}/abort", "/jobs/{id}/cancel", "/jobs/{id}/reschedule" })]
    [InlineData(JobMasterApiActions.RecurringSchedules, new[] { "/recurring-schedules/", "/recurring-schedules/{id}/cancel" })]
    [InlineData(JobMasterApiActions.Workers, new[] { "/workers/{workerId}/stop" })]
    public void EachGroup_MapsOnlyItsOwnRoutes(JobMasterApiActions enabled, string[] expected)
    {
        var options = new JobMasterApiOptions();
        options.SetActions(enabled);

        var routes = MappedPostRoutes(options);

        routes.Should().Equal(expected);
    }

    [Fact]
    public void AGroupOnlyOneClusterHas_IsMapped()
    {
        var options = new JobMasterApiOptions();
        options.SetClusterActions(ClusterId, JobMasterApiActions.Workers);

        var routes = MappedPostRoutes(options);

        routes.Should().Equal("/workers/{workerId}/stop");
    }

    [Fact]
    public void TheClusterDetail_ShowsTheClustersOwnGroups()
    {
        var options = new JobMasterApiOptions();
        options.SetActions(JobMasterApiActions.Jobs);
        options.SetClusterActions(ClusterId, JobMasterApiActions.Jobs | JobMasterApiActions.Workers);
        var apiClusters = new ApiClusters(AppClustersWith(ClusterId), Options.Create(options));

        var shown = ApiEnabledActions.From(apiClusters.GetClusterActions(ClusterId));

        shown.Jobs.Should().BeTrue();
        shown.RecurringSchedules.Should().BeFalse();
        shown.Workers.Should().BeTrue();
    }

    private void SetupJob(bool exists)
    {
        var job = exists ? new JobRecord(ClusterId) { Id = JobId } : null;
        jobs.Setup(j => j.GetAsync(JobId)).ReturnsAsync(job);
    }

    private static ApiRescheduleJobRequest Reschedule(DateTime scheduledAt) => new() { ScheduledAt = scheduledAt };

    private static ApiScheduleJobRequest NewScheduleRequest() => new()
    {
        JobDefinitionId = "send-email",
        ScheduledAt = DateTime.UtcNow.AddMinutes(10),
        Priority = ApiJobPriority.High,
        Timeout = TimeSpan.FromMinutes(5),
        MaxNumberOfRetries = 0,
        MsgData = Json("""{ "to": "a@b.c" }"""),
    };

    private static JsonElement Json(string json) => JsonDocument.Parse(json).RootElement;

    private static HttpRequest JobsRequest() => CollectionRequest("jobs");

    private static HttpRequest CollectionRequest(string collection)
    {
        var context = new DefaultHttpContext();
        context.Request.Path = $"/jm-api/{ClusterId}/{collection}/";
        return context.Request;
    }

    private static ApiScheduleRecurringRequest NewRecurringRequest() => new()
    {
        JobDefinitionId = "report",
        ExpressionTypeId = "TimeSpanInterval",
        Expression = "00:05:00",
        MsgData = Json("""{ "region": "eu" }"""),
    };

    private static int? StatusOf(IResult result) => ((IStatusCodeHttpResult)result).StatusCode;

    // The app registers only this cluster; its workers service is the one given.
    private static IJobMasterClusters AppClustersWith(string clusterId, IMasterAgentWorkersService? workersService = null)
    {
        var config = Mock.Of<IClusterConnectionConfig>(c => c.ClusterId == clusterId);
        var appClusters = new Mock<IJobMasterClusters>();
        appClusters.Setup(c => c.TryGet(clusterId, It.IsAny<bool>())).Returns(config);
        appClusters.Setup(c => c.GetComponent<IMasterAgentWorkersService>(clusterId)).Returns(workersService!);
        return appClusters.Object;
    }

    // The POST routes under the cluster, without the base path and the cluster segment, sorted.
    private static List<string> MappedPostRoutes(JobMasterApiOptions options)
    {
        var builder = WebApplication.CreateBuilder();
        builder.Services.AddSingleton(AppClustersWith(ClusterId));
        builder.Services.AddSingleton(Options.Create(options));
        var app = builder.Build();

        JobMasterApiEndpointRouteBuilderExtensions.MapJobMasterApi(app);

        var prefix = $"{options.BasePath}/{{clusterId}}";
        var endpoints = ((IEndpointRouteBuilder)app).DataSources.SelectMany(d => d.Endpoints).OfType<RouteEndpoint>();
        return endpoints
            .Where(e => e.Metadata.GetMetadata<IHttpMethodMetadata>()?.HttpMethods.Contains("POST") == true)
            .Select(e => e.RoutePattern.RawText!.Replace(prefix, string.Empty))
            .OrderBy(r => r, StringComparer.Ordinal)
            .ToList();
    }
}
