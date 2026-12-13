using JobMaster.Sdk.Models;
using FluentAssertions;
using JobMaster.Api.Models;
using JobMaster.Api.Endpoints;
using JobMaster.Engine.Abstractions.Models.Agents;

namespace JobMaster.UnitTests.Api;

public class WorkersEndpointsTests
{
    [Fact]
    public void FilterWorkers_WorkerLane_IgnoresCase()
    {
        var billing = Worker("w1", "Billing");
        var other = Worker("w2", "Other");

        var filtered = WorkersEndpoints.FilterWorkers(new List<AgentWorkerRecord> { billing, other }, new ApiAgentWorkerCriteria { WorkerLane = "billing" });

        filtered.Should().ContainSingle().Which.Should().BeSameAs(billing);
    }

    private static AgentWorkerRecord Worker(string id, string lane) => new()
    {
        ClusterId = "cluster",
        Id = id,
        Name = id,
        AgentConnectionId = new AgentConnectionIdRecord("cluster", "agent").IdValue,
        WorkerLane = lane,
    };
}
