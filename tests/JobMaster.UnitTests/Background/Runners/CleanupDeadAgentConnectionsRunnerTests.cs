using JobMaster.Sdk;
using FluentAssertions;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Background.Runners;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// Unit tests for <see cref="CleanupDeadAgentConnectionsRunner"/>.
/// Covers: no-op when all connections are alive, deletion of connections past the
/// <c>DeleteAgentConnectionThreshold</c> (protected and unprotected alike — protection is about
/// detecting a silently changed connection at bootstrap, not deletion timing), preservation of
/// connections within the threshold, and reserved connections (standalone/fallback) never being
/// deleted regardless of staleness.
/// </summary>
public class CleanupDeadAgentConnectionsRunnerTests
{
    // Must match CleanupDeadAgentConnectionsRunner.DeleteAgentConnectionThreshold.
    private const int DeadThresholdMinutes = 30;

    private static AgentConnectionRecord FreshConnection(string clusterId, string name)
        => new()
        {
            ClusterId = clusterId,
            Id = new AgentConnectionIdRecord(clusterId, name).IdValue,
            LastHeartbeatAt = DateTime.UtcNow,
            FingerprintCreatedAt = DateTime.UtcNow,
        };

    private static AgentConnectionRecord StaleConnection(string clusterId, string name, bool protect = false)
        => new()
        {
            ClusterId = clusterId,
            Id = new AgentConnectionIdRecord(clusterId, name).IdValue,
            LastHeartbeatAt = DateTime.UtcNow.AddMinutes(-(DeadThresholdMinutes + 1)),
            FingerprintCreatedAt = DateTime.UtcNow.AddHours(-2),
            ProtectConnectionChanges = protect,
        };

    // â”€â”€ OnTickAsync â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    [Fact]
    public async Task OnTickAsync_WhenAllConnectionsAlive_ShouldReturnSuccess()
    {
        var f = RunnerFixture.Create();
        f.AgentConnectionService.Connections.Add(FreshConnection(f.ClusterId, "conn-1"));
        f.AgentConnectionService.Connections.Add(FreshConnection(f.ClusterId, "conn-2"));

        var runner = new CleanupDeadAgentConnectionsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.AgentConnectionService.DeletedConnectionIds.Should().BeEmpty();
    }

    [Fact]
    public async Task OnTickAsync_WhenNoConnections_ShouldReturnSuccess()
    {
        var f = RunnerFixture.Create();

        var runner = new CleanupDeadAgentConnectionsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.AgentConnectionService.DeletedConnectionIds.Should().BeEmpty();
    }

    [Fact]
    public async Task OnTickAsync_WhenConnectionIsPastDeadThreshold_ShouldDeleteIt()
    {
        var f = RunnerFixture.Create();
        f.AgentConnectionService.Connections.Add(StaleConnection(f.ClusterId, "stale-conn"));
        f.AgentConnectionService.Connections.Add(FreshConnection(f.ClusterId, "alive-conn"));

        var runner = new CleanupDeadAgentConnectionsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.AgentConnectionService.DeletedConnectionIds.Should().ContainSingle();
        f.AgentConnectionService.Connections.Should().ContainSingle(c => c.GetAgentConnectionId().Name == "alive-conn");
    }

    [Fact]
    public async Task OnTickAsync_WhenProtectedConnectionIsPastDeadThreshold_ShouldDeleteItSameAsUnprotected()
    {
        var f = RunnerFixture.Create();
        // Protection is about change-detection at bootstrap, not deletion timing — a protected
        // connection past the same threshold is just as eligible as an unprotected one.
        f.AgentConnectionService.Connections.Add(StaleConnection(f.ClusterId, "protected-conn", protect: true));

        var runner = new CleanupDeadAgentConnectionsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.AgentConnectionService.DeletedConnectionIds.Should().ContainSingle();
        f.AgentConnectionService.Connections.Should().BeEmpty();
    }

    [Fact]
    public async Task OnTickAsync_WhenProtectedConnectionIsRecentlyStale_ShouldNotDeleteIt()
    {
        var f = RunnerFixture.Create();
        // Same threshold applies regardless of protection — within it, not yet eligible.
        var recentProtected = new AgentConnectionRecord
        {
            ClusterId = f.ClusterId,
            Id = new AgentConnectionIdRecord(f.ClusterId, "recent-protected-conn").IdValue,
            LastHeartbeatAt = DateTime.UtcNow.AddMinutes(-2),
            FingerprintCreatedAt = DateTime.UtcNow.AddHours(-1),
            ProtectConnectionChanges = true,
        };
        f.AgentConnectionService.Connections.Add(recentProtected);

        var runner = new CleanupDeadAgentConnectionsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.AgentConnectionService.DeletedConnectionIds.Should().BeEmpty();
        f.AgentConnectionService.Connections.Should().ContainSingle(c => c.GetAgentConnectionId().Name == "recent-protected-conn");
    }

    [Fact]
    public async Task OnTickAsync_WhenConnectionIsRecentlyStale_ShouldNotDeleteIt()
    {
        var f = RunnerFixture.Create();
        // Heartbeat is just 2 minutes ago — well within the threshold.
        var recent = new AgentConnectionRecord
        {
            ClusterId = f.ClusterId,
            Id = new AgentConnectionIdRecord(f.ClusterId, "recent-conn").IdValue,
            LastHeartbeatAt = DateTime.UtcNow.AddMinutes(-2),
            FingerprintCreatedAt = DateTime.UtcNow.AddHours(-1),
        };
        f.AgentConnectionService.Connections.Add(recent);

        var runner = new CleanupDeadAgentConnectionsRunner(f.Worker.Object);
        await runner.OnTickAsync(CancellationToken.None);

        f.AgentConnectionService.DeletedConnectionIds.Should().BeEmpty();
    }

    [Theory]
    [InlineData(JobMasterConstants.StandaloneAgentConnName)]
    [InlineData(JobMasterConstants.MasterFallbackAgentConnName)]
    public async Task OnTickAsync_WhenReservedConnectionIsStale_ShouldNeverDeleteIt(string reservedName)
    {
        var f = RunnerFixture.Create();
        // Reserved connections are expected to sit dead for long stretches (standalone with no
        // standalone worker running, fallback with no fallback bucket active) — must never be deleted.
        f.AgentConnectionService.Connections.Add(StaleConnection(f.ClusterId, reservedName));

        var runner = new CleanupDeadAgentConnectionsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.AgentConnectionService.DeletedConnectionIds.Should().BeEmpty();
        f.AgentConnectionService.Connections.Should().ContainSingle(c => c.GetAgentConnectionId().Name == reservedName);
    }
}
