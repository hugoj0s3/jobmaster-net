using System.Text.Json.Serialization;

namespace JobMaster.Sdk.Models;

/// <summary>
/// An agent connection's id: its cluster and name, stored as <c>cluster:name</c> (<see cref="IdValue"/>). Whether the
/// cluster is configured and ready is an engine check (<c>SdkAgentConnectionIdRecordExtensions.IsValid</c>).
/// </summary>
public sealed class AgentConnectionIdRecord
{
    [JsonInclude]
    public string Name { get; internal set; } = null!;

    [JsonInclude]
    public string ClusterId { get; internal set; } = null!;

    public string IdValue => $"{ClusterId}:{Name}";

    public AgentConnectionIdRecord(string clusterId, string name)
    {
        ClusterId = clusterId;
        Name = name;
    }

    [JsonConstructor]
    internal AgentConnectionIdRecord()
    {
    }

    public AgentConnectionIdRecord(string id)
    {
        var parts = id.Split(':');
        if (parts.Length != 2)
        {
            throw new ArgumentException($"Invalid agent connection ID: {id}");
        }

        ClusterId = parts[0];
        Name = parts[1];
    }

    public override string ToString()
    {
        return IdValue;
    }
}
