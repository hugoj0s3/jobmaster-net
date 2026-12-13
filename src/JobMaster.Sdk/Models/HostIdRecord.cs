using JobMaster.Sdk.Utils;
using System.Text.Json.Serialization;

namespace JobMaster.Sdk.Models;

public class HostIdRecord
{
    public HostIdRecord(string clusterId, string hostDisplayName)
    {
        ClusterId = clusterId;
        HostDisplayName = hostDisplayName;
        HostNameSanitized = JobMasterStringUtils.SanitizeForSegment(hostDisplayName, 63);
        
        InstanceId = JobMasterIdGenUtil.NewShortId();
    }
    
    [JsonConstructor]
    internal HostIdRecord()
    {
    }
    
    [JsonInclude]
    public string HostDisplayName { get; internal set; } = null!;
    
    [JsonInclude]
    public string HostNameSanitized { get; internal set; } = null!;
    
    [JsonInclude]
    public string ClusterId { get; internal set; } = null!;
    
    [JsonInclude]
    public string InstanceId { get; internal set; } = null!;
    
    [JsonInclude]
    public string IdValue => $"{ClusterId}:{HostNameSanitized}:{InstanceId}";
    
    public static HostIdRecord Recover(string hostDisplayName, string idValue)
    {
        var parts = idValue.Split(':');
        if (parts.Length != 3)
            throw new ArgumentException("Invalid host id value");
        
        var result = new HostIdRecord()
        {
            ClusterId = parts[0],
            HostNameSanitized = parts[1],
            InstanceId =  parts[2],
            HostDisplayName =  hostDisplayName
        };
        
        return result;
    }

    public bool IsValid()
    {
       return !string.IsNullOrEmpty(ClusterId) && !string.IsNullOrEmpty(HostNameSanitized) && !string.IsNullOrEmpty(InstanceId);
    }
}

/// <summary>Checks for a <see cref="HostIdRecord"/>.</summary>
public static class SdkHostIdRecords
{
    public static bool IsNotNullAndValid(this HostIdRecord? hostId)
    {
        return hostId != null && hostId.IsValid();
    }
}
