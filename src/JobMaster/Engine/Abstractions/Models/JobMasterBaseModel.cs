using JobMaster.Sdk.Utils;
using System.Text.Json.Serialization;
using JobMaster.Engine.Utils;

namespace JobMaster.Engine.Abstractions.Models;

internal abstract class JobMasterBaseModel
{
    [JsonInclude]
    public string ClusterId { get; protected set; } = string.Empty;

    protected JobMasterBaseModel(string clusterId)
    {
        ClusterId = clusterId;
    }
    
    protected JobMasterBaseModel() {}
    
    public virtual bool IsValid() => JobMasterStringUtils.IsValidForSegment(ClusterId);
}