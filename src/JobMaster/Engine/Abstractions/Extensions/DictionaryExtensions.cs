using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk;

namespace JobMaster.Engine.Abstractions.Extensions;

internal static class DictionaryExtensions
{
    internal static JobMasterConfigDictionary? ToJobMasterConfigDictionary(this IDictionary<string, object>? dictionary)
    {
        if (dictionary is null)
        {
            return null;
        }
        
        return new JobMasterConfigDictionary(dictionary);
    }
}