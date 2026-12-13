using JobMaster.Engine.Background;
using JobMaster.Sdk;

namespace JobMaster.Engine.Abstractions;

internal static class JobMasterRuntimeSingleton
{
    private static IJobMasterRuntime? _instance;
    public static IJobMasterRuntime Instance => _instance ??= new JobMasterRuntime();
}
