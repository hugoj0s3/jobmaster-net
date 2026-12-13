using System.Reflection;
using System.Runtime.CompilerServices;
using JobMaster.Engine.Abstractions;

namespace JobMaster.UnitTests;

internal static class TestRuntimeSetup
{
    /// <summary>
    /// Unit tests run against a started <see cref="FakeRuntime"/> as the process-wide runtime; the real one
    /// is never started here, and code such as the throttler factories reads <c>Started</c> from the singleton.
    /// </summary>
    [ModuleInitializer]
    internal static void UseFakeRuntime()
    {
        typeof(JobMasterRuntimeSingleton)
            .GetField("_instance", BindingFlags.NonPublic | BindingFlags.Static)!
            .SetValue(null, new FakeRuntime());
    }
}
