using JobMaster.Extensibility;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Cronos;

/// <summary>Registers Cronos cron expressions with JobMaster.</summary>
public static class JobMasterCronosServiceCollectionExtensions
{
    /// <summary>
    /// Registers the Cronos recurrence compiler (<see cref="CronosExprCompiler.TypeId"/>). Unlike the built-in
    /// <c>TimeSpanInterval</c>/<c>NaturalCron</c> compilers, Cronos ships as a separate package and isn't registered
    /// until you call this (see <see cref="RecurrenceExprCompilers"/>). Call it before <c>AddJobMasterCluster</c>, in every
    /// app that schedules or runs Cronos schedules.
    /// </summary>
    public static IServiceCollection AddJobMasterCronos(this IServiceCollection services)
    {
        RecurrenceExprCompilers.Register(new CronosExprCompiler());
        return services;
    }
}
