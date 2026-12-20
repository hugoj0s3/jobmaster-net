using JobMaster.Extensibility;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.NCrontab;

/// <summary>Registers NCrontab cron expressions with JobMaster.</summary>
public static class JobMasterNCrontabServiceCollectionExtensions
{
    /// <summary>
    /// Registers the NCrontab recurrence compiler (<see cref="NCrontabExprCompiler.TypeId"/>). Unlike the built-in
    /// <c>TimeSpanInterval</c>/<c>NaturalCron</c> compilers, NCrontab ships as a separate package and isn't registered
    /// until you call this (see <see cref="RecurrenceExprCompilers"/>). Call it before <c>AddJobMasterCluster</c>, in every
    /// app that schedules or runs NCrontab schedules.
    /// </summary>
    public static IServiceCollection AddJobMasterNCrontab(this IServiceCollection services)
    {
        RecurrenceExprCompilers.Register(new NCrontabExprCompiler());
        return services;
    }
}
