using JobMaster.Configuration;
using JobMaster.Serialization;
using JobMaster.Sdk.Abstractions;
using JobMaster.Sdk.Abstractions.Ioc.Definitions;
using JobMaster.Sdk.Abstractions.Ioc.Selectors;
using JobMaster.Sdk.Utils;
using Microsoft.Extensions.DependencyInjection;
using JobMaster.Engine.Serialization;

namespace JobMaster;

/// <summary>
/// Extension methods for registering JobMaster with the .NET dependency injection container.
/// </summary>
public static class AddJobMasterClusterExtensions
{
    /// <summary>
    /// Defines the serializer for message data values stored with <c>SetJson</c> and read with <c>GetJson</c> / <c>TryGetJson</c>.
    /// Call this before <see cref="AddJobMasterCluster(IServiceCollection, Action{IClusterConfigSelector})"/>.
    /// The default is <c>new <see cref="SystemTextJsonMessageSerializer"/>()</c>.
    /// <para>
    /// It applies to the whole process. Every process that schedules or runs these jobs must define the same
    /// serializer with the same settings. Values already stored aren't converted: to change serializer, use
    /// <see cref="DefineJobMasterMessageJsonSerializer(IServiceCollection, IJobMasterMessageJsonSerializer, IJobMasterMessageJsonSerializer[])"/>
    /// to keep reading them.
    /// </para>
    /// <para>
    /// <b>Security:</b> never let the JSON choose the type to create (Newtonsoft.Json: keep <c>TypeNameHandling</c>
    /// at <c>None</c>). Message data can be written by anyone who can schedule jobs or write to the job storage, and a
    /// crafted payload could run code on your workers. See <see cref="IJobMasterMessageJsonSerializer"/>.
    /// </para>
    /// </summary>
    /// <param name="services">The application service collection.</param>
    /// <param name="serializer">The custom serializer to register.</param>
    public static void DefineJobMasterMessageJsonSerializer(this IServiceCollection services, IJobMasterMessageJsonSerializer serializer)
    {
        JobMasterMessageJson.SetMessageSerializer(serializer);
    }

    /// <summary>
    /// Defines the serializer for message data values, like
    /// <see cref="DefineJobMasterMessageJsonSerializer(IServiceCollection, IJobMasterMessageJsonSerializer)"/>, and keeps
    /// reading values stored in other formats. Use it to change serializer without losing the values already stored.
    /// <para>
    /// Writes always use <paramref name="primary"/>. Reads try <paramref name="primary"/>, then each of
    /// <paramref name="fallbacks"/> in order, and return the first result that doesn't throw.
    /// </para>
    /// <para>
    /// A fallback is only tried when a serializer <b>throws</b>. A serializer that reads data in another format without
    /// throwing (for example, <c>System.Text.Json</c> reading camelCase JSON into PascalCase properties returns an object
    /// with empty properties) stops the chain with a wrong result. Every serializer except the last must reject data it
    /// doesn't own. For <see cref="SystemTextJsonMessageSerializer"/>, pass <c>rejectUnknownProperties: true</c>.
    /// </para>
    /// <para>
    /// To switch serializer without downtime, deploy in two steps: first every app with
    /// <c>DefineJobMasterMessageJsonSerializer(strictOldSerializer, newSerializer)</c> (still writing the old format,
    /// already reading the new one), then, once every app runs it,
    /// <c>DefineJobMasterMessageJsonSerializer(strictNewSerializer, oldSerializer)</c>.
    /// </para>
    /// </summary>
    /// <param name="services">The application service collection.</param>
    /// <param name="primary">Used for every write, and tried first on reads.</param>
    /// <param name="fallbacks">Tried in order on reads when the previous serializer throws.</param>
    public static void DefineJobMasterMessageJsonSerializer(
        this IServiceCollection services,
        IJobMasterMessageJsonSerializer primary,
        params IJobMasterMessageJsonSerializer[] fallbacks)
    {
        JobMasterMessageJson.SetMessageSerializer(new FallbackMessageJsonSerializer(primary, fallbacks));
    }

    /// <summary>
    /// Registers a JobMaster cluster with the specified cluster ID and configuration.
    /// Call this once per cluster during application startup.
    /// </summary>
    /// <param name="services">The application service collection.</param>
    /// <param name="clusterId">Unique identifier for this cluster (letters, digits, hyphens, underscores; max 25 chars).</param>
    /// <param name="configure">Fluent configuration delegate for the cluster.</param>
    public static IServiceCollection AddJobMasterCluster(this IServiceCollection services, string clusterId, Action<IClusterConfigSelector> configure)
    {
        if (services == null) throw new ArgumentNullException(nameof(services));
        if (configure == null) throw new ArgumentNullException(nameof(configure));

        if (!JobMasterStringUtils.IsValidForSegment(clusterId, 25))
        {
            throw new ArgumentException($"ClusterId {clusterId} is not valid for segment. It must be between 1 and 25 characters long and contain only letters, numbers, hyphens, and underscores.");
        }

        var builder = ClusterConfigSelectorAdvancedFactory.Create(clusterId, services);
        configure(builder);

        // The default, unless DefineJobMasterMessageJsonSerializer set one first.
        JobMasterMessageJson.SetMessageSerializerIfNotSet(new SystemTextJsonMessageSerializer());

        builder.Finish();

        return services;
    }

    /// <summary>
    /// Registers a JobMaster cluster using the cluster ID from configuration.
    /// Use this overload when the cluster ID is defined inside the <paramref name="configure"/> delegate
    /// via <c>ClusterId(...)</c>, or when running a single unnamed cluster.
    /// </summary>
    /// <param name="services">The application service collection.</param>
    /// <param name="configure">Fluent configuration delegate for the cluster.</param>
    public static IServiceCollection AddJobMasterCluster(this IServiceCollection services, Action<IClusterConfigSelector> configure)
    {
        if (services == null) throw new ArgumentNullException(nameof(services));
        if (configure == null) throw new ArgumentNullException(nameof(configure));

        var builder = ClusterConfigSelectorAdvancedFactory.Create(null, services);
        configure(builder);

        // The default, unless DefineJobMasterMessageJsonSerializer set one first.
        JobMasterMessageJson.SetMessageSerializerIfNotSet(new SystemTextJsonMessageSerializer());

        builder.Finish();

        return services;
    }

}
