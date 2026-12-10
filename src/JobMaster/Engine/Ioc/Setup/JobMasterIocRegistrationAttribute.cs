using System.Reflection;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Reflection;
using JobMaster.Engine.Utils;

namespace JobMaster.Engine.Ioc.Setup;

/// <summary>
/// Marks a class as a JobMaster IoC registration module.
/// The class must implement two static methods:
/// - public static string RepositoryType { get; }
/// - public static void RegisterForMaster(IServiceCollection services)
/// - public static void RegisterForAgent(IServiceCollection services)
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
internal sealed class JobMasterIocRegistrationAttribute : Attribute
{
    private const string RepositoryTypeProperty = "RepositoryType";
    private const string RegisterForMasterMethod = "RegisterForMaster";
    private const string RegisterForAgentMethod = "RegisterForAgent";

    /// <summary>
    /// Registers all services from modules matching the specified repository type
    /// </summary>
    public static void RegisterProviderExtensionsForMaster(IClusterIocRegistration clusterIocRegistration, string repositoryType, string clusterId)
    {
        RegisterProviderExtensions(clusterIocRegistration, repositoryType, clusterId, RegisterForMasterMethod, "master");
    }

    public static void RegisterProviderExtensionsForAgent(IClusterIocRegistration clusterIocRegistration, string repositoryType, string clusterId)
    {
        RegisterProviderExtensions(clusterIocRegistration, repositoryType, clusterId, RegisterForAgentMethod, "agent");
    }

    private static void RegisterProviderExtensions(
        IClusterIocRegistration clusterIocRegistration,
        string repositoryType,
        string clusterId,
        string registerMethodName,
        string role)
    {
        RepoTypeAndFingerprintUtil.ValidateSingleRepoTypeId(repositoryType);
        repositoryType = ProviderAssemblies.ToKnownRepositoryType(repositoryType);
        ProviderAssemblies.EnsureLoaded(repositoryType);

        var providerFound = false;
        var registered = 0;
        foreach (var type in GetRegistrationTypes())
        {
            try
            {
                // Check repository type
                var repoTypeProp = type.GetProperty(RepositoryTypeProperty,
                    BindingFlags.Public | BindingFlags.Static);

                var candidateRepoType = repoTypeProp?.GetValue(null)?.ToString();
                if (!string.IsNullOrEmpty(candidateRepoType))
                {
                    RepoTypeAndFingerprintUtil.ValidateSingleRepoTypeId(candidateRepoType!);
                }

                if (candidateRepoType != repositoryType)
                    continue;

                providerFound = true;

                // Invoke the appropriate registration method
                var method = type.GetMethod(registerMethodName,
                    BindingFlags.Public | BindingFlags.Static);

                if (method == null)
                    continue;

                method.Invoke(null, new object[] { clusterIocRegistration, clusterId });
                registered++;
            }
            catch (Exception ex) when (ex is not InvalidOperationException)
            {
                throw new InvalidOperationException(
                    $"Failed to register services from {type.FullName}", ex);
            }
        }

        if (registered == 0)
        {
            throw new InvalidOperationException(providerFound
                ? $"The '{repositoryType}' provider can't be used as {role} (cluster '{clusterId}')."
                : $"No JobMaster provider found for repository type '{repositoryType}' (cluster '{clusterId}'). " +
                  ProviderAssemblies.MissingProviderHint(repositoryType));
        }
    }

    private static IEnumerable<Type> GetRegistrationTypes()
    {
        return TypeDiscovery.AllTypes()
            .Where(t => t.GetCachedAttribute<JobMasterIocRegistrationAttribute>() != null);
    }
}
