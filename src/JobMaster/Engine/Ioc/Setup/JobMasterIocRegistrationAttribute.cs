using JobMaster.Sdk.Reflection;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk;
using System.Reflection;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Reflection;
using JobMaster.Engine.Utils;

namespace JobMaster.Engine.Ioc.Setup;

/// <summary>
/// Marks a class as a JobMaster IoC registration module: the internal registration path, used by providers not yet on
/// <see cref="IJobMasterStorageProvider"/> (which is looked up first).
/// The class has these public static members (a provider that can't serve a role leaves its method out):
/// - string RepositoryType { get; }
/// - void RegisterForMaster(ClusterIocRegistration registration, string clusterId)
/// - void RegisterForAgent(ClusterIocRegistration registration, string clusterId)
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
        RegisterProviderExtensions(clusterIocRegistration, repositoryType, clusterId, RegisterForMasterMethod, "master",
            provider => provider.RegisterMaster(new MasterProviderBuilder(clusterIocRegistration, provider.RepoType)));
    }

    public static void RegisterProviderExtensionsForAgent(IClusterIocRegistration clusterIocRegistration, string repositoryType, string clusterId)
    {
        RegisterProviderExtensions(clusterIocRegistration, repositoryType, clusterId, RegisterForAgentMethod, "agent",
            provider => provider.RegisterAgent(new AgentProviderBuilder(clusterIocRegistration, provider.RepoType)));
    }

    private static void RegisterProviderExtensions(
        IClusterIocRegistration clusterIocRegistration,
        string repositoryType,
        string clusterId,
        string registerMethodName,
        string role,
        Action<IJobMasterStorageProvider> registerStorageProvider)
    {
        RepoTypeAndFingerprintUtil.ValidateSingleRepoTypeId(repositoryType);
        repositoryType = ProviderAssemblies.ToKnownRepositoryType(repositoryType);
        ProviderAssemblies.EnsureLoaded(repositoryType);

        var storageProvider = FindStorageProvider(repositoryType);
        if (storageProvider != null)
        {
            try
            {
                registerStorageProvider(storageProvider);
            }
            catch (Exception ex) when (ex is not InvalidOperationException)
            {
                throw new InvalidOperationException($"Failed to register services from {storageProvider.GetType().FullName}", ex);
            }

            return;
        }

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

    private static IJobMasterStorageProvider? FindStorageProvider(string repositoryType)
    {
        foreach (var type in typeof(IJobMasterStorageProvider).GetCachedConcreteTypesOf())
        {
            if (type.GetConstructor(Type.EmptyTypes) == null)
                continue;

            var provider = (IJobMasterStorageProvider)Activator.CreateInstance(type)!;
            RepoTypeAndFingerprintUtil.ValidateSingleRepoTypeId(provider.RepoType);
            if (provider.RepoType == repositoryType)
                return provider;
        }

        return null;
    }

    private static IEnumerable<Type> GetRegistrationTypes()
    {
        return TypeDiscovery.AllTypes()
            .Where(t => t.GetCachedAttribute<JobMasterIocRegistrationAttribute>() != null);
    }
}
