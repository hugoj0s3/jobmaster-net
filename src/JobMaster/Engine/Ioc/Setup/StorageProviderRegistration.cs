using JobMaster.Sdk.Reflection;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Reflection;
using JobMaster.Engine.Utils;

namespace JobMaster.Engine.Ioc.Setup;

/// <summary>
/// Finds the <see cref="IMasterStorageProvider"/> or <see cref="IAgentStorageProvider"/> for a repo type and lets it
/// register a cluster's services.
/// </summary>
internal static class StorageProviderRegistration
{
    public static void RegisterMaster(IClusterIocRegistration clusterIocRegistration, string repoType, string clusterId)
    {
        var provider = FindRequired<IMasterStorageProvider>(repoType, clusterId, "master storage");
        Register(provider, () => provider.RegisterMaster(new MasterProviderBuilder(clusterIocRegistration, provider.RepoType)));
    }

    public static void RegisterAgent(IClusterIocRegistration clusterIocRegistration, string repoType, string clusterId)
    {
        var provider = FindRequired<IAgentStorageProvider>(repoType, clusterId, "an agent connection");
        Register(provider, () => provider.RegisterAgent(new AgentProviderBuilder(clusterIocRegistration, provider.RepoType)));
    }

    private static void Register(IJobMasterStorageProvider provider, Action register)
    {
        try
        {
            register();
        }
        catch (Exception ex) when (ex is not InvalidOperationException)
        {
            throw new InvalidOperationException($"Failed to register services from {provider.GetType().FullName}", ex);
        }
    }

    private static TRole FindRequired<TRole>(string repoType, string clusterId, string use)
        where TRole : class, IJobMasterStorageProvider
    {
        RepoTypeAndFingerprintUtil.ValidateSingleRepoTypeId(repoType);
        repoType = ProviderAssemblies.ToKnownRepositoryType(repoType);
        ProviderAssemblies.EnsureLoaded(repoType);

        var providers = Find(repoType);
        var forRole = providers.OfType<TRole>().ToList();

        if (forRole.Count > 1)
        {
            throw new InvalidOperationException(
                $"More than one JobMaster provider can be used as {use} for repository type '{repoType}' (cluster '{clusterId}'): " +
                string.Join(", ", forRole.Select(p => p.GetType().FullName)) + ".");
        }

        if (forRole.Count == 1)
        {
            return forRole[0];
        }

        if (providers.Count > 0)
        {
            throw new InvalidOperationException($"The '{repoType}' provider can't be used as {use} (cluster '{clusterId}').");
        }

        throw new InvalidOperationException(
            $"No JobMaster provider found for repository type '{repoType}' (cluster '{clusterId}'). " +
            ProviderAssemblies.MissingProviderHint(repoType));
    }

    private static List<IJobMasterStorageProvider> Find(string repoType)
    {
        var found = new List<IJobMasterStorageProvider>();
        foreach (var type in typeof(IJobMasterStorageProvider).GetCachedConcreteTypesOf())
        {
            if (type.GetConstructor(Type.EmptyTypes) == null)
                continue;

            var provider = (IJobMasterStorageProvider)Activator.CreateInstance(type)!;
            RepoTypeAndFingerprintUtil.ValidateSingleRepoTypeId(provider.RepoType);
            if (provider.RepoType == repoType)
                found.Add(provider);
        }

        return found;
    }
}
