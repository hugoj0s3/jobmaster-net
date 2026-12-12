namespace JobMaster.Sdk;

/// <summary>A cluster or agent connection being configured. A provider's configuration methods write to it.</summary>
public interface IProviderConfigTarget
{
    void SetRepoType(string repoType);

    void SetConnectionString(string connectionString);

    /// <summary>Sets a provider option, read back from <see cref="IProviderConnectionConfig.AdditionalConnConfig"/>.</summary>
    void SetConnectionValue(JobMasterNamespaceUniqueKey namespaceKey, string key, object value);
}

/// <summary>For a provider's configuration extension methods, which extend the public JobMaster selectors.</summary>
public static class ProviderConfiguration
{
    /// <summary>The configuration target behind a JobMaster selector.</summary>
    /// <exception cref="ArgumentException">The object isn't a JobMaster selector.</exception>
    public static IProviderConfigTarget From(object selector)
    {
        return selector as IProviderConfigTarget
               ?? throw new ArgumentException(
                   $"'{selector?.GetType().FullName}' isn't a JobMaster configuration selector, so a storage provider can't configure it.",
                   nameof(selector));
    }
}
