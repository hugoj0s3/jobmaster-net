namespace JobMaster.Sdk;

/// <summary>Where a provider stores data: its repository type, connection string and provider options.</summary>
public interface IProviderConnectionConfig
{
    string RepositoryTypeId { get; }
    string ConnectionString { get; }

    /// <summary>Provider options, such as a table prefix; each provider uses its own <see cref="JobMasterNamespaceUniqueKey"/>.</summary>
    JobMasterConfigDictionary AdditionalConnConfig { get; }
}

/// <summary>A cluster's master storage.</summary>
public interface IClusterConnectionConfig : IProviderConnectionConfig
{
    string ClusterId { get; }
}
