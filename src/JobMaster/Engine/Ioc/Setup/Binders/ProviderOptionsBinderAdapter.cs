using JobMaster.Configuration;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Sdk;

namespace JobMaster.Engine.Ioc.Setup.Binders;

/// <summary>Uses a provider's <see cref="IProviderOptionsBinder"/> where the engine binds JSON options.</summary>
internal sealed class ProviderOptionsBinderAdapter : IConnectionOptionsBinder
{
    private readonly IProviderOptionsBinder binder;

    public ProviderOptionsBinderAdapter(IProviderOptionsBinder binder)
    {
        this.binder = binder;
    }

    public string RepoType => binder.RepoType;

    public void SetOptions(IAgentConnectionProviderSelector selector, IDictionary<string, object> options)
        => binder.SetAgentOptions(ProviderConfiguration.From(selector), options);

    public void SetOptions(IClusterConfigSelector selector, IDictionary<string, object> options)
        => binder.SetClusterOptions(ProviderConfiguration.From(selector), options);
}
