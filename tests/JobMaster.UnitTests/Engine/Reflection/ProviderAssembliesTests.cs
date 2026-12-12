using JobMaster.Sdk;
using JobMaster.Sdk.Reflection;
using System.Reflection;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Ioc.Setup;
using JobMaster.Engine.Reflection;
using JobMaster.Engine.Utils;
using Moq;

namespace JobMaster.UnitTests.Engine.Reflection;

public class ProviderAssembliesTests
{
    public static TheoryData<string, string> Providers()
    {
        var data = new TheoryData<string, string>();
        foreach (var (repositoryType, assemblyName) in ProviderAssemblies.AssemblyNameByRepositoryType)
        {
            data.Add(repositoryType, assemblyName);
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Providers))]
    public void AssemblyNameByRepositoryType_MatchesTheProviderRegistration(string repositoryType, string assemblyName)
    {
        var assembly = Assembly.Load(new AssemblyName(assemblyName));

        var registeredRepoTypes = assembly.GetTypes()
            .Where(t => !t.IsAbstract && typeof(IJobMasterStorageProvider).IsAssignableFrom(t))
            .Select(t => ((IJobMasterStorageProvider)Activator.CreateInstance(t)!).RepoType);

        registeredRepoTypes.Should().Contain(repositoryType);
    }

    [Fact]
    public void EnsureLoaded_WhenUnknown_DoesNothing()
    {
        var act = () => ProviderAssemblies.EnsureLoaded("NotAProvider");

        act.Should().NotThrow();
    }

    [Fact]
    public void RegisterMaster_WhenNoProviderMatches_Throws()
    {
        var act = () => StorageProviderRegistration.RegisterMaster(
            Mock.Of<IClusterIocRegistration>(), "NotAProvider", "c1");

        act.Should().Throw<InvalidOperationException>()
            .WithMessage("No JobMaster provider found*'NotAProvider'*'c1'*Postgres*");
    }

    [Theory]
    [MemberData(nameof(Providers))]
    public void ToKnownRepositoryType_AnyCasing_ReturnsTheBuiltInCasing(string repositoryType, string _)
    {
        ProviderAssemblies.ToKnownRepositoryType(repositoryType.ToLowerInvariant()).Should().Be(repositoryType);
        ProviderAssemblies.ToKnownRepositoryType(repositoryType.ToUpperInvariant()).Should().Be(repositoryType);
        ProviderAssemblies.ToKnownRepositoryType(repositoryType).Should().Be(repositoryType);
    }

    [Fact]
    public void ToKnownRepositoryType_WhenNotBuiltIn_ReturnsItUnchanged()
    {
        // A third-party provider keeps its own exact name.
        ProviderAssemblies.ToKnownRepositoryType("myCustomProvider").Should().Be("myCustomProvider");
    }

    [Fact]
    public void FormatHybridRepoType_AnyCasing_UsesTheBuiltInCasing()
    {
        ProviderAssemblies.FormatHybridRepoType("natsjetstream", "RAVENDB").Should().Be("hybrid:NatsJetStream&&RavenDB");
    }

    [Fact]
    public void RegisterMaster_WhenTheProviderIsAgentOnly_Throws()
    {
        var act = () => StorageProviderRegistration.RegisterMaster(
            Mock.Of<IClusterIocRegistration>(), "NatsJetStream", "c1");

        act.Should().Throw<InvalidOperationException>()
            .WithMessage("The 'NatsJetStream' provider can't be used as master storage (cluster 'c1').");
    }

    [Fact]
    public void RegisterAgent_WhenNoProviderMatches_Throws()
    {
        var act = () => StorageProviderRegistration.RegisterAgent(
            Mock.Of<IClusterIocRegistration>(), "NotAProvider", "c1");

        act.Should().Throw<InvalidOperationException>()
            .WithMessage("No JobMaster provider found*'NotAProvider'*'c1'*");
    }

    [Theory]
    [InlineData(typeof(IMasterStorageProvider), "Postgres", true)]
    [InlineData(typeof(IAgentStorageProvider), "Postgres", true)]
    [InlineData(typeof(IMasterStorageProvider), "NatsJetStream", false)]
    [InlineData(typeof(IAgentStorageProvider), "NatsJetStream", true)]
    public void Providers_ImplementTheRolesTheySupport(Type role, string repoType, bool supported)
    {
        ProviderAssemblies.EnsureLoaded(repoType);

        var provider = typeof(IJobMasterStorageProvider).GetCachedConcreteTypesOf()
            .Select(t => (IJobMasterStorageProvider)Activator.CreateInstance(t)!)
            .Single(p => p.RepoType == repoType);

        role.IsInstanceOfType(provider).Should().Be(supported);
    }
}
