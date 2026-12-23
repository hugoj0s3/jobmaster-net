using JobMaster.RavenDB.Connections;
using JobMaster.Sdk;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk.Utils;
using Raven.Client;
using Raven.Client.Documents;

namespace JobMaster.RavenDB.Master;

/// <summary>
/// RavenDB has no "current time" query: this writes a small document and reads the <c>@last-modified</c> the server
/// stamps on it with its own clock. One document per process and cluster, overwritten on each call, expiring after a
/// day.
/// </summary>
internal sealed class RavenDbMasterClockRepository : JobMasterClusterAwareRepository, IMasterClockRepository
{
    private const string Collection = "ClockProbes";
    private static readonly TimeSpan ProbeExpiry = TimeSpan.FromDays(1);

    private readonly IDocumentStore store;
    private readonly string documentId;

    public RavenDbMasterClockRepository(
        IClusterConnectionConfig clusterConnectionConfig,
        IRavenDbDocumentStoreManager storeManager) : base(clusterConnectionConfig)
    {
        store = storeManager.GetOrCreateStore(clusterConnectionConfig.ConnectionString, clusterConnectionConfig.GetCertificate(), clusterConnectionConfig.GetRequestTimeout(), clusterConnectionConfig.GetPooledConnectionLifetime(), clusterConnectionConfig.GetPooledConnectionIdleTimeout());
        documentId = RavenDbDocumentNaming.DocumentId(clusterConnectionConfig, Collection, JobMasterRandomUtil.NewGuid4().ToString("N"));
    }

    public override string MasterRepoTypeId => RavenDbRepositoryConstants.RepoType;

    public async Task<DateTime> GetUtcNowAsync()
    {
        using var session = store.OpenAsyncSession();
        var probe = new RavenDbClockProbeDocument { ClusterId = ClusterConnConfig.ClusterId };
        await session.StoreAsync(probe, documentId);

        var metadata = session.Advanced.GetMetadataFor(probe);
        metadata[Constants.Documents.Metadata.Collection] = RavenDbDocumentNaming.CollectionName(ClusterConnConfig, Collection);
        metadata[Constants.Documents.Metadata.Expires] = DateTime.UtcNow.Add(ProbeExpiry);

        await session.SaveChangesAsync();

        var lastModified = session.Advanced.GetLastModifiedFor(probe);
        if (lastModified == null)
        {
            throw new InvalidOperationException($"RavenDB returned no {Constants.Documents.Metadata.LastModified} for document '{documentId}'.");
        }

        return DateTime.SpecifyKind(lastModified.Value.ToUniversalTime(), DateTimeKind.Utc);
    }

    private sealed class RavenDbClockProbeDocument
    {
        public string ClusterId { get; set; } = string.Empty;
    }
}
