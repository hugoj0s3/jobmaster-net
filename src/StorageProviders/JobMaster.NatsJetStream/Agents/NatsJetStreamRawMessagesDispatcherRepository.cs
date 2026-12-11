using System.Collections.Concurrent;
using System.Threading;
using System.Text;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background;
using JobMaster.Engine.Ioc.Markups;
using JobMaster.Engine.Utils;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Nito.AsyncEx;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.NatsJetStream.Agents;

internal class NatsJetStreamRawMessagesDispatcherRepository : 
    JobMasterClusterAwareComponent, 
    IAgentRawMessagesDispatcherRepository
{
    private readonly IJobMasterLogger logger;
    
    protected NatsJSContext? jsContext = null!;
    
    protected string? streamName = null!;
    
    protected readonly ConcurrentDictionary<string, bool> ensuredConsumers = new();
    
    protected string agentConnectionId = null!;
    protected IProviderConnectionConfig config = null!;
    
    public NatsJetStreamRawMessagesDispatcherRepository(JobMasterClusterConnectionConfig clusterConnConfig, IJobMasterLogger logger) : base(clusterConnConfig)
    {
        this.logger = logger;
    }

    public string PushMessage(string fullBucketAddressId, string payload, DateTime referenceTime, string correlationId)
    {
        return AsyncContext.Run(() => PushMessageAsync(fullBucketAddressId, payload, referenceTime, correlationId));
    }

    public async Task<string> PushMessageAsync(string fullBucketAddressId, string payload, DateTime referenceTime, string correlationId)
    {
        logger.Debug($"Pushing message to bucket {fullBucketAddressId} correlationId {correlationId}");
        
        await EnsureStreamAsync();
        await EnsureConsumerAsync(fullBucketAddressId);
    
        var subject = GetSubjectName(fullBucketAddressId);
    
        return await DoPublishAsync(subject, payload, referenceTime, correlationId);
    }

    public async Task<IList<string>> BulkPushMessageAsync(string fullBucketAddressId, IList<(string payload, DateTime referenceTime, string correlationId)> messages)
    {
        await EnsureStreamAsync();
        var subject = GetSubjectName(fullBucketAddressId);

        // JetStream has no bulk-publish wire primitive -- every publish is its own
        // request/ack round trip -- so the win here is firing them concurrently instead of
        // awaiting each ack before starting the next, not batching in the SQL sense.
        var results = new string[messages.Count];
        var parallelOptions = new ParallelOptions
        {
            MaxDegreeOfParallelism = OperationThrottlerSettingsTemplateFactory.GetAgentMaxBatchSize(NatsJetStreamConstants.RepositoryTypeId),
        };
        await JobMasterParallelUtil.ForEachAsync(messages.Select((message, index) => (message, index)), parallelOptions,
            async (item, _) =>
            {
                var ((payload, referenceTime, correlationId), index) = item;
                results[index] = await DoPublishAsync(subject, payload, referenceTime, correlationId);
            });

        return results;
    }

    public Task<IList<RawMessageRecord>> PullMessagesAsync(string fullBucketAddressId, int numberOfJobs, DateTime? referenceTimeTo = null)
    {
        throw new NotSupportedException();
    }

    public Task<IList<RawMessageRecord>> LeaseMessagesAsync(string fullBucketAddressId, int numberOfJobs, TimeSpan lease)
    {
        throw new NotSupportedException();
    }

    public Task AckAsync(string fullBucketAddressId, IList<string> messageIds)
    {
        throw new NotSupportedException();
    }

    public Task UpdateBucketAsync(string fullBucketAddressId, IList<string> messageIds, string newFullBucketAddressId)
    {
        throw new NotSupportedException();
    }

    public Task CreateBucketIfNotExistsAsync(string fullBucketAddressId)
    {
        throw new NotSupportedException();
    }
    
    public async Task<bool> HasJobsAsync(string fullBucketAddressId)
    {
        await EnsureStreamAsync();
        await EnsureConsumerAsync(streamName!);
        
        var consumerName = GetConsumerName(streamName!);
        var consumer = await jsContext!.GetConsumerAsync(streamName!, consumerName);
            
        return consumer.Info.NumPending > 0;
    }

    public async Task CreateBucketAsync(string fullBucketAddressId)
    {
        EnsureNamesAreValid(fullBucketAddressId);
        await EnsureStreamAsync();
        await EnsureConsumerAsync(fullBucketAddressId);
    }
    

    private readonly object initializeLock = new();

    public bool IsInitialized { get; private set; }

    public void Initialize(string agentConnectionId, IProviderConnectionConfig config)
    {
        lock (initializeLock)
        {
            if (IsInitialized)
                throw new InvalidOperationException($"{GetType().Name} is already initialized.");

            this.agentConnectionId = agentConnectionId;
            this.config = config;
            (_, jsContext, streamName) = NatsJetStreamConnector.GetOrCreateConnection(agentConnectionId, config);
            IsInitialized = true;
        }
    }
    
    public async Task DestroyBucketAsync(string fullBucketAddressId)
    {
        await EnsureStreamAsync();
        
        var consumerName = GetConsumerName(fullBucketAddressId);
        try
        {
            // 1. Delete the consumer from the server.
            await jsContext!.DeleteConsumerAsync(streamName!, consumerName);
        }
        catch (NatsJSApiException)
        {
            // If nats does not exists anymore ignore.
            // TODO Log something 
        }

        // 2. Clear the local cache to keep the SDK in sync.
        ensuredConsumers.TryRemove(fullBucketAddressId, out _);
    }

    public bool IsPollingBased => false;
    public string AgentRepoTypeId => NatsJetStreamConstants.RepositoryTypeId;
    
    protected async Task EnsureStreamAsync()
    {
        await NatsJetStreamConnector.EnsureStreamAsync(agentConnectionId, config, logger);
    }
    
    private async Task<string> DoPublishAsync(string subject, string payload, DateTime referenceTime, string correlationId)
    {
        var headers = BuildHeaders(referenceTime, correlationId);
        var data = Encoding.UTF8.GetBytes(payload);
        var supposedId = headers[NatsJetStreamConstants.HeaderMessageId];

        const int maxAttempts = 3;
        int attempt = 0;
        while (true)
        {
            attempt++;
            try
            {
                using var pubCts = JobMasterRuntimeSingleton.Instance.StopControlFactory.ForOperation(CancellationToken.None, TimeSpan.FromSeconds(15));
                await jsContext!.PublishAsync(subject, data, headers: headers, cancellationToken: pubCts.Token);
                return supposedId!; 
            }
            catch (NatsJSTimeoutException ex)
            {
                if (attempt < maxAttempts)
                {
                    var jitter = JobMasterRandomUtil.GetInt(0, 200);
                    var backoffMs = Math.Min(400 * (1 << (attempt - 1)), 2500) + jitter;
                    logger.Error($"JetStream publish transient failure ({ex.GetType().Name}): '{ex.Message}'. Attempt {attempt}/{maxAttempts}. Retrying in {backoffMs}ms.");
                    await Task.Delay(backoffMs);
                    continue;
                }
                logger.Error($"JetStream publish failed after {attempt} attempts.", exception: ex);
                
                // Ambiguous outcome: throw special exception with supposed published id for dedup correlation.
                throw new PublishOutcomeUnknownException("Publish timed out; outcome unknown.", supposedPublishedId: supposedId!, ex);
            } 
            catch (Exception ex)
            {
                logger.Error($"JetStream publish failed after {attempt} attempts.", exception: ex);
                throw;
            }
        }
    }
    
    internal static NatsHeaders BuildHeaders(DateTime referenceTime, string correlationId)
    {
        var headers = new NatsHeaders
        {
            [NatsJetStreamConstants.HeaderCorrelationId] = correlationId,
            [NatsJetStreamConstants.HeaderReferenceTime] = referenceTime.ToUniversalTime().ToString("O"),
            [NatsJetStreamConstants.HeaderSignature] = NatsJetStreamConfigKey.NamespaceUniqueKey.ToString(),
            // Keep internal correlation id header
            [NatsJetStreamConstants.HeaderMessageId] = JobMasterRandomUtil.NewGuid4().ToString()
        };
        
        return headers;
    }

    // Centralized retry for JetStream publish with dedup heade
    
    private async Task EnsureConsumerAsync(string fullBucketAddressId)
    {
        // Check in-memory cache first to avoid NATS API overhead
        if (ensuredConsumers.ContainsKey(fullBucketAddressId)) return;

        await EnsureStreamAsync(); 
        
        await NatsJetStreamConnector.GetOrCreateConsumerAsync(agentConnectionId, config, fullBucketAddressId);
        
        // Update cache after successful consumer creation
        ensuredConsumers[fullBucketAddressId] = true;
    }
    
    private void EnsureNamesAreValid(string fullBucketAddressId)
    {
        var subjectName = GetSubjectName(fullBucketAddressId);
        var consumerName = GetConsumerName(streamName!);

        if (string.IsNullOrEmpty(subjectName) || subjectName.Length > 255)
        {
            throw new ArgumentException($"Invalid subject name: {subjectName}");
        }

        if (string.IsNullOrEmpty(consumerName) || consumerName.Length > 255)
        {
            throw new ArgumentException($"Invalid consumer name: {consumerName}");
        }
        
        if (string.IsNullOrEmpty(streamName) || streamName?.Length > 255)
        {
            throw new ArgumentException($"Invalid stream name: {streamName}");
        }
    }

    private string GetSubjectName(string fullBucketAddressId) => NatsJetStreamUtils.GetSubjectName(agentConnectionId, fullBucketAddressId);
    
    private string GetConsumerName(string steamName) => NatsJetStreamUtils.GetConsumerName(steamName);
}

