using JobMaster.Sdk.Utils;
using System.Collections.Concurrent;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;
using JobMaster.Engine.Models;

namespace JobMaster.Engine.Abstractions.Config;

internal class JobMasterClusterConnectionConfig : IClusterConnectionConfig
{
    private static readonly object StaticLock = new();
    private readonly object InstanceLock = new();
    
    private static readonly ISet<JobMasterClusterConnectionConfig> ClusterConfigs = new HashSet<JobMasterClusterConnectionConfig>();
    
    public static JobMasterClusterConnectionConfig? Default
    {
        get
        {
            return DefaultConfig;
        }
        private set
        {
            lock (StaticLock)
            {
                DefaultConfig = value;
            }
        }
    }

    private static JobMasterClusterConnectionConfig? DefaultConfig;
    
    private JobMasterClusterConnectionConfig(string clusterId, string repositoryTypeId, string connectionString) 
    {
        ClusterId = clusterId;
        RepoType = repositoryTypeId;
        ConnectionString = connectionString;
    }
    
    private ConcurrentDictionary<string, JobMasterAgentConnectionConfig> AgentConnectionConfigs { get; }
        = new(StringComparer.OrdinalIgnoreCase);
    
    public JobMasterConfigDictionary AdditionalConnConfig { get; private set; } = new ();
    
    public static int ClusterCount
    {
        get
        {
            return ClusterConfigs.Count;
        }
    }
    
    public string ClusterId { get;  }
    public string ConnectionString { get; private set; }
    public string RepoType { get; private set; }
    
    public Action<LogRecord>? MirrorLog { get; private set; }
    
    public bool IsReady { get; private set; }

    private readonly HashSet<JobPriority> _disabledPriorities = new HashSet<JobPriority>();

    public bool IsPriorityDisabled(JobPriority priority) => _disabledPriorities.Contains(priority);
    bool IClusterConnectionConfig.IsPriorityDisabled(JobRecordPriority priority) => IsPriorityDisabled(priority.ToPublic());

    public void SetDisabledPriorities(ISet<JobPriority> priorities) => _disabledPriorities.UnionWith(priorities);

    public void SetMirrorLog(Action<LogRecord>? mirrorLog)
    {
        MirrorLog = mirrorLog;
    }

    public JobMasterRetrySettings RetrySettings { get; private set; } = JobMasterRetrySettings.BuiltIn;

    public void SetRetrySettings(JobMasterRetrySettings retrySettings)
    {
        RetrySettings = retrySettings;
    }

    public void AddAgentConnectionString(
        string name,
        string connectionString,
        string repositoryTypeId,
        JobMasterConfigDictionary? additionalConnConfig = null)
    {
        lock (InstanceLock)
        {
            EnsureAgentConnectionCanBeAdded(name);

            if (string.IsNullOrEmpty(connectionString))
            {
                throw new ArgumentException("Connection string cannot be null or empty.", nameof(connectionString));
            }
            
            var agentConnConfig = JobMasterAgentConnectionConfig.NewSingle(this.ClusterId, name, connectionString, repositoryTypeId, additionalConnConfig);
            var id = agentConnConfig.Id;
            AgentConnectionConfigs[id] = agentConnConfig;
        }
    }

    public void AddHybridAgentConnectionConfig(
        string name,
        string transportConnectionString,
        string transportRepositoryTypeId,
        JobMasterConfigDictionary? transportAdditionalConnConfig,
        string executionConnectionString,
        string executionRepositoryTypeId,
        JobMasterConfigDictionary? executionAdditionalConnConfig)
    {
        lock (InstanceLock)
        {
            EnsureAgentConnectionCanBeAdded(name);

            if (string.IsNullOrEmpty(transportConnectionString))
            {
                throw new ArgumentException("Transport connection string cannot be null or empty.", nameof(transportConnectionString));
            }

            if (string.IsNullOrEmpty(executionConnectionString))
            {
                throw new ArgumentException("Execution connection string cannot be null or empty.", nameof(executionConnectionString));
            }

            var transportConfig = new JobMasterAgentProviderConfig(
                transportRepositoryTypeId,
                transportConnectionString,
                transportAdditionalConnConfig);

            var executionConfig = new JobMasterAgentProviderConfig(
                executionRepositoryTypeId,
                executionConnectionString,
                executionAdditionalConnConfig);

            var hybridConfig = JobMasterAgentConnectionConfig.NewHybrid(
                this.ClusterId,
                name,
                transportConfig,
                executionConfig);

            AgentConnectionConfigs[hybridConfig.Id] = hybridConfig;
        }
    }

    public JobMasterAgentConnectionConfig AddStandaloneAgentConnectionString()
    {
        lock (InstanceLock)
        {
            var agentConnConfig = JobMasterAgentConnectionConfig.NewSingle(
                this.ClusterId,
                JobMasterConstants.StandaloneAgentConnName,
                this.ConnectionString,
                this.RepoType,
                this.AdditionalConnConfig);

            AgentConnectionConfigs[agentConnConfig.Id] = agentConnConfig;

            return agentConnConfig;
        }
    }

    public JobMasterAgentConnectionConfig AddMasterFallbackAgentConnectionString()
    {
        lock (InstanceLock)
        {
            var agentConnConfig = JobMasterAgentConnectionConfig.NewSingle(
                this.ClusterId,
                JobMasterConstants.MasterFallbackAgentConnName,
                this.ConnectionString,
                this.RepoType,
                this.AdditionalConnConfig);

            AgentConnectionConfigs[agentConnConfig.Id] = agentConnConfig;

            return agentConnConfig;
        }
    }
    
    public void SetJobMasterConfigDictionary(JobMasterConfigDictionary config)
    {
        lock (InstanceLock)
        {
            if (IsReady)
            {
                throw new InvalidOperationException("Cannot modify configuration while the cluster is active and running.");
            }
            
            AdditionalConnConfig = config;
        }
    }

    public JobMasterAgentConnectionConfig? TryGetAgentConnectionConfig(string idOrName)
    {
        var id = $"{ClusterId}:{idOrName}";
        if (!AgentConnectionConfigs.TryGetValue(id, out var agentConnectionString) && 
            !AgentConnectionConfigs.TryGetValue(idOrName, out agentConnectionString))
        {
            if (string.Equals(JobMasterConstants.StandaloneAgentConnName, idOrName, StringComparison.OrdinalIgnoreCase) ||
                string.Equals($"{ClusterId}:{JobMasterConstants.StandaloneAgentConnName}", idOrName, StringComparison.OrdinalIgnoreCase))
            {
                return AddStandaloneAgentConnectionString();
            }

            if (string.Equals(JobMasterConstants.MasterFallbackAgentConnName, idOrName, StringComparison.OrdinalIgnoreCase) ||
                string.Equals($"{ClusterId}:{JobMasterConstants.MasterFallbackAgentConnName}", idOrName, StringComparison.OrdinalIgnoreCase))
            {
                return AddMasterFallbackAgentConnectionString();
            }

            return null;
        }
            
        return agentConnectionString;
    }
    
    public JobMasterAgentConnectionConfig GetAgentConnectionConfig(string idOrName) 
    {
        var agentConnectionString = TryGetAgentConnectionConfig(idOrName);
        if (agentConnectionString == null)
        {
            throw new KeyNotFoundException($"Agent connection string '{idOrName}' not found.");
        }
        
        return agentConnectionString;
    }

    IAgentConnectionConfig IClusterConnectionConfig.GetAgentConnectionConfig(string idOrName) => GetAgentConnectionConfig(idOrName);
    
    public IList<JobMasterAgentConnectionConfig> GetAllAgentConnectionConfigs()
    {
        return AgentConnectionConfigs.Values.ToList();
    }

    public IList<JobMasterAgentProviderConfig> GetAllAgentProviderConfigs()
    {
        // Reference-distinct: a non-hybrid connection's transport and execution are the same instance.
        return AgentConnectionConfigs.Values
            .SelectMany(c => new[] { c.TransportConfig, c.ExecutionConfig })
            .Distinct()
            .ToList();
    }
    
    public void MarkAsReady()
    {
        lock (InstanceLock)
        {
            IsReady = true;
            
            AdditionalConnConfig.LockChanges();
            
            foreach (var providerConfig in GetAllAgentProviderConfigs())
            {
                providerConfig.AdditionalConnConfig.LockChanges();
            }
        }
    }

    public override bool Equals(object? other)
    {
        if (other is null)
        {
            return false;
        }
        
        if (other is JobMasterClusterConnectionConfig clusterConfig)
        {
            return string.Equals(ClusterId, clusterConfig.ClusterId, StringComparison.OrdinalIgnoreCase);
        }
        
        return false;
    }
    
    public override int GetHashCode()
    {
        return StringComparer.OrdinalIgnoreCase.GetHashCode(ClusterId);
    }
    
    
    public static JobMasterClusterConnectionConfig Create(string clusterId, string repositoryTypeId, string connectionString, bool isDefault = false)
    {
        if (!JobMasterStringUtils.IsValidForId(clusterId))
            throw new ArgumentException($"Invalid cluster ID format. Only letters, numbers, underscore (_), hyphen (-), and dot (.) are allowed. Received: '{clusterId}'", nameof(clusterId));

        lock (StaticLock)
        {
            if (TryGet(clusterId, includeNotReady: true) != null)
            {
                throw new ArgumentException($"Cluster ID '{clusterId}' already exists.", nameof(clusterId));
            }

            var config = new JobMasterClusterConnectionConfig(clusterId, repositoryTypeId, connectionString);

            ClusterConfigs.Add(config);

            if (isDefault)
            {
                DefaultConfig = config;
            }

            return config;
        }
    }
    
    public static JobMasterClusterConnectionConfig? TryGet(string clusterId, bool includeNotReady = false)
    {
        return ClusterConfigs
            .Where(c => includeNotReady || c.IsReady)
            .FirstOrDefault(c => string.Equals(c.ClusterId, clusterId, StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>
    /// The configured cluster's own <see cref="ClusterId"/> (its registered casing) for a case-insensitive match,
    /// or <paramref name="clusterId"/> unchanged when no cluster matches. Cluster ids are looked up ignoring case,
    /// but what gets stored (jobs, schedules, lock keys, static schedule ids) must always use the configured casing.
    /// </summary>
    internal static string ToConfiguredClusterId(string clusterId)
    {
        return TryGet(clusterId, includeNotReady: true)?.ClusterId ?? clusterId;
    }

    public static JobMasterClusterConnectionConfig Get(string clusterId, bool includeNotReady = false)
    {
        var config = TryGet(clusterId, includeNotReady);
        if (config == null)
        {
            throw new KeyNotFoundException($"Cluster config '{clusterId}' not found.");
        }

        return config;
    }

    public static void SetDefaultConfig(string clusterId)
    {
        lock (StaticLock)
        {
            var config = TryGet(clusterId, includeNotReady: true);
            DefaultConfig = config ?? throw new KeyNotFoundException($"Cluster config '{clusterId}' not found or inactive.");
        }
    }

    public static IList<JobMasterClusterConnectionConfig> GetReadyConfigs()
    {
        return ClusterConfigs.Where(c => c.IsReady).ToList();
    }

    public static IList<JobMasterClusterConnectionConfig> GetAllConfigs()
    {
        return ClusterConfigs.ToList();
    }

    private void EnsureAgentConnectionCanBeAdded(string name)
    {
        if (IsReady)
        {
            throw new InvalidOperationException("Cannot modify configuration while the cluster is active and running.");
        }

        if (string.IsNullOrEmpty(name))
        {
            throw new ArgumentException("Agent connection name cannot be null or empty.", nameof(name));
        }

        if (TryGetAgentConnectionConfig(name) != null)
        {
            throw new ArgumentException($"Agent connection string '{name}' already exists.", nameof(name));
        }
    }
}
