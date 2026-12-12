namespace JobMaster.Sdk;

/// <summary>Settings for the <see cref="OperationThrottler"/>s the engine creates for a provider's storage calls.</summary>
public sealed class OperationThrottlerSettingsTemplate
{
    private readonly int? capacity;
    private readonly int acquireTimeoutMs;

    /// <param name="capacity">Concurrent operations allowed; null for no limit.</param>
    /// <param name="acquireTimeoutMs">How long an operation waits for a slot.</param>
    public OperationThrottlerSettingsTemplate(int? capacity, int acquireTimeoutMs = 10000)
    {
        this.capacity = capacity;
        this.acquireTimeoutMs = acquireTimeoutMs;
    }

    public OperationThrottler Create() => new OperationThrottler(capacity, acquireTimeoutMs);
}
