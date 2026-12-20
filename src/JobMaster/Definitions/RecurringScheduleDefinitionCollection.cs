using JobMaster.Sdk.Utils;
using System.Reflection;
using System.Text;
using JobMaster.Extensibility;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Reflection;
using JobMaster.Engine.Utils;

namespace JobMaster;

/// <summary>
/// Mutable collector for static recurring schedules declared by profiles.
/// - Gives each schedule a unique id (clusterId:profileId:defId); a repeated defId gets a numbered suffix (-1, -2...)
/// - Provides helpers to add entries using compiled or text expressions
/// - Exposes a read-only snapshot for bootstrap consumption
/// </summary>
public sealed class RecurringScheduleDefinitionCollection
{
    private readonly List<StaticRecurringScheduleDefinition> items = new();
    private readonly ISet<(string ClusterId, string Id)> unique = new HashSet<(string, string)>();
    private readonly Dictionary<(string ClusterId, string HandlerKey), int> seqByHandler = new();

    private readonly StaticRecurringSchedulesProfileInfo profile;
    private readonly string defaultClusterId;

    /// <summary>Initializes the collection scoped to the given profile and default cluster.</summary>
    public RecurringScheduleDefinitionCollection(StaticRecurringSchedulesProfileInfo profile, string defaultClusterId)
    {
        if (string.IsNullOrWhiteSpace(defaultClusterId))
            throw new ArgumentException("Default clusterId is required", nameof(defaultClusterId));
        this.profile = profile;
        this.defaultClusterId = defaultClusterId;
    }

    /// <summary>Returns a read-only snapshot of all registered definitions.</summary>
    public IReadOnlyList<StaticRecurringScheduleDefinition> ToReadOnly() => items;

    /// <summary>
    /// Adds a recurring schedule for <typeparamref name="Th"/> using a text-based recurrence expression.
    /// </summary>
    /// <param name="expressionType">The recurrence compiler type ID (e.g. <c>"NaturalCron"</c>).</param>
    /// <param name="expression">The raw recurrence expression string.</param>
    /// <param name="defId">Optional definition ID, unique within this profile. Defaults to the handler's definition ID or type name.</param>
    /// <param name="priority">Execution priority per occurrence. Defaults to the handler attribute, then <see cref="JobPriority.Medium"/>.</param>
    /// <param name="timeout">Maximum execution time per occurrence. Defaults to the handler attribute or cluster default.</param>
    /// <param name="maxNumberOfRetries">Max retries per occurrence. Defaults to the handler attribute or cluster default.</param>
    /// <param name="metadata">Optional key-value metadata attached to every job occurrence.</param>
    /// <param name="startAfter">UTC date before which no jobs fire.</param>
    /// <param name="endBefore">Jobs fire only before this UTC time, none at or after it.</param>
    public RecurringScheduleDefinitionCollection Add<Th>(
        string expressionType,
        string expression,
        string? defId = null,
        JobPriority? priority = null,
        TimeSpan? timeout = null,
        int? maxNumberOfRetries = null,
        IWritableMetadata? metadata = null,
        DateTime? startAfter = null,
        DateTime? endBefore = null)
        where Th : class, IJobMasterHandler
        => Add(typeof(Th), expressionType, expression, defId, priority, timeout, maxNumberOfRetries, metadata, startAfter, endBefore);

    /// <summary>
    /// Adds a recurring schedule for <paramref name="handlerType"/> using a text-based recurrence expression.
    /// Non-generic counterpart of <see cref="Add{Th}(string, string, string?, JobPriority?, TimeSpan?, int?, IWritableMetadata?, DateTime?, DateTime?)"/>
    /// for callers that only have a <see cref="Type"/> at hand (e.g. reflection-driven registration).
    /// </summary>
    /// <param name="handlerType">The job handler type. Must implement <see cref="IJobMasterHandler"/>.</param>
    /// <param name="expressionType">The recurrence compiler type ID (e.g. <c>"NaturalCron"</c>).</param>
    /// <param name="expression">The raw recurrence expression string.</param>
    /// <param name="defId">Optional definition ID, unique within this profile. Defaults to the handler's definition ID or type name.</param>
    /// <param name="priority">Execution priority per occurrence. Defaults to the handler attribute, then <see cref="JobPriority.Medium"/>.</param>
    /// <param name="timeout">Maximum execution time per occurrence. Defaults to the handler attribute or cluster default.</param>
    /// <param name="maxNumberOfRetries">Max retries per occurrence. Defaults to the handler attribute or cluster default.</param>
    /// <param name="metadata">Optional key-value metadata attached to every job occurrence.</param>
    /// <param name="startAfter">UTC date before which no jobs fire.</param>
    /// <param name="endBefore">Jobs fire only before this UTC time, none at or after it.</param>
    public RecurringScheduleDefinitionCollection Add(
        Type handlerType,
        string expressionType,
        string expression,
        string? defId = null,
        JobPriority? priority = null,
        TimeSpan? timeout = null,
        int? maxNumberOfRetries = null,
        IWritableMetadata? metadata = null,
        DateTime? startAfter = null,
        DateTime? endBefore = null)
    {
        var compiled = RecurrenceExprCompilers.Compile(expressionType, expression);
        return Add(handlerType, compiled, defId, priority, timeout, maxNumberOfRetries, metadata, startAfter, endBefore);
    }

    /// <summary>
    /// Adds a recurring schedule for <typeparamref name="Th"/> using a pre-compiled recurrence expression.
    /// </summary>
    /// <param name="compiledExpr">The already-compiled recurrence expression.</param>
    /// <param name="defId">Optional definition ID, unique within this profile. Defaults to the handler's definition ID or type name.</param>
    /// <param name="priority">Execution priority per occurrence.</param>
    /// <param name="timeout">Maximum execution time per occurrence.</param>
    /// <param name="maxNumberOfRetries">Max retries per occurrence.</param>
    /// <param name="metadata">Optional key-value metadata attached to every job occurrence.</param>
    /// <param name="startAfter">UTC date before which no jobs fire.</param>
    /// <param name="endBefore">Jobs fire only before this UTC time, none at or after it.</param>
    public RecurringScheduleDefinitionCollection Add<Th>(
        IRecurrenceCompiledExpr compiledExpr,
        string? defId = null,
        JobPriority? priority = null,
        TimeSpan? timeout = null,
        int? maxNumberOfRetries = null,
        IWritableMetadata? metadata = null,
        DateTime? startAfter = null,
        DateTime? endBefore = null)
        where Th : class, IJobMasterHandler
        => Add(typeof(Th), compiledExpr, defId, priority, timeout, maxNumberOfRetries, metadata, startAfter, endBefore);

    /// <summary>
    /// Adds a recurring schedule for <paramref name="handlerType"/> using a pre-compiled recurrence expression.
    /// Non-generic counterpart of <see cref="Add{Th}(IRecurrenceCompiledExpr, string?, JobPriority?, TimeSpan?, int?, IWritableMetadata?, DateTime?, DateTime?)"/>
    /// for callers that only have a <see cref="Type"/> at hand (e.g. reflection-driven registration).
    /// </summary>
    /// <param name="handlerType">The job handler type. Must implement <see cref="IJobMasterHandler"/>.</param>
    /// <param name="compiledExpr">The already-compiled recurrence expression.</param>
    /// <param name="defId">Optional definition ID, unique within this profile. Defaults to the handler's definition ID or type name.</param>
    /// <param name="priority">Execution priority per occurrence.</param>
    /// <param name="timeout">Maximum execution time per occurrence.</param>
    /// <param name="maxNumberOfRetries">Max retries per occurrence.</param>
    /// <param name="metadata">Optional key-value metadata attached to every job occurrence.</param>
    /// <param name="startAfter">UTC date before which no jobs fire.</param>
    /// <param name="endBefore">Jobs fire only before this UTC time, none at or after it.</param>
    public RecurringScheduleDefinitionCollection Add(
        Type handlerType,
        IRecurrenceCompiledExpr compiledExpr,
        string? defId = null,
        JobPriority? priority = null,
        TimeSpan? timeout = null,
        int? maxNumberOfRetries = null,
        IWritableMetadata? metadata = null,
        DateTime? startAfter = null,
        DateTime? endBefore = null)
    {
        if (!typeof(IJobMasterHandler).IsAssignableFrom(handlerType))
        {
            throw new ArgumentException($"{handlerType} must implement IJobMasterHandler.", nameof(handlerType));
        }

        if (!string.IsNullOrEmpty(defId) && !JobMasterStringUtils.IsValidForId(defId!))
        {
            throw new ArgumentException("Invalid DefinitionId", nameof(defId));
        }

        var jobDefinitionId = handlerType.GetJobDefinitionId();
        // Profile → handler (JobDefinitionConfigAttribute / attribute) → default, for both cluster and lane.
        // Cluster must be resolved here: the schedule itself is stored on that cluster. Matched ignoring case; the
        // configured casing is what goes into the schedule id and onto master.
        var clusterId = JobMasterClusterConnectionConfig.ToConfiguredClusterId(
            JobUtil.GetClusterId(handlerType, this.profile.ClusterId) ?? defaultClusterId);
        // Lane resolved here too (not per occurrence) so the stored schedule shows it. Static schedules are upserted
        // on every startup, so a changed handler attribute still takes effect on the next deploy.
        var workerLane = JobUtil.GetWorkerLane(handlerType, this.profile.WorkerLane);
        lock (unique)
        {
            var id = GenerateUniqueId(clusterId, handlerType, defId);
            var definition = new StaticRecurringScheduleDefinition(
                clusterId: clusterId,
                jobDefinitionId,
                compiledExpr: compiledExpr,
                id: id,
                priority: priority,
                timeout: timeout,
                maxNumberOfRetries: maxNumberOfRetries,
                startAfter: startAfter,
                endBefore: endBefore,
                metadata: metadata,
                workerLane: workerLane);

            this.Add(definition);
            return this;
        }
    }

    private void Add(StaticRecurringScheduleDefinition definition)
    {
        if (definition == null) throw new ArgumentNullException(nameof(definition));

        ValidateDefinition(definition);

        EnsureUnique(definition.ClusterId, definition.Id);

        items.Add(definition);
    }

    private static void ValidateId(string? id)
    {
        if (string.IsNullOrWhiteSpace(id))
            throw new ArgumentException("Id is required.", nameof(id));
    }

    private void EnsureUnique(string clusterId, string id)
    {
        var key = (clusterId, id);
        if (!unique.Add(key))
            throw new InvalidOperationException($"Duplicate static schedule Id '{id}' for cluster '{clusterId}'.");
    }

    private static string SanitizeIdPart(string s)
    {
        if (string.IsNullOrEmpty(s)) return "part";
        var sb = new StringBuilder(s.Length);
        foreach (var ch in s)
        {
            // allow letters, digits, '_', '-', '.'
            if (char.IsLetterOrDigit(ch) || ch == '_' || ch == '-' || ch == '.')
                sb.Append(ch);
            else
                sb.Append('_');
        }

        return sb.ToString();
    }

    private string GenerateUniqueId(string clusterId, Type typeHandler, string? defId)
    {
        var profileId = SanitizeIdPart(profile.ProfileId);
        var handler = typeHandler;

        // Prefer attribute TypeId if present; else use short type name
        if (string.IsNullOrWhiteSpace(defId))
        {
            defId = handler.GetCachedAttribute<JobMasterDefinitionIdAttribute>()?.JobDefinitionId ?? handler.Name;
        }

        var defSubId = defId!;
        defSubId = SanitizeIdPart(defSubId);

        // Extremely unlikely, but guard in case of collision within this collection
        var candidate = $"{clusterId}:{profileId}:{defSubId}";

        if (!unique.Contains((clusterId, candidate)))
            return candidate;

        // Collision fallback: append a tiny counter until unique
        int counter = 1;
        string withCounter;
        do
        {
            withCounter = $"{candidate}-{counter++}";
        } while (unique.Contains((clusterId, withCounter)));

        return withCounter;
    }

    private static void ValidateDefinition(StaticRecurringScheduleDefinition cfg)
    {
        if (cfg.MaxNumberOfRetries < 0)
        {
            throw new ArgumentException("MaxNumberOfRetries cannot be negative.");
        }

        if (cfg.CompiledExpr == null) throw new ArgumentException("CompiledExpr is required.");

        ValidateCompiled(cfg.CompiledExpr);
        ValidateId(cfg.Id);
    }

    private static void ValidateCompiled(IRecurrenceCompiledExpr expr)
    {
        if (string.IsNullOrWhiteSpace(expr.ExpressionTypeId))
            throw new ArgumentException("CompiledExpr.ExpressionTypeId is required.");
        if (string.IsNullOrWhiteSpace(expr.Expression))
            throw new ArgumentException("CompiledExpr.Expression is required.");
        RecurrenceExprCompilers.EnsureRegistered(expr.ExpressionTypeId);
    }
}