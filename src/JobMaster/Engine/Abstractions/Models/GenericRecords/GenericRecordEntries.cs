using JobMaster.Sdk.Utils;
using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Serialization;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

namespace JobMaster.Engine.Abstractions.Models.GenericRecords;

/// <summary>
/// Converts typed objects to and from <see cref="GenericRecordEntry"/> values (the data class lives in the SDK).
/// </summary>
internal static class GenericRecordEntries
{
    private static readonly ConcurrentDictionary<Type, PropertyInfo[]> PropsCache =
        new();

    // Per property: its own name, then its [OptionalRecordKeyNames] in order.
    private static readonly ConcurrentDictionary<PropertyInfo, string[]> ReadKeyNamesCache = new();

    private static string[] GetReadKeyNames(PropertyInfo p) =>
        ReadKeyNamesCache.GetOrAdd(p, prop =>
            new[] { prop.Name }
                .Concat(prop.GetCustomAttribute<OptionalRecordKeyNamesAttribute>()?.KeyNames ?? Array.Empty<string>())
                .ToArray());

    private static bool TryGetStoredValue(GenericRecordEntry entry, PropertyInfo p, out object? stored)
    {
        foreach (var keyName in GetReadKeyNames(p))
        {
            if (entry.Values.TryGetValue(keyName, out stored)) return true;
        }

        stored = null;
        return false;
    }

    private static PropertyInfo[] GetUsableProps(Type t) =>
        PropsCache.GetOrAdd(t, tp =>
            tp.GetProperties(BindingFlags.Instance | BindingFlags.Public)
                .Where(p => p.CanRead && p.CanWrite && p.GetIndexParameters().Length == 0)
                .Where(p => p.GetCustomAttribute<GenericRecordIgnoreAttribute>() == null)
                .ToArray()
        );
    
    public static GenericRecordEntry Create<T>(
        string clusterId,
        string groupId,
        string entryId,
        T obj,
        DateTime? expiresAt = null)
    {
        return CreateImpl(clusterId, groupId, entryId, obj, expiresAt);
    }

    public static GenericRecordEntry Create<T>(
        string clusterId,
        string groupId,
        Guid entryId,
        T obj,
        DateTime? expiresAt = null)
    {
        return CreateImpl(clusterId, groupId, entryId, obj, expiresAt);
    }
    
    public static IReadableMetadata ToReadable(this GenericRecordEntry entry) => new Metadata(new Dictionary<string, object?>(entry.Values));
    
    public static GenericRecordEntry FromWritableMetadata(
        string clusterId,
        string groupId,
        string entryId,
        IWritableMetadata metadata,
        DateTime? expiresAt = null)
    {
        EnsureIdsIsValid(clusterId, groupId, entryId);
        return GenericRecordEntry.FromValues(clusterId, groupId, entryId, metadata.ToDictionary(), expiresAt);
    }

    private static GenericRecordEntry CreateImpl<T>(
        string clusterId,
        string groupId,
        Guid entryId,
        T obj,
        DateTime? expiresAt = null)
    {
        var entryIdStr = entryId.ToString("N");
        return CreateImpl(clusterId, groupId, entryIdStr, obj, expiresAt);
    }

    private static GenericRecordEntry CreateImpl<T>(
        string clusterId,
        string groupId,
        string entryId,
        T obj,
        DateTime? expiresAt = null)
    {
        EnsureIdsIsValid(clusterId, groupId, entryId);

        var uniqueId = GenericRecordEntry.UniqueId(clusterId, groupId, entryId);

        var props = GetUsableProps(typeof(T));

        IDictionary<string, object?> values = new Dictionary<string, object?>(StringComparer.Ordinal);

        foreach (var p in props)
        {
            var key = p.Name;
            var val = p.GetValue(obj);

            values[key] = ToStorageObject(val, p.PropertyType);
        }

        return new GenericRecordEntry
        {
            ClusterId = clusterId,
            RecordUniqueId = uniqueId,
            GroupId = groupId,
            EntryId = entryId,
            ExpiresAt = expiresAt,
            CreatedAt = DateTime.UtcNow,
            Values = values
        };
    }

    public static T ToObject<T>(this GenericRecordEntry entry)
    {
        var targetType = typeof(T);
        var obj = Activator.CreateInstance(targetType, nonPublic: true)!;

        var props = GetUsableProps(targetType);

        foreach (var p in props)
        {
            if (!TryGetStoredValue(entry, p, out var stored)) continue;
            
            if (!p.CanWrite) continue;
            
            var restored = FromStorageObject(stored, p.PropertyType);
            p.SetValue(obj, restored);
        }

        return (T)obj;
    }

     private static object? ToStorageObject(object? value, Type declaredType)
    {
        if (value is null) return null;

        var t = Nullable.GetUnderlyingType(declaredType) ?? declaredType;

        if (t.IsEnum)
        {
            var ut = Enum.GetUnderlyingType(t);
            return Convert.ChangeType(value, ut, CultureInfo.InvariantCulture);
        }

        if (t == typeof(string))   return (string)value;
        if (t == typeof(bool))     return Convert.ToBoolean(value, CultureInfo.InvariantCulture);

        if (t == typeof(byte))     return Convert.ToByte(value, CultureInfo.InvariantCulture);
        if (t == typeof(sbyte))    return Convert.ToSByte(value, CultureInfo.InvariantCulture);
        if (t == typeof(short))    return Convert.ToInt16(value, CultureInfo.InvariantCulture);
        if (t == typeof(ushort))   return Convert.ToUInt16(value, CultureInfo.InvariantCulture);
        if (t == typeof(int))      return Convert.ToInt32(value, CultureInfo.InvariantCulture);
        if (t == typeof(uint))     return Convert.ToUInt32(value, CultureInfo.InvariantCulture);
        if (t == typeof(long))     return Convert.ToInt64(value, CultureInfo.InvariantCulture);
        if (t == typeof(ulong))    return Convert.ToUInt64(value, CultureInfo.InvariantCulture);

        if (t == typeof(decimal))  return Convert.ToDecimal(value, CultureInfo.InvariantCulture);
        if (t == typeof(double))   return Convert.ToDouble(value, CultureInfo.InvariantCulture);
        if (t == typeof(float))    return Convert.ToSingle(value, CultureInfo.InvariantCulture);

        if (t == typeof(DateTime))
            return Convert.ToDateTime(value, CultureInfo.InvariantCulture);

        if (t == typeof(DateTimeOffset))
        {
            var dto = value is DateTimeOffset dtoIn
                ? dtoIn
                : DateTimeOffset.Parse(value.ToString()!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
            
            return dto.ToUniversalTime();
        }

        if (t == typeof(Guid))
        {
            return value is Guid g ? g : Guid.Parse(value.ToString()!);
        }    
            
        
#if NET6_0_OR_GREATER
        // Optional: support DateOnly/TimeOnly if you use them
        if (t == typeof(DateOnly)) return value;
        if (t == typeof(TimeOnly)) return value;
#endif

        if (t == typeof(JobMasterConfigDictionary))
        {
            var cfg = (JobMasterConfigDictionary)value;
            var dict = cfg.GetFullDictionary();
            
            return dict;
        }
        
        if (t == typeof(AgentConnectionIdRecord))
        {
            return value is AgentConnectionIdRecord connId ? connId.IdValue : null;
        }
        
        if (t == typeof(HostIdRecord))
        {
            return value is HostIdRecord hostId ? hostId.IdValue + "||" + hostId.HostDisplayName : null;
        }
        
        // Complex types → JSON string using internal serializer/options
        return StorageJson.Serialize(value);
    }

    private static object? FromStorageObject(object? stored, Type declaredType)
    {
        if (stored is null) return null;
        var t = Nullable.GetUnderlyingType(declaredType) ?? declaredType;

        if (t.IsEnum)
        {
            // Accept either numeric or string names
            if (stored is string s && !string.IsNullOrWhiteSpace(s) && !char.IsDigit(s[0]))
                return Enum.Parse(t, s, ignoreCase: true);

            var ut = Enum.GetUnderlyingType(t);
            var numeric = Convert.ChangeType(stored, ut, CultureInfo.InvariantCulture);
            return Enum.ToObject(t, numeric!);
        }

        if (t == typeof(string))   return stored.ToString();
        if (t == typeof(bool))     return Convert.ToBoolean(stored, CultureInfo.InvariantCulture);

        if (t == typeof(byte))     return Convert.ToByte(stored, CultureInfo.InvariantCulture);
        if (t == typeof(sbyte))    return Convert.ToSByte(stored, CultureInfo.InvariantCulture);
        if (t == typeof(short))    return Convert.ToInt16(stored, CultureInfo.InvariantCulture);
        if (t == typeof(ushort))   return Convert.ToUInt16(stored, CultureInfo.InvariantCulture);
        if (t == typeof(int))      return Convert.ToInt32(stored, CultureInfo.InvariantCulture);
        if (t == typeof(uint))     return Convert.ToUInt32(stored, CultureInfo.InvariantCulture);
        if (t == typeof(long))     return Convert.ToInt64(stored, CultureInfo.InvariantCulture);
        if (t == typeof(ulong))    return Convert.ToUInt64(stored, CultureInfo.InvariantCulture);

        if (t == typeof(decimal))  return Convert.ToDecimal(stored, CultureInfo.InvariantCulture);
        if (t == typeof(double))   return Convert.ToDouble(stored, CultureInfo.InvariantCulture);
        if (t == typeof(float))    return Convert.ToSingle(stored, CultureInfo.InvariantCulture);
        
        if (t == typeof(DateTime))
        {
            if (stored is DateTime dt) return dt.Kind == DateTimeKind.Utc ? dt : dt.ToUniversalTime();
            var s = stored.ToString()!;
            return DateTime.Parse(s, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).ToUniversalTime();
        }

        if (t == typeof(DateTimeOffset))
        {
            if (stored is DateTimeOffset dto) return dto.ToUniversalTime();
            var s = stored.ToString()!;
            return DateTimeOffset.Parse(s, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).ToUniversalTime();
        }


        if (t == typeof(Guid))
            return stored is Guid g ? g : Guid.Parse(stored.ToString()!);
        
#if NET6_0_OR_GREATER
        if (t == typeof(DateOnly))
        {
            if (stored is DateOnly dO) return dO;
            if (stored is DateTime d)  return DateOnly.FromDateTime(d);
            return DateOnly.Parse(stored.ToString()!, CultureInfo.InvariantCulture);
        }

        if (t == typeof(TimeOnly))
        {
            if (stored is TimeOnly tO) return tO;
            if (stored is DateTime d)  return TimeOnly.FromDateTime(d);
            return TimeOnly.Parse(stored.ToString()!, CultureInfo.InvariantCulture);
        }
#endif
        
        if (t == typeof(JobMasterConfigDictionary))
        {
            var dictionary = StorageJson.Deserialize<IDictionary<string, object>>(stored.ToString()!);
            var config = new JobMasterConfigDictionary(dictionary);
            return config;
        }
        
        if (t == typeof(AgentConnectionIdRecord))
        {
            try 
            {
                return new AgentConnectionIdRecord(stored.ToString()!);
            }
            catch (ArgumentException)
            {
               return null;
            }
        }

        if (t == typeof(HostIdRecord))
        {
            try
            {
                var value = stored?.ToString();
                if (string.IsNullOrWhiteSpace(value))
                    return null;

                // split into at most 2 parts in case display name contains '||' defensively
                var parts = value!.Split(["||"], 2, StringSplitOptions.None);
                if (parts.Length != 2)
                    return null;

                var id = parts[0];
                var displayName = parts[1];

                // Use Recover helper so you keep the same rules everywhere
                return HostIdRecord.Recover(displayName, id);
            }
            catch (ArgumentException)
            {
                return null;
            }
        }

        // try JSON for complex types using internal serializer
        if (stored is string json)
        {
            try { return StorageJson.TryDeserialize(json, t); }
            catch { /* ignore */ }
        }

        // last resort
        try { return Convert.ChangeType(stored, t, CultureInfo.InvariantCulture); }
        catch { return null; }
    }
    
    private static void EnsureIdsIsValid(string clusterId, string groupId, string entryId)
    {
        if (!JobMasterStringUtils.IsValidForId(clusterId) || !JobMasterStringUtils.IsValidForId(groupId) || !JobMasterStringUtils.IsValidForId(entryId))
        {
            throw new ArgumentException($"Invalid ID format. Only letters, numbers, underscore (_), hyphen (-), and dot (.) are allowed. clusterId: {clusterId}, groupId: {groupId}, entryId: {entryId}");
        }
    }
}
