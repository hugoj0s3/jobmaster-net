using JobMaster.Engine.Models;

namespace JobMaster;

/// <summary>
/// Fluent builder for writing typed key-value pairs into a job message payload.
/// All setter methods return the same instance to allow method chaining.
/// </summary>
public interface IWritableMessageData
{
    /// <summary>Stores a <see cref="string"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetStringValue(string key, string value);
    /// <summary>Stores an <see cref="int"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetIntValue(string key, int value);
    /// <summary>Stores a <see cref="long"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetLongValue(string key, long value);
    /// <summary>Stores a <see cref="char"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetCharValue(string key, char value);
    /// <summary>Stores a <see cref="bool"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetBoolValue(string key, bool value);
    /// <summary>Stores a <see cref="double"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetDoubleValue(string key, double value);
    /// <summary>Stores a <see cref="DateTime"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetDateTimeValue(string key, DateTime value);
    /// <summary>Stores an enum value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetEnumValue<TEnum>(string key, TEnum value) where TEnum : struct, Enum;
    /// <summary>Stores a <see cref="byte"/> array value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetByteArrayValue(string key, byte[] value);
    /// <summary>Stores a <see cref="decimal"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetDecimalValue(string key, decimal value);
    /// <summary>Stores a <see cref="short"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetShortValue(string key, short value);
    /// <summary>Stores a <see cref="byte"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetByteValue(string key, byte value);
    /// <summary>Stores a <see cref="Guid"/> value under <paramref name="key"/>.</summary>
    public IWritableMessageData SetGuidValue(string key, Guid value);
    /// <summary>Serializes <paramref name="value"/> as JSON and stores it under <paramref name="key"/>.</summary>
    public IWritableMessageData SetJson<T>(string key, T? value) where T : new();

    /// <summary>Returns all stored entries as a key-to-value dictionary.</summary>
    public IDictionary<string, object?> ToDictionary();
    /// <summary>Returns a read-only view of the stored entries.</summary>
    public IReadableMessageData ToReadable();
}

/// <summary>Factory for creating <see cref="IWritableMessageData"/> instances.</summary>
public static class WritableMessageData
{
    /// <summary>Creates a new empty message data builder.</summary>
    public static IWritableMessageData New() => new MessageData();

    /// <summary>
    /// Creates a message data builder pre-populated with a copy of <paramref name="dictionary"/>: later changes to
    /// either one don't affect the other. Keys are matched ignoring case; if <paramref name="dictionary"/> holds one
    /// key in different casings, the last value is kept under the first spelling.
    /// </summary>
    public static IWritableMessageData FromDictionary(IDictionary<string, object?> dictionary) => new MessageData(dictionary);
}
