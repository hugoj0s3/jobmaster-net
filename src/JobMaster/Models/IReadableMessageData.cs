namespace JobMaster;

/// <summary>
/// Read-only typed access to the message data payload attached to a job.
/// Available via <see cref="JobContext.MsgData"/> inside a handler.
/// <para>
/// <c>TryGet*</c> methods return <c>null</c> when the key does not exist or its value can't be read as that type.
/// <c>Get*</c> methods throw <see cref="KeyNotFoundException"/> in both cases. The enum and JSON methods differ: see
/// each one.
/// </para>
/// </summary>
public interface IReadableMessageData
{
    /// <summary>Returns the value for <paramref name="key"/> as a <see cref="string"/>, or <c>null</c> if absent.</summary>
    public string? TryGetStringValue(string key);
    /// <summary>Returns the <see cref="int"/> value for <paramref name="key"/>, or <c>null</c> if absent or not convertible.</summary>
    public int? TryGetIntValue(string key);
    /// <summary>Returns the <see cref="long"/> value for <paramref name="key"/>, or <c>null</c> if absent or not convertible.</summary>
    public long? TryGetLongValue(string key);
    /// <summary>Returns the <see cref="char"/> value for <paramref name="key"/>, or <c>null</c> if absent or not convertible.</summary>
    public char? TryGetCharValue(string key);
    /// <summary>Returns the <see cref="bool"/> value for <paramref name="key"/>, or <c>null</c> if absent or not convertible.</summary>
    public bool? TryGetBoolValue(string key);
    /// <summary>Returns the <see cref="double"/> value for <paramref name="key"/>, or <c>null</c> if absent or not convertible.</summary>
    public double? TryGetDoubleValue(string key);
    /// <summary>Returns the <see cref="DateTime"/> value for <paramref name="key"/>, or <c>null</c> if absent or not convertible.</summary>
    public DateTime? TryGetDateTimeValue(string key);
    /// <summary>
    /// Returns the enum value of type <typeparamref name="TEnum"/> for <paramref name="key"/>, or <c>null</c> if absent.
    /// Throws <see cref="InvalidOperationException"/> if the value is not a member of <typeparamref name="TEnum"/>
    /// (for a <see cref="FlagsAttribute"/> enum, a combination of its members),
    /// unless <paramref name="ignoreInvalidValues"/> is <c>true</c>, in which case it returns <c>null</c>.
    /// </summary>
    public TEnum? TryGetEnumValue<TEnum>(string key, bool ignoreInvalidValues = false) where TEnum : struct, Enum;
    /// <summary>
    /// Returns the <see cref="byte"/> array value for <paramref name="key"/>, or <c>null</c> if absent.
    /// A stored string is decoded from base64, so any string that happens to be valid base64 (for example <c>"abcd"</c>)
    /// comes back as bytes; a string that isn't base64 returns <c>null</c>.
    /// </summary>
    public byte[]? TryGetByteArrayValue(string key);
    /// <summary>Returns the <see cref="decimal"/> value for <paramref name="key"/>, or <c>null</c> if absent or not convertible.</summary>
    public decimal? TryGetDecimalValue(string key);
    /// <summary>Returns the <see cref="short"/> value for <paramref name="key"/>, or <c>null</c> if absent or not convertible.</summary>
    public short? TryGetShortValue(string key);
    /// <summary>Returns the <see cref="byte"/> value for <paramref name="key"/>, or <c>null</c> if absent or not convertible.</summary>
    public byte? TryGetByteValue(string key);
    /// <summary>Returns the <see cref="Guid"/> value for <paramref name="key"/>, or <c>null</c> if absent or not convertible.</summary>
    public Guid? TryGetGuidValue(string key);
    /// <summary>
    /// Deserializes the JSON stored under <paramref name="key"/> to <typeparamref name="T"/>, or <c>null</c> if absent.
    /// Throws <see cref="InvalidOperationException"/> if the value cannot be deserialized,
    /// unless <paramref name="ignoreDeserializationErrors"/> is <c>true</c>, in which case it returns <c>null</c>.
    /// </summary>
    public T? TryGetJson<T>(string key, bool ignoreDeserializationErrors = false) where T : new();

    /// <summary>Returns the value for <paramref name="key"/> as a <see cref="string"/>. Throws if absent.</summary>
    public string GetStringValue(string key);
    /// <summary>Returns the <see cref="int"/> value for <paramref name="key"/>. Throws if absent or not convertible.</summary>
    public int GetIntValue(string key);
    /// <summary>Returns the <see cref="long"/> value for <paramref name="key"/>. Throws if absent or not convertible.</summary>
    public long GetLongValue(string key);
    /// <summary>Returns the <see cref="char"/> value for <paramref name="key"/>. Throws if absent or not convertible.</summary>
    public char GetCharValue(string key);
    /// <summary>Returns the <see cref="bool"/> value for <paramref name="key"/>. Throws if absent or not convertible.</summary>
    public bool GetBoolValue(string key);
    /// <summary>Returns the <see cref="double"/> value for <paramref name="key"/>. Throws if absent or not convertible.</summary>
    public double GetDoubleValue(string key);
    /// <summary>Returns the <see cref="DateTime"/> value for <paramref name="key"/>. Throws if absent or not convertible.</summary>
    public DateTime GetDateTimeValue(string key);
    /// <summary>
    /// Returns the enum value of type <typeparamref name="TEnum"/> for <paramref name="key"/>.
    /// Throws <see cref="KeyNotFoundException"/> if absent, or <see cref="InvalidOperationException"/> if the value is not a member of <typeparamref name="TEnum"/>.
    /// </summary>
    public TEnum GetEnumValue<TEnum>(string key) where TEnum : struct, Enum;
    /// <summary>Returns the <see cref="byte"/> array value for <paramref name="key"/>. Throws if absent or wrong type.</summary>
    public byte[] GetByteArrayValue(string key);
    /// <summary>Returns the <see cref="decimal"/> value for <paramref name="key"/>. Throws if absent or not convertible.</summary>
    public decimal GetDecimalValue(string key);
    /// <summary>Returns the <see cref="short"/> value for <paramref name="key"/>. Throws if absent or not convertible.</summary>
    public short GetShortValue(string key);
    /// <summary>Returns the <see cref="byte"/> value for <paramref name="key"/>. Throws if absent or not convertible.</summary>
    public byte GetByteValue(string key);
    /// <summary>Returns the <see cref="Guid"/> value for <paramref name="key"/>. Throws if absent or not convertible.</summary>
    public Guid GetGuidValue(string key);
    /// <summary>
    /// Deserializes the JSON stored under <paramref name="key"/> to <typeparamref name="T"/>.
    /// Throws <see cref="KeyNotFoundException"/> if absent, or <see cref="InvalidOperationException"/> if the value cannot be deserialized.
    /// </summary>
    public T GetJson<T>(string key) where T : new();

    /// <summary>Returns all entries as a dictionary.</summary>
    public IDictionary<string, object?> ToDictionary();
}
