namespace JobMaster.Sdk.Models;

/// <summary>
/// Other keys a property is read from when a <see cref="GenericRecordEntry"/> has no value under its own name, tried
/// in the given order: for a property that was renamed, so entries saved under the old name still read. It's always
/// saved under its own name.
/// </summary>
[AttributeUsage(AttributeTargets.Property)]
public sealed class OptionalRecordKeyNamesAttribute : Attribute
{
    public OptionalRecordKeyNamesAttribute(params string[] keyNames)
    {
        KeyNames = keyNames;
    }

    public IReadOnlyList<string> KeyNames { get; }
}
