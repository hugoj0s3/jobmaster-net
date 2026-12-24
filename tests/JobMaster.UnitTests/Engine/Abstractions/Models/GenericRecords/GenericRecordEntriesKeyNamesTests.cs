using FluentAssertions;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Engine.Abstractions.Models.GenericRecords;

// [OptionalRecordKeyNames] is what keeps entries saved under a property's old name readable after a rename.
public class GenericRecordEntriesKeyNamesTests
{
    [Fact]
    public void ToObject_WithoutItsOwnKey_ReadsTheOptionalKeys_InOrder()
    {
        var entry = Entry(new Dictionary<string, object?> { ["OlderName"] = "older", ["OldName"] = "old" });

        entry.ToObject<Renamed>().NewName.Should().Be("old");
    }

    [Fact]
    public void ToObject_WithItsOwnKey_IgnoresTheOptionalKeys()
    {
        var entry = Entry(new Dictionary<string, object?> { ["NewName"] = "new", ["OldName"] = "old" });

        entry.ToObject<Renamed>().NewName.Should().Be("new");
    }

    [Fact]
    public void Create_SavesUnderItsOwnName_Only()
    {
        var entry = GenericRecordEntries.Create("c1", "group", "e1", new Renamed { NewName = "new" });

        entry.Values.Keys.Should().Equal(nameof(Renamed.NewName));
    }

    private static GenericRecordEntry Entry(IDictionary<string, object?> values)
        => GenericRecordEntry.FromValues("c1", "group", "e1", values, expiresAt: null);

    private sealed class Renamed
    {
        [OptionalRecordKeyNames("OldName", "OlderName")]
        public string NewName { get; set; } = string.Empty;
    }
}
