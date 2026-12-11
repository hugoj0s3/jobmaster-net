using FluentAssertions;
using JobMaster.Sdk.Serialization;

namespace JobMaster.UnitTests.Sdk.Serialization;

public class StorageJsonTests
{
    [Fact]
    public void Deserialize_Dictionary_WhenValueIsGuid_RecoversAsGuid()
    {
        var guid = Guid.Parse("8e8fd3b4-1c3b-4a2b-9d86-3c28b7c7f7b1");
        var json = StorageJson.Serialize(new Dictionary<string, object?> { ["id"] = guid });

        var result = StorageJson.Deserialize<Dictionary<string, object?>>(json);

        result["id"].Should().BeOfType<Guid>();
        result["id"].Should().Be(guid);
    }

    [Fact]
    public void Deserialize_Dictionary_WhenValueIsDateTime_RecoversAsDateTime()
    {
        var dt = new DateTime(2025, 01, 02, 03, 04, 05, DateTimeKind.Utc);
        var json = StorageJson.Serialize(new Dictionary<string, object?> { ["at"] = dt });

        var result = StorageJson.Deserialize<Dictionary<string, object?>>(json);

        result["at"].Should().BeOfType<DateTime>();
        result["at"].Should().Be(dt);
    }

    [Fact]
    public void Deserialize_Dictionary_WhenValueHasExplicitTimeZoneOffset_RecoversCorrectAbsoluteInstant()
    {
        // "2025-01-02T03:04:05+02:00" is 2025-01-02T01:04:05Z in UTC. Regression test: RoundtripKind
        // correctly parses an explicit non-Z offset as DateTimeKind.Local (converted to this machine's
        // local time), but a prior version of this code relabeled the result as Utc without converting
        // the ticks, silently shifting the instant by the local machine's own UTC offset.
        var json = "{\"at\":\"2025-01-02T03:04:05+02:00\"}";
        var expectedUtc = new DateTime(2025, 01, 02, 01, 04, 05, DateTimeKind.Utc);

        var result = StorageJson.Deserialize<Dictionary<string, object?>>(json);

        result["at"].Should().BeOfType<DateTime>();
        ((DateTime)result["at"]!).ToUniversalTime().Should().Be(expectedUtc);
    }

    [Fact]
    public void Deserialize_Dictionary_WhenValueIsOrdinaryString_RemainsString()
    {
        var json = StorageJson.Serialize(new Dictionary<string, object?> { ["name"] = "hello" });

        var result = StorageJson.Deserialize<Dictionary<string, object?>>(json);

        result["name"].Should().BeOfType<string>();
        result["name"].Should().Be("hello");
    }

    [Theory]
    [InlineData("short")]
    [InlineData("12345678-1234-1234-1234-12345678901")] // 35 chars: one short of a real Guid
    [InlineData("12345678-1234-1234-1234-1234567890123")] // 37 chars: one over
    [InlineData("zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz")] // right shape, not valid hex
    public void Deserialize_Dictionary_WhenValueLooksLikeButIsNotAGuid_RemainsString(string value)
    {
        var json = StorageJson.Serialize(new Dictionary<string, object?> { ["v"] = value });

        var result = StorageJson.Deserialize<Dictionary<string, object?>>(json);

        result["v"].Should().BeOfType<string>();
        result["v"].Should().Be(value);
    }

    [Fact]
    public void Deserialize_Dictionary_WhenValueIsMixedPrimitives_RoundTripsEachCorrectly()
    {
        var guid = Guid.NewGuid();
        var dt = DateTime.UtcNow;
        var values = new Dictionary<string, object?>
        {
            ["str"] = "plain text",
            ["guid"] = guid,
            ["dt"] = dt,
            ["num"] = 42L,
            ["dec"] = 3.14m,
            ["flag"] = true,
        };

        var json = StorageJson.Serialize(values);
        var result = StorageJson.Deserialize<Dictionary<string, object?>>(json);

        result["str"].Should().Be("plain text");
        result["guid"].Should().Be(guid);
        result["dt"].Should().Be(dt);
        result["num"].Should().Be(42L);
        result["dec"].Should().Be(3.14m);
        result["flag"].Should().Be(true);
    }

    [Fact]
    public void Deserialize_Dictionary_WhenValueIsFraction_RecoversAsDecimal()
    {
        var result = StorageJson.Deserialize<Dictionary<string, object?>>("{\"whole\":42,\"fraction\":1.25}");

        result["whole"].Should().BeOfType<long>().Which.Should().Be(42L);
        result["fraction"].Should().BeOfType<decimal>().Which.Should().Be(1.25m);
    }

    [Fact]
    public void Deserialize_Dictionary_WhenValueIsNullOrNested_KeepsNullAndRawJson()
    {
        var result = StorageJson.Deserialize<Dictionary<string, object?>>("{\"none\":null,\"obj\":{\"a\":1},\"arr\":[1,2]}");

        result["none"].Should().BeNull();
        result["obj"].Should().Be("{\"a\":1}");
        result["arr"].Should().Be("[1,2]");
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public void ReadValues_WhenNullOrEmpty_ReturnsEmpty(string? json)
    {
        StorageJson.ReadValues(json).Should().BeEmpty();
    }

    [Fact]
    public void ReadValues_ReturnsTypedValues()
    {
        var id = Guid.Parse("8e8fd3b4-1c3b-4a2b-9d86-3c28b7c7f7b1");
        var at = new DateTime(2025, 01, 02, 03, 04, 05, DateTimeKind.Utc);
        var json = StorageJson.Serialize(new Dictionary<string, object?>
        {
            ["s"] = "alpha", ["n"] = 10, ["d"] = 1.5m, ["b"] = true, ["id"] = id, ["at"] = at,
        });

        var values = StorageJson.ReadValues(json);

        values["s"].Should().Be("alpha");
        values["n"].Should().Be(10L);
        values["d"].Should().Be(1.5m);
        values["b"].Should().Be(true);
        values["id"].Should().Be(id);
        values["at"].Should().Be(at);
    }

    [Fact]
    public void ReadValues_KeysAreCaseInsensitive()
    {
        var values = StorageJson.ReadValues("{\"Customer\":\"acme\"}");

        values["customer"].Should().Be("acme");
        values.ContainsKey("CUSTOMER").Should().BeTrue();
    }
}
