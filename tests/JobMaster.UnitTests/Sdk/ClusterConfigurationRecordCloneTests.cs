using FluentAssertions;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Sdk;

public class ClusterConfigurationRecordCloneTests
{
    // AdditionalConfig is copied by hand after the generated clone: Mapperly can't see its private dictionary, so a
    // generated copy would come out empty without failing the build.
    [Fact]
    public void Clone_CopiesAdditionalConfig_AsItsOwnDictionary()
    {
        var key = new JobMasterNamespaceUniqueKey("test", "6f2c1c3e-0d7a-4c55-9a8e-2b1f4b7d9e10");
        var original = new ClusterConfigurationRecord { ClusterId = "c1" };
        original.AdditionalConfig.SetValue(key, "prefix", "jm_");

        var clone = original.Clone();
        clone.AdditionalConfig.SetValue(key, "prefix", "changed");

        clone.AdditionalConfig.GetFullDictionary().Should().HaveCount(1);
        original.AdditionalConfig.GetValue<string>(key, "prefix").Should().Be("jm_");
    }
}
