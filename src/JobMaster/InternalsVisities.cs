using System.Runtime.CompilerServices;
// Tests.
[assembly: InternalsVisibleTo("JobMaster.UnitTests")]
[assembly: InternalsVisibleTo("JobMaster.UnitTests.NetStandard")]
[assembly: InternalsVisibleTo("JobMaster.IntegrationTests")]

// Mocking frameworks
[assembly: InternalsVisibleTo("DynamicProxyGenAssembly2")]

// Projects
[assembly: InternalsVisibleTo("JobMaster.NatsJetStream")]
[assembly: InternalsVisibleTo("JobMaster.Api")]

