# Contributing to JobMaster

Thanks for your interest in contributing to **JobMaster**! Bug reports, documentation improvements, test cases, and pull requests are all welcome.

Please note that this project follows our [Code of Conduct](CODE_OF_CONDUCT.md).

## Ways to Contribute

- **Report bugs:** Use the [Bug Report](https://github.com/hugoj0s3/jobmaster-net/issues/new?template=bug_report.yml) template with your JobMaster version, storage provider, and minimal reproduction steps.
- **Suggest features or improvements:** Open a [Feature Request](https://github.com/hugoj0s3/jobmaster-net/issues/new?template=feature_request.yml) to discuss design before investing time in a large PR.
- **Submit pull requests:** Small, focused PRs with unit tests are the fastest to review and merge.

## Development Setup

1. Install the .NET SDK specified in `global.json` (plus the .NET 8.0 runtime for `net8.0` test targets).
2. Restore and build the solution:

```bash
dotnet restore JobMaster.slnx
dotnet build JobMaster.slnx --no-restore --configuration Release
```

3. Run the unit test suites:

```bash
dotnet test tests/JobMaster.UnitTests/JobMaster.UnitTests.csproj --no-build --configuration Release
dotnet test tests/JobMaster.UnitTests.NetStandard/JobMaster.UnitTests.NetStandard.csproj --no-build --configuration Release
```

Integration and scenario tests require Docker (Testcontainers spins up PostgreSQL, MySQL, SQL Server, RavenDB, or NATS automatically).

## Pull Request Guidelines

- Branch from `master` and keep each PR focused on a single bug fix or feature.
- Add or update unit tests covering your change (and integration tests when changing storage or transport behavior).
- Match the existing C# conventions in the files you touch and avoid unrelated formatting changes.
- Ensure `dotnet build JobMaster.slnx --configuration Release` succeeds and the unit test suites pass before opening the PR.
