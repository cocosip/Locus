# GitHub Actions CI/CD Configuration

## Shared conventions

Locus and obconnector-dotnet follow the same CI/CD conventions; only the project-specific
build and verification steps differ:

| Area | Convention |
| --- | --- |
| Triggers | Push to the default branch or a PR targeting it → Ubuntu + Windows build + test; version tag push → build + test + pack + publish |
| Not triggered | Other branches (including `dev`) and non-version tags |
| Version | The `<Version>` project property is the single source of truth; the tag must equal `v<Version>` or `<Version>` and must point at HEAD |
| Build count | Each OS job restores and builds exactly once; tests and packing reuse that Release output |
| Platforms | Ubuntu runs build + test + pack; an independent Windows job runs build + test |
| Publishing | The publish job only downloads build artifacts: no source checkout, no restore, no compile |
| Deliverables | Packing and verification happen inside the Ubuntu build job; the artifacts are handed to the publish job as workflow artifacts |
| Credentials | NuGet Trusted Publishing (a GitHub OIDC exchange for a one-hour temporary API key); no long-lived secret |

## Trigger scope

| Event | Branch / ref | What runs |
| --- | --- | --- |
| `push` | `master` | Ubuntu build + test + pack + package content verification; Windows build + test (no publish) |
| `pull_request` | Target branch `master` | Ubuntu + Windows build + test (no pack) |
| `push` | Version tag `v2.3.0` or `2.3.0` | Ubuntu build + test + pack and Windows build + test → publish to NuGet / GitHub Release |
| `workflow_dispatch` | Manual (any branch/ref, including `dev` or a tag) | Same as a PR: Ubuntu + Windows build + test; never packs or publishes |
| Anything else | `dev`, `feature/**`, ... | Nothing runs |

> Packing and verifying on `master` pushes proves the shippable package is sound before a tag is
> created; the actual publish only happens for a version tag push.

## Workflows

### 1. build-and-test (Ubuntu: build, test, pack)

1. Check out the code (`actions/checkout@v5`, `fetch-depth: 0`; release notes need the full tag history)
2. Set up .NET 8.0 / 9.0 / 10.0 (`actions/setup-dotnet@v5`, from `DOTNET_VERSIONS`)
3. Restore NuGet dependencies (with package caching via `actions/cache@v5`)
4. **Resolve and validate the version**: read `<Version>` from `common.props`; the tag must match it
   and point at HEAD, otherwise the run fails before compiling
5. Build `Locus.slnx` (Release; the **only compile of the run**)
6. Run the full test suite on `net8.0` / `net9.0` / `net10.0` via the shared
   `.github/scripts/run-tests.sh` script (`bash .github/scripts/run-tests.sh`, using the
   `CONFIGURATION` env), which runs `dotnet test --solution Locus.slnx` (`--no-build`, reusing the
   previous step's output). Tests run through Microsoft.Testing.Platform (see `global.json`); the CI
   run does not collect coverage or upload TRX reports. Output is teed to a log, and on failure each
   MTP `failed <name>` line (after stripping ANSI SGR codes) is reported as a GitHub `::error::`
   annotation while the original nonzero exit code is preserved
7. On `master` / tags: pack the `Locus` package (reusing the build output); one `pack` produces both
   `.nupkg` and `.snupkg` (`common.props` already enables `IncludeSymbols` and
   `SymbolPackageFormat=snupkg`)
8. On `master` / tags: verify package contents — dependency groups for all four TFMs, `Locus.dll`, the
   symbol package, and no test or coverage leftovers inside the package
9. On tag pushes: generate `RELEASE_NOTES.md` (non-merge commits from the previous version tag to the
    current one, a compare link, and the install command)
10. On `master` / tags: upload the `nuget-packages` artifact
    (`actions/upload-artifact@v6`, packages + release notes)

### 2. build-and-test-windows (Windows: build, test)

An independent job on `windows-latest` that shares `DOTNET_VERSIONS` and `CONFIGURATION` with the
Ubuntu job:

1. Check out the code
2. Set up .NET 8.0 / 9.0 / 10.0
3. Restore NuGet dependencies (with Windows-specific package caching)
4. Build `Locus.slnx` in Release
5. Run the full test suite with the same shared bash test script
   (`bash .github/scripts/run-tests.sh`, which runs `dotnet test --solution Locus.slnx --no-build`),
   test-failure annotations, and nonzero-exit preservation

This job does not pack, upload artifacts, or publish.

### 3. publish

Only runs on a tag push after **both** `build-and-test` (Ubuntu) and `build-and-test-windows`
succeed, with `contents: write` and `id-token: write`:

1. Set up .NET (`actions/setup-dotnet@v5`, only for `dotnet nuget push`)
2. Download the `nuget-packages` artifact (`actions/download-artifact@v7`)
3. Exchange OIDC for a temporary API key
4. Push the `.nupkg` (a `.snupkg` in the same directory is pushed alongside it)
5. Create the GitHub Release with `gh release create --verify-tag --notes-file` (version notes plus
   package files); prerelease versions automatically get `--prerelease`

## Setup steps

### 1. Configure NuGet Trusted Publishing

Publishing uses NuGet Trusted Publishing, so no long-lived API key is needed:

1. Sign in to [NuGet.org](https://www.nuget.org/)
2. Click your username → **Trusted Publishing** → **Add new policy**
3. Fill in:
   - **Repository owner**: `cocosip`
   - **Repository**: `Locus`
   - **Workflow file**: `ci-cd.yml` (the file name only, without `.github/workflows/`)
   - **Environment**: leave empty (the current workflow does not use a GitHub Environment)
4. The `NuGet/login@v1` step in the workflow uses `user: virtual` (the nuget.org profile name, not an
   email address)
5. No `NUGET_API_KEY` secret is required

Reference: [NuGet Trusted Publishing - GitHub Actions](https://learn.microsoft.com/en-us/nuget/nuget-org/trusted-publishing#github-actions)

### 2. Update project metadata

Edit `common.props` in the repository root and update the following:

```xml
<Authors>Your Name or Organization</Authors>
<Company>Your Company</Company>
<PackageProjectUrl>https://github.com/yourusername/Locus</PackageProjectUrl>
<RepositoryUrl>https://github.com/yourusername/Locus</RepositoryUrl>
<Version>2.3.0</Version>
```

### 3. Configure branch protection (optional but recommended)

1. Go to Settings → Branches
2. Add a rule for `master`
3. Enable:
   - Require status checks to pass before merging
   - Require branches to be up to date before merging
   - Select **Build and Test (Ubuntu)** and **Build and Test (Windows)** as required checks

## Releasing a new version

1. **Bump the version**: change `<Version>` in `common.props` (for example `2.3.0`), commit, and push
   to `master`
2. **Wait for the `master` Ubuntu and Windows build and tests to pass** (the package has already been
   packed and verified at this point)
3. **Create and push a matching tag**:
   ```bash
   git tag v2.3.0
   git push origin v2.3.0
   ```
   If the tag does not match `common.props`, or does not point at HEAD, the pipeline fails before
   compiling.
4. **Automated flow**: Ubuntu build + test + pack and Windows build + test → publish to NuGet.org →
   create the GitHub Release
5. **Verify**: check the Actions run, the Releases page, and the package page on NuGet.org

## Versioning scheme

- **MAJOR**: incompatible API changes
- **MINOR**: backward-compatible functionality
- **PATCH**: backward-compatible bug fixes

Prerelease versions (such as `v2.3.0-rc.1`) create a GitHub prerelease and are marked as prerelease on
NuGet.

## Release notes

Release notes are generated in the build job from Git history and passed along as an artifact:

- A list of non-merge commits formatted as `- short-hash commit message (author)`
- A compare link against the previous version tag
- The `dotnet add package Locus --version <version>` install command

Conventional commit messages are therefore recommended, for example `feat: add directory quota management`.

## Troubleshooting

### Tests fail
- Reproduce locally with `dotnet test --solution Locus.slnx` (after a Release build, add
  `--configuration Release --no-build`), or run `bash .github/scripts/run-tests.sh` with
  `CONFIGURATION=Release`
- Check the GitHub `::error::` annotations for the failed test names from both Ubuntu and Windows
- After fixing, push to `master` (or open a PR against `master`) to re-run automatically. Pushes to
  `dev` do not trigger CI; to validate `dev` manually, run the workflow with `workflow_dispatch` on
  the `dev` branch (build + test only, no publish) or run the tests locally

### Packing fails
- Check the package metadata in `common.props` and each `csproj`
- Confirm the tag matches `<Version>`
- Note: this package's `pack` deliberately does not use `--no-build` — a custom target embeds four
  sub-assemblies into the package, and the SDK rejects `NoBuild=true` with `NETSDK1085` in
  project-reference scenarios. `--no-build -p:BuildProjectReferences=false` does pass, but silently
  drops the sub-assemblies' `.xml`/`.pdb`. The incremental check takes about 3 seconds and does not
  recompile.

### Publishing to NuGet fails
- Confirm the nuget.org Trusted Publishing policy is `cocosip` / `Locus` / `ci-cd.yml`
- Confirm the publish job has `id-token: write`
- If the version already exists, `--skip-duplicate` skips it; publish a new version by updating the tag

### Creating the GitHub Release fails
- Confirm the `contents: write` permission
- Confirm the tag has been pushed and is not already used by another Release

## Related links

- [GitHub Actions documentation](https://docs.github.com/en/actions)
- [NuGet packaging documentation](https://docs.microsoft.com/en-us/nuget/create-packages/)
- [Semantic Versioning specification](https://semver.org/)
