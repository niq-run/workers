# Release notes

A release publishes **exactly one package per tag**. The tag names the package
by its path (`<language>/<worker>`) plus its semver, so two packages at the same
version never collide and only the tagged package is published. The workflow is
`.github/workflows/release.yml`.

For the complete step-by-step runbook (including CI prerequisites, manual
release fallback, verification and troubleshooting), see
[`RELEASING.md`](./RELEASING.md).

## Tag scheme

| Package | Tag | What happens |
|---|---|---|
| TypeScript worker | `ts/<worker>/vX.Y.Z` (e.g. `ts/hello/v0.3.2`, `ts/codex/v0.1.3`) | verifies `ts/<worker>/package.json` is exactly `X.Y.Z`; typechecks/tests/builds only that workspace; publishes only that npm package |
| Go worker | `go/<worker>/vX.Y.Z` (e.g. `go/workspace/v0.1.0`) | tests `go/<worker>`; builds its `niq-<worker>` archives with goreleaser; creates/updates the GitHub Release at the tag; publishes its npm main package + per-platform packages |

Path-qualified tags follow the convention Go uses for subdirectory modules
(`<dir>/vX.Y.Z`), and keep package identity explicit in mixed-language
monorepos (the same idea as Changesets' `pkg@version` and release-please's
component-in-tag). To release several packages, push several tags (each gets its
own workflow run).

## Go worker

Each `go/<worker>/` release-ready directory carries its own
`.goreleaser.yaml` and `npm/publish-npm.sh`.

1. Optionally write release notes at `releases/<tag>.md` — for
   `go/workspace/v0.1.0` that is `releases/go/workspace/v0.1.0.md` (nested
   directories mirror the tag). Or update `releases/LATEST.md` mentioning the
   tag; the workflow uses it only when it names the tag being released.
2. Tag and push:

   ```sh
   git tag -a go/workspace/v0.1.0 -m "workspace worker v0.1.0"
   git push origin go/workspace/v0.1.0
   ```

The Go/npm version comes from the tag. Without release notes, GitHub generates
them.

## TypeScript worker

1. Bump only the worker being released:

   ```sh
   cd ts/hello
   npm version 0.3.2 --no-git-tag-version
   cd ../..
   ```

2. Commit the version bump, then tag and push:

   ```sh
   git tag -a ts/hello/v0.3.2 -m "hello-worker v0.3.2"
   git push origin ts/hello/v0.3.2
   ```

The workflow fails fast if the tag version and `ts/<worker>/package.json`
version disagree, or if the tag names an unknown package.

## Retries and secrets

Already-published exact npm versions are skipped, so re-running a failed job or
re-pushing a tag is safe. The workflow needs the repository secret `NPM_TOKEN`
with publish permission for the `@niq.run` npm scope (the built-in
`GITHUB_TOKEN` creates the GitHub Release). When `NPM_TOKEN` is not
configured, the workflow still builds/creates the Go GitHub Release and skips
the npm publish steps with a notice.
