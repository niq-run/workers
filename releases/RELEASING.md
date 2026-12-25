# 如何发布一个 worker 版本

适用于本仓库的两类 worker：

| 类型 | 目录 | 标签格式 | 发布产物 |
|---|---|---|---|
| Go worker | `go/<worker>/`（当前为 `go/workspace`） | `go/<worker>/vX.Y.Z` | GitHub Release（多平台二进制 + `checksums.txt`）+ npm 主包 + 各平台包 |
| TypeScript worker | `ts/<worker>/` | `ts/<worker>/vX.Y.Z` | 只发布该 worker 对应的 npm 包 |

> 规则：一个标签只发布一个包。标签必须带路径前缀，例如
> `go/workspace/v0.3.0`，不要使用裸 `v0.3.0`。

## 0. 准备

在仓库根目录执行，除非特别说明。

需要：

- `git`、`gh`（已登录，对 `niq-run/workers` 有写权限）
- Go 工具链和 `goreleaser` v2（本地手动发布时需要）
- npm 已登录且有 `@niq.run` scope 的发布权限

本机 npm 默认 registry 可能是镜像（`registry.npmmirror.com`）。检查 npm 登录和查询版本时务必显式指定：

```sh
npm whoami --registry=https://registry.npmjs.org
npm view "@niq.run/<package>@<version>" version --registry=https://registry.npmjs.org
```

GitHub Actions 的 npm 发布需要仓库 secret `NPM_TOKEN`（对 `@niq.run` 有 publish 权限）。检查：

```sh
gh secret list
```

如果 `NPM_TOKEN` 没有配置，Go worker 的 GitHub Release 仍会创建，但 npm 发布步骤会被跳过，需要按下面的“本地手动补发 npm”处理。

## 1. 版本号和发布说明

1. 确认改动已经在 `main` 上并且测试通过。
2. 确定语义化版本 `X.Y.Z`。破坏性变更在 `0.x` 阶段升 minor（例如 `0.2.0 → 0.3.0`）。
3. 写发布说明（可选但推荐）：

   ```text
   releases/go/<worker>/vX.Y.Z.md        # Go worker
   releases/ts/<worker>/vX.Y.Z.md        # TS worker（仅留档；CI 不会自动读取）
   ```

   Go 的 CI 会优先使用 `releases/<tag>.md` 作为 GitHub Release 正文，例如
   `releases/go/workspace/v0.3.0.md`。没有时会尝试 `releases/LATEST.md`，再不济自动生成。

4. 提交并推送 `main`：

   ```sh
   git status --short          # 应只剩本次发布相关文件
   git add <files>
   git commit -m "release: <worker> worker vX.Y.Z"
   git push origin main
   ```

## 2. Go worker 发布（以 workspace 为例）

### 2.1 本地构建与检查（推荐在打标签前跑一次）

```sh
# 测试
cd go && go test ./workspace/... -count=1 && go vet ./workspace/... && cd ..

# 用 goreleaser snapshot 构建全部平台产物
# NIQ_VERSION 必须显式传：标签带路径前缀，不是合法 semver
NIQ_VERSION=X.Y.Z goreleaser release --snapshot --clean \
  --config go/workspace/.goreleaser.yaml

# 检查产物和版本
ls -lh dist/niq-workspace_* dist/checksums.txt
./dist/niq-workspace_darwin_arm64_v8.0/niq-workspace --version
```

产物应包含：

```text
dist/niq-workspace_darwin_amd64.tar.gz
dist/niq-workspace_darwin_arm64.tar.gz
dist/niq-workspace_linux_amd64.tar.gz
dist/niq-workspace_linux_arm64.tar.gz
dist/niq-workspace_windows_amd64.zip
dist/niq-workspace_windows_arm64.zip
dist/checksums.txt
```

Go worker 的 `go/<worker>/npm/package.json` 里版本号保持 `0.0.0` 即可，
发布脚本会用标签版本临时填充主包和各平台包的 `version` 与
`optionalDependencies`。

### 2.2 打标签并推送（走 CI）

```sh
git tag -a go/workspace/vX.Y.Z -m "workspace worker vX.Y.Z"
git push origin go/workspace/vX.Y.Z
```

推送标签会触发 `.github/workflows/release.yml` 的 `Release` workflow：

1. `resolve`：解析标签里的版本，校验 `go/workspace` 结构；
2. `go-release`：在 `go/` 下跑 `go test` 和 `go vet`，用 `goreleaser-action`
   安装 GoReleaser 并构建 snapshot 产物，然后用 `gh` 创建/更新 GitHub Release
   并上传 6 个平台归档和 `checksums.txt`（正文取 `releases/go/workspace/vX.Y.Z.md`）；
3. `go-npm`：下载该 Release 的归档，执行
   `go/workspace/npm/publish-npm.sh X.Y.Z ./dist` 发布 npm 包；如果
   `NPM_TOKEN` 未配置则自动跳过。

观察运行：

```sh
gh run list --workflow Release --limit 3
gh run watch <run-id> --exit-status
```

### 2.3 手动发布 / 补发（CI 失败或没有 `NPM_TOKEN` 时）

发布前先检查标签和 Release 状态：

```sh
git ls-remote --tags origin go/workspace/vX.Y.Z
gh release view go/workspace/vX.Y.Z || true
```

**只建/更新 GitHub Release：**

```sh
# 如还没有 dist/，先跑上面的 goreleaser snapshot 命令
gh release create go/workspace/vX.Y.Z \
  dist/niq-workspace_*.tar.gz dist/niq-workspace_*.zip dist/checksums.txt \
  --title "niq-workspace vX.Y.Z" \
  --notes-file releases/go/workspace/vX.Y.Z.md \
  --verify-tag
```

如果 Release 已存在，改为上传/覆盖资产：

```sh
gh release upload go/workspace/vX.Y.Z \
  dist/niq-workspace_*.tar.gz dist/niq-workspace_*.zip dist/checksums.txt \
  --clobber
```

**发布 npm 包：**

```sh
./go/workspace/npm/publish-npm.sh X.Y.Z ./dist
```

脚本会用 `--registry https://registry.npmjs.org` 发布以下 7 个包，已发布的版本会自动跳过：

```text
@niq.run/workspace-worker@X.Y.Z
@niq.run/workspace-worker-darwin-arm64@X.Y.Z
@niq.run/workspace-worker-darwin-x64@X.Y.Z
@niq.run/workspace-worker-linux-arm64@X.Y.Z
@niq.run/workspace-worker-linux-x64@X.Y.Z
@niq.run/workspace-worker-win32-arm64@X.Y.Z
@niq.run/workspace-worker-win32-x64@X.Y.Z
```

### 2.4 验证 Go worker 发布

npm 新版本可能需要几十秒到一两分钟传播；以官方 registry 为准，不要只看镜像缓存：

```sh
for p in workspace-worker workspace-worker-darwin-arm64 workspace-worker-darwin-x64 \
         workspace-worker-linux-arm64 workspace-worker-linux-x64 \
         workspace-worker-win32-arm64 workspace-worker-win32-x64; do
  printf '%s: ' "$p"
  curl -sS -H 'Cache-Control: no-cache' "https://registry.npmjs.org/@niq.run%2f$p?t=$(date +%s)" \
    | python3 -c 'import sys,json; d=json.load(sys.stdin); print(d.get("dist-tags"))'
done
```

预期都指向 `latest: X.Y.Z`。

GitHub Release 检查：

```sh
gh release view go/workspace/vX.Y.Z \
  --json tagName,isDraft,isPrerelease,assets \
  -q '.tagName, .isDraft, .isPrerelease, (.assets[].name)'
```

应包含 6 个平台归档和 `checksums.txt`，且 tag 指向正确的提交。

## 3. TypeScript worker 发布（以 interface 为例）

TS worker 的版本必须与它的 `package.json` 完全一致；工作流会在版本不一致时直接失败。

```sh
cd ts/interface
npm version X.Y.Z --no-git-tag-version
cd ../..

# 在 ts/ 下执行该 workspace 的检查
cd ts
npm run typecheck -w interface
npm test -w interface
npm run build -w interface
cd ..

# npm 可能同时更新根 workspaces lockfile；两个都 add 即可（无变化不会进提交）
git add ts/interface/package.json ts/package-lock.json
git commit -m "release: interface worker vX.Y.Z"
git push origin main

git tag -a ts/interface/vX.Y.Z -m "interface worker vX.Y.Z"
git push origin ts/interface/vX.Y.Z
```

CI 会：

1. 校验标签版本与 `ts/interface/package.json` 一致；
2. 只对该 workspace 运行 typecheck、测试、构建；
3. 在配置了 `NPM_TOKEN` 时通过 `ts/publish-npm.sh` 发布对应 npm 包；未配置时跳过 npm 发布。
   TS 的 workflow 不创建 GitHub Release。

本地手动补发（如果需要）：

```sh
cd ts
npm run build -w interface
NODE_AUTH_TOKEN=<token> ./publish-npm.sh interface
cd ..
```

验证：

```sh
npm view "@niq.run/<package>@X.Y.Z" version --registry=https://registry.npmjs.org
```

## 4. 常见问题与注意事项

- **标签必须是路径限定形式**：`go/workspace/vX.Y.Z` / `ts/<worker>/vX.Y.Z`，不能是裸 `vX.Y.Z`。
- **不要移动或重打已经发布过的标签**：npm 版本不可覆盖；已发布后只能发下一个版本。
- **goreleaser 版本**：必须用 v2；Go workflow 已显式安装 `goreleaser-action@v6`，本地需自行安装。
- **`NIQ_VERSION` 不能省**：手动跑 GoReleaser 时必须传 `NIQ_VERSION=X.Y.Z`，否则二进制内嵌版本会变成 snapshot/错误值。
- **本地 npm 镜像**：`npm whoami` 不带 `--registry` 可能报未登录；脚本内部已经强制使用 `https://registry.npmjs.org`。
- **npm 传播延迟**：`npm publish` 返回成功不代表 `npm view` 立即可见；等 1–2 分钟并用 cache-busting 查询。
- **CI 失败后的处理**：
  - 若 `go-release` 在构建阶段失败，检查 `gh run view <id> --log-failed`；
  - 若只是 npm job 失败/被跳过，本地执行 `publish-npm.sh` 即可，已发布包会跳过；
  - 手动创建 Release 后，workflow 的 `Create or update GitHub Release` 步骤会用 `--clobber` 更新同一 tag 的资产，不会重复建 Release。
- **发布说明位置**：`releases/<kind>/<worker>/vX.Y.Z.md`（与 tag 路径对应），例如 `releases/go/workspace/v0.3.0.md`。
