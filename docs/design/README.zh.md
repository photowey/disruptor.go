# 手册维护

[English](README.md) | [简体中文](README.zh.md)

[在线手册](https://photowey.github.io/disruptor.go/zh/)采用 MkDocs Material、Python 3.12 和 uv。
在仓库根目录运行以下目标，使用 Ctrl+C 结束预览。

```sh
make docs-setup
make docs-serve
make docs-build
```

预览[英文页面](http://127.0.0.1:8000/disruptor.go/)和[简体中文页面](http://127.0.0.1:8000/disruptor.go/zh/)。
可以用 `DOCS_SITE_URL` 覆盖站点地址，末尾保留斜杠。

`docs/page.md` 和 `docs/page.zh.md` 成对维护，在 `mkdocs.yml` 的两份导航中登记页面。
可运行代码保持一致，图中标签分别翻译。`docs-build` 执行严格构建及站点测试。
另需在浏览器中检查 Mermaid 的渲染效果。`uv.lock` 固定文档依赖，`site/` 和 `.venv/` 留在本地。

## 发布到 GitHub Pages

Quality 在推送和拉取请求中构建并测试手册。发布新的稳定版后，Docs Pages 从该版本的标签
构建站点。只有标记为 Latest 的稳定版可以部署。英文版位于站点根目录，简体中文版位于 `zh/`。

首次发布时，在 Settings → Pages 中选择 GitHub Actions，并在 `github-pages` 环境中允许
分支 `main` 和标签 `v*`。需要重新部署时，在仓库根目录执行以下命令。

```sh
tag=$(gh release view --json tagName --jq .tagName)
gh workflow run docs-pages.yml --ref main -f release_tag="$tag"
```
