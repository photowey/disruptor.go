# 手册维护

[English](README.md) | [简体中文](README.zh.md)

[使用手册](docs/index.zh.md)采用 MkDocs Material、Python 3.12 和 uv。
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
