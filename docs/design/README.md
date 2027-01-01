# Manual maintenance

[English](README.md) | [简体中文](README.zh.md)

The [online manual](https://photowey.github.io/disruptor.go/) uses MkDocs Material, Python 3.12 and uv.
Run these targets from the repository root. Stop the preview with Ctrl+C.

```sh
make docs-setup
make docs-serve
make docs-build
```

Preview [English](http://127.0.0.1:8000/disruptor.go/) and [简体中文](http://127.0.0.1:8000/disruptor.go/zh/).
Set `DOCS_SITE_URL` to override the base URL, including the trailing slash.

Pair `docs/page.md` with `docs/page.zh.md` and register both navigation entries in
`mkdocs.yml`. Keep runnable code identical and translate diagram labels.
`docs-build` runs the strict build and site tests. Check Mermaid rendering
in the browser as well. The checked-in `uv.lock` fixes dependency versions.
Generated `site/` and `.venv/` directories stay local.

## Publish to GitHub Pages

Quality builds and tests the manual on pushes and pull requests. When a stable
release is published, Docs Pages builds the site from its tag. Only the latest
stable release can deploy. English lives at the site root and Simplified Chinese
under `zh/`.

For the first deployment, select GitHub Actions under Settings → Pages. Allow
the `main` branch and `v*` tags in the `github-pages` environment. To redeploy the
current release, run these commands from the repository root.

```sh
tag=$(gh release view --json tagName --jq .tagName)
gh workflow run docs-pages.yml --ref main -f release_tag="$tag"
```
