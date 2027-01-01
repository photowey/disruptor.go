# 开发指南

## 本地检查

库支持 Go 1.26.4。独立的 `tools` 模块固定 `golayout` 版本，开发工具使用 Go 1.27 或更高版本。
还需要 Git、Bash、Make 和 golangci-lint v2.15.0。手册使用 uv 与 Python 3.12。

```sh
make setup
make check-license-headers
make format
make check
make docs-build
```

`make format` 会重排项目维护的 Go 文件，只读检查使用 `make check-format`。
`make license-headers` 读取 `codequality/HEADER`。
`make check` 校验模块、版权头和布局，再执行 vet、覆盖率测试、乱序竞态测试、lint 和
[基准冒烟测试](benchmarks.zh.md)。`make ci` 是同一入口。
`make compatibility` 使用当前 Go 编译器脱离工作区检查库的兼容性。

## 两仓联调

在两个仓库的共同父目录创建本地工作区。已有工作区时改用 `go work use` 添加模块。

```sh
go work init ./disruptor.go ./pool.go
go test -race -shuffle=on -count=1 ./disruptor.go/... ./pool.go/...
go vet ./disruptor.go/... ./pool.go/...
```

本地路径放在工作区中。在各仓库内运行 `GOWORK=off make check` 可验证独立解析依赖的行为。
这种模式下 Disruptor 使用它自己 `go.mod` 声明的已发布 Pool 版本。

## 修改包

公开契约放在 `pkg/`，内部实现放在 `internal/`。用英文 Go 注释说明所有权、取消和回调语义。
每个包同时维护 `doc.go` 和可执行的 `example_test.go`。先验证修改的行为与错误路径，
再做整仓检查。`docs/design/docs` 下的中英文页面同步维护。
