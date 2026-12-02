#!/usr/bin/env bash
# 所有 go/docker 命令前先 source 本文件：sandbox 不允许写 $HOME，缓存必须落在仓内。
export GOPROXY=https://goproxy.cn,direct
export GOPATH="$PWD/.cache/gopath"
export GOMODCACHE="$PWD/.cache/mod"
export GOCACHE="$PWD/.cache/go-build"
export GOBIN="$PWD/.bin"
export PATH="$GOBIN:$PATH"
export CGO_ENABLED=0
export GOTOOLCHAIN=local
