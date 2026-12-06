BINARY := aurproxy
PKG := ./cmd/aurproxy
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)

.PHONY: all test test-race build build-slim build-linux-amd64 build-linux-arm64 build-darwin-arm64 build-all clean

all: test build

test:
	go test ./...

test-race:
	go test -race -count=1 ./...

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY) $(PKG)

build-slim:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -tags "noaws noazure" -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY)-slim-linux-amd64 $(PKG)

build-linux-amd64:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY)-linux-amd64 $(PKG)

build-linux-arm64:
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY)-linux-arm64 $(PKG)

build-darwin-arm64:
	CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY)-darwin-arm64 $(PKG)

build-all: build-linux-amd64 build-linux-arm64 build-darwin-arm64

clean:
	rm -rf dist
