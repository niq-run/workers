GO      ?= go
PKG     := ./cmd
VERSION ?= $(shell git describe --tags --match "go/workspace/v*" --always --dirty 2>/dev/null | sed "s@^go/workspace/v@@" || echo dev)

# Shared build output under go/bin (ignored by the repo's .gitignore).
BIN_DIR ?= ../bin
BIN     ?= $(BIN_DIR)/niq-workspace

PREFIX  ?= $(HOME)/.local/bin
ARGS    ?=

.PHONY: all build test race vet fmt check clean install run

all: build

build:
	@mkdir -p "$(dir $(BIN))"
	$(GO) build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o "$(BIN)" $(PKG)
	@echo "built $(BIN)"

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -w .

check: vet test

clean:
	rm -f "$(BIN)"

install: build
	@mkdir -p "$(PREFIX)"
	ln -sf "$(abspath $(BIN))" "$(PREFIX)/niq-workspace"
	@echo "installed $(PREFIX)/niq-workspace → $(abspath $(BIN))"

run:
	$(GO) run -ldflags "-X main.version=$(VERSION)" $(PKG) $(ARGS)
