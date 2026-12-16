.PHONY: build test vet package clean

BINARY := bin/big-boi-home

build:
	CGO_ENABLED=0 go build -trimpath -o $(BINARY) ./cmd/big-boi-home

test:
	go test -race ./...

vet:
	go vet ./...

package:
	node scripts/package-plugin-release.mjs --all-targets --version ci-local

clean:
	rm -rf bin dist-release dist-stage
