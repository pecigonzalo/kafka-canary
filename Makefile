.PHONY: build
build:
	go build -v ./cmd/kafka-canary

.PHONY: test
test:
	go test -short -v -cover -race ./...

.PHONY: test-integration
test-integration:
	go test -v -cover -race ./integration/...

.PHONY: fmt
fmt:
	gofmt -l -s -w ./
	goimports -l --local "github.com/pecigonzalo/kafka-canary" -w ./

.PHONY: lint
lint:
	golangci-lint run

.PHONY: generate
generate:
	go generate ./...
