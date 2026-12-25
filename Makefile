NAME=node-scheduler
.PHONY: build test vet
export CGO_ENABLED=1
build:
	mkdir -p build
	go build -o build/$(NAME) ./cmd/$(NAME)
test:
	go test -count=1 ./...
	go test -race -count=1 ./...
vet:
	go vet ./...
test: common-test
.PHONY: common-test
common-test:
	cd common && go test -count=1 ./... && go test -race -count=1 ./...
vet: common-vet
.PHONY: common-vet
common-vet:
	cd common && go vet ./...
