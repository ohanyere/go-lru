export GOMAXPROCS := 2

.PHONY: build test lint fmt bench run
build:
	go build -p 1 ./...
test:
	go test -p 1 -race ./...
lint:
	test -z "$$(gofmt -l *.go)"
	go vet -p 1 ./...
	golangci-lint run
fmt:
	gofmt -w *.go
bench:
	go test -p 1 -bench . -benchmem
run:
	go test -p 1 -v -run '^ExampleCache$$'
