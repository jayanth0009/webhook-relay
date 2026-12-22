.PHONY: build test run demo fmt

build:
	go build -o bin/webhookd ./cmd/webhookd
	go build -o bin/echo-target ./cmd/echo-target

test:
	go vet ./...
	go test ./...

run: build
	./bin/webhookd -target http://127.0.0.1:9180/hooks -secret demo-secret

demo: build
	./scripts/demo.sh

fmt:
	gofmt -l -w .
