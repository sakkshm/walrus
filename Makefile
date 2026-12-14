.PHONY: build build-cli docker-build test vet run up down clean

build:
	mkdir -p bin
	go build -o bin/walrus ./cmd/walrus

build-cli:
	mkdir -p bin
	go build -o bin/walrus-cli ./cmd/walrus-cli

docker-build:
	docker build -t walrus:local .

test:
	go test ./...

vet:
	go vet ./...

run:
	go run ./cmd/walrus $(ARGS)

up:
	docker compose up -d --build

down:
	docker compose down

clean:
	rm -rf bin
