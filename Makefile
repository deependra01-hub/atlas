SHELL := powershell.exe

.PHONY: build run migrate test test-race clean compose-up compose-down proto

build:
	go build ./cmd/...

run:
	go run ./cmd/api

migrate:
	go run ./cmd/migrate

test:
	go test ./...

test-race:
	go test -race ./...

proto:
	@Write-Host "Proto generation is scaffolded; add protoc tooling when codegen is introduced."

compose-up:
	docker compose up --build

compose-down:
	docker compose down -v

clean:
	go clean ./...
	if (Test-Path bin) { Remove-Item -Recurse -Force bin }
