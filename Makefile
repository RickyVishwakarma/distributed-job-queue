# Convenience targets. On Windows use `make` from Git Bash/WSL, or run the
# underlying commands directly.

COMPOSE := docker compose -f deploy/docker-compose.yml

.PHONY: tidy vet test build up down logs ps fmt

tidy:
	go mod tidy

fmt:
	gofmt -w .

vet:
	go vet ./...

test:
	go test ./... -race -count=1

build:
	go build ./...

# Bring the whole system up (Postgres, Redis, API, workers).
up:
	$(COMPOSE) up --build -d

# Scale workers, e.g. make scale N=4
scale:
	$(COMPOSE) up --build -d --scale worker=$(N)

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps
