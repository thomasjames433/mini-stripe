.PHONY: up down migrate db-reset test

up:
	docker compose up -d

down:
	docker compose down

migrate:
	docker compose exec -T postgres psql -U ministripe -d ministripe < migrations/001_init.sql
	docker compose exec -T postgres psql -U ministripe -d ministripe -c "\dt"

db-reset:
	docker compose exec -T postgres psql -U ministripe -d ministripe -c "DROP SCHEMA public CASCADE; CREATE SCHEMA public;"
	$(MAKE) migrate

test:
	go test -v -race ./...