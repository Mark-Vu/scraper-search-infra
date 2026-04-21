.PHONY: deps redis api worker tidy demo down

deps:
	go mod tidy

redis:
	docker compose up -d redis

down:
	docker compose down

api:
	go run ./cmd/api

worker:
	go run ./cmd/worker

tidy:
	go mod tidy

demo:
	@echo "Triggering a few searches..."
	curl -s 'http://localhost:8080/search?q=milk' | jq .
	curl -s 'http://localhost:8080/search?q=milk' | jq .
	curl -s 'http://localhost:8080/search?q=eggs&retailers=fastmart,slowfresh' | jq .
	@echo "Metrics snapshot:"; curl -s 'http://localhost:8080/metrics' | head -n 40
