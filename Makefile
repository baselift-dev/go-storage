.DEFAULT_GOAL := test

.PHONY: build test e2e-rest e2e-tus e2e-s3 e2e-multitenant e2e-vector-s3 e2e-iceberg-polaris e2e-iceberg-provider acceptance-up acceptance-smoke acceptance-status run worker docker-up docker-down docker-logs

build:
	go build ./cmd/storage-api

test:
	go test ./...

e2e-rest:
	bash scripts/e2e-rest.sh

e2e-tus:
	bash scripts/e2e-tus.sh

e2e-s3:
	bash scripts/e2e-s3.sh

e2e-multitenant:
	bash scripts/e2e-multitenant.sh

e2e-vector-s3:
	bash scripts/test-vector-s3-provider.sh

e2e-iceberg-polaris:
	bash scripts/e2e-iceberg-polaris.sh

e2e-iceberg-provider:
	bash scripts/e2e-iceberg-provider.sh

acceptance-up:
	bash performance/run.sh up

acceptance-smoke:
	bash performance/run.sh smoke

acceptance-status:
	bash performance/run.sh status

run:
	go run ./cmd/storage-api

worker:
	PG_QUEUE_ENABLE=true go run ./cmd/storage-worker

docker-up:
	docker compose up --build --wait

docker-down:
	docker compose down --volumes --remove-orphans

docker-logs:
	docker compose logs --tail=200 storage-api
