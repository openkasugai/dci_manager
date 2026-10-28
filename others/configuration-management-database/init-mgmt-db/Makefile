PG_HOST ?= 127.0.0.1
PG_PORT ?= 5432
PG_USER ?= postgres
PG_DBNAME ?= app
PG_PASSWORD ?=
GEN ?= copy

.PHONY: all tidy gen initdb build clean

all: initdb

tidy:
	go mod tidy

gen:
	go run ./gen \
		-host $(PG_HOST) \
		-port $(PG_PORT) \
		-user $(PG_USER) \
		-dbname $(PG_DBNAME) \
		-password "$(PG_PASSWORD)"

gen/model gen/query:
	@if [ ! -d "gen/model" ] || [ ! -d "gen/query" ]; then \
		if [ "$(GEN)" = "gen" ]; then \
			$(MAKE) gen; \
		elif [ "$(GEN)" = "copy" ]; then \
			cp -r ../../../resource-pool-manager/internal/db/model gen/model; \
			cp -r ../../../resource-pool-manager/internal/db/query gen/query; \
			find gen/query -name "*.go" -exec sed -i 's|resource-pool-manager/internal/db/model|init-mgmt-db/gen/model|g' {} +; \
		fi; \
	fi

initdb: gen/model gen/query
	go run . \
		--password="$(PG_PASSWORD)"

build: gen/model gen/query
	go build -o init-mgmt-db .

clean:
	rm -rf ./gen/model ./gen/query init-mgmt-db

#
# PostgreSQL dry-run
#
DRYRUN_CONTAINER_NAME ?= init-mgmt-db-dryrun
DRYRUN_CONTAINER_IMAGE ?= ghcr.io/cloudnative-pg/postgresql:17.0
DRYRUN_PASSWORD ?= dryrun-password

DATABASE_INIT_YAML_PATH ?= ../database-cluster/database-init.yaml
DRYRUN_SQL_FILE ?= ./create-tables.sql

$(DRYRUN_SQL_FILE): $(DATABASE_INIT_YAML_PATH)
	yq '.data."create-tables.sql"' $< > $@

.PHONY: initdb-dryrun

initdb-dryrun: $(DRYRUN_SQL_FILE) gen/model gen/query
	@set -e; \
	trap 'docker rm -f $(DRYRUN_CONTAINER_NAME) >/dev/null 2>&1 || true; \
		rm -f $(DRYRUN_SQL_FILE)' EXIT; \
	\
	echo "=== start postgres container ==="; \
	docker run \
		--name $(DRYRUN_CONTAINER_NAME) \
		-e POSTGRES_DB=app \
		-e POSTGRES_USER=postgres \
		-e POSTGRES_PASSWORD=$(DRYRUN_PASSWORD) \
		-p 5432:5432 \
		-d \
		$(DRYRUN_CONTAINER_IMAGE); \
	\
	echo "=== wait for postgres ==="; \
	until docker exec $(DRYRUN_CONTAINER_NAME) pg_isready -U postgres >/dev/null 2>&1; do \
		sleep 5; \
	done; \
	\
	echo "=== create tables ==="; \
	docker exec -i $(DRYRUN_CONTAINER_NAME) \
		psql -U postgres -d app < $(DRYRUN_SQL_FILE); \
	\
	echo "=== run initdb ==="; \
	go run . --password="$(DRYRUN_PASSWORD)"; \
	\
	echo "=== cleanup ==="; \
	docker rm -f $(DRYRUN_CONTAINER_NAME); \
	rm -f $(DRYRUN_SQL_FILE)
	
