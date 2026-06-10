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
