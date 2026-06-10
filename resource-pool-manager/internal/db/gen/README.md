# How to generate codes for dci_manager/resource-pool-manager/internal/db

## Preparation
You need to install below tools at first.
- Docker
- Go
- yq
    - you can skip installing yq if you edit yaml file manually.

## Generation
The execution path is assumed to be this folder.

1. Abstract scheme for Database from `dci_manager/others/configuration-management-database/database-cluster/database-init.yaml`,
    and generate sql file.
    ```sh
    $ DATABASE_INIT_YAML_PATH=../../../../others/configuration-management-database/database-cluster/database-init.yaml
    $ yq '.data."create-tables.sql"' ${DATABASE_INIT_YAML_PATH} > create-tables.sql
    ```

2. Launch postgres by docker
    - change port if the port is in use.
    ```sh
    $ CONTAINER_NAME_POSTGRES=postgres-code-gen
    $ PORT_POSTGRES=50000
    $ docker run \
        --name ${CONTAINER_NAME_POSTGRES} \
        -e POSTGRES_PASSWORD=resource-pool-manager-gen-code \
        -p ${PORT_POSTGRES}:5432 \
        -d \
        postgres:latest
    ```

3. Create table into launched postgres
    - if you want to change `user` and `dbname`, you need to change options at `4.`.
    ```sh
    $ docker exec \
        -i \
        ${CONTAINER_NAME_POSTGRES} \
        psql -U postgres -d postgres < create-tables.sql
    ```

4. Generate code from scheme in database.
    ```sh
    $ go run main.go --port ${PORT_POSTGRES}
    ```
    **Note**:
    - model/common.go will not be automatically generated.

    **Usage**:
    ```sh
    $ go run main.go -h
    Usage of main:
    -dbname string
            dbname of PostgreSQL. (default "postgres")
    -host string
            host of PostgreSQL. (default "127.0.0.1")
    -password string
            password of PostgreSQL. (default "resource-pool-manager-gen-code")
    -port string
            port of PostgreSQL. (default "50000")
    -user string
            user of PostgreSQL. (default "postgres")
    ```

5. Stop and remove docker container of postgres after finished
    ```sh
    $ docker stop ${CONTAINER_NAME_POSTGRES}
    $ docker rm ${CONTAINER_NAME_POSTGRES}
    ```
