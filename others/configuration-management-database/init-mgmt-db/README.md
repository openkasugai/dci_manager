## Usage

### 1. Port-forward to the database

```
kubectl port-forward -n database svc/database-cluster-rw 5432:5432 --address 0.0.0.0
```

### 2. Get database credentials

```
PG_PASSWORD=$(kubectl get secrets -n database database-cluster-app -o jsonpath='{.data.password}' | base64 -d)
```

### 3. Initialize database

```
make initdb
```

### 4. Build binary (optional)

To compile the binary instead of running directly:

```
make build
```

The compiled executable will be created as `./init-mgmt-db`. You can then run it with:

```
./init-mgmt-db --password="$PG_PASSWORD"
```

#### Configuration

All make targets (`initdb`, `build`, `gen`) automatically handle the generated code dependencies:

- **Default behavior** (`GEN=copy`): Copies `resource-pool-manager/internal/db/model` and `resource-pool-manager/internal/db/query` into `gen/`
- **Code generation mode** (`GEN=gen`): Runs `make gen` to generate code from the live PostgreSQL database

**To use code generation mode:**

```
GEN=gen make build
# or
GEN=gen make initdb
```

The generated code will be created in `gen/model/` and `gen/query/` directories.
