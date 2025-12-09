# Temporal PostgreSQL to Cassandra Migration Tool

This tool migrates Temporal workflow data from a PostgreSQL persistence store to a Cassandra persistence store.

## Overview

Temporal supports multiple database backends for persistence. This migration tool handles the ETL (Extract, Transform, Load) process to move data between PostgreSQL and Cassandra, accounting for the significant schema differences between the two.

### Key Schema Differences

| Aspect | PostgreSQL | Cassandra |
|--------|------------|-----------|
| **Executions** | Separate tables for executions, current_executions, transfer_tasks, timer_tasks, etc. | Single `executions` table with `type` column to distinguish row types |
| **UUIDs** | Stored as `BYTEA` | Native `uuid` type |
| **Maps** | Separate tables (activity_info_maps, timer_info_maps, etc.) | Native Cassandra `map<>` collections within executions table |
| **History** | Includes `shard_id` in primary key | Partitioned by `tree_id` only |
| **Tasks** | Separate tables per task type | Consolidated in executions table with type discriminator |

## Prerequisites

1. **Python 3.8 - 3.11** (Python 3.12+ has compatibility issues with cassandra-driver)
2. **Access to source PostgreSQL database** (read-only is sufficient)
3. **Access to target Cassandra cluster** (write access required)
4. **Cassandra keyspace already created** with the Temporal schema

### Create Cassandra Keyspace

Before running the migration, ensure the Cassandra keyspace exists with the proper schema:

```bash
# Using temporal-cassandra-tool
./temporal-cassandra-tool create -k temporal -ep <cassandra-host>

# Or manually
cqlsh -e "CREATE KEYSPACE temporal WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};"
cqlsh -f schema/cassandra/temporal/schema.cql
```

## Installation

```bash
cd /Users/chrisc/src/TemporalMigration

# Create virtual environment with Python 3.11 (required for cassandra-driver compatibility)
python3.11 -m venv venv

# Activate virtual environment
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

## Usage

### Basic Migration

```bash
python migrate.py \
    --pg-host localhost \
    --pg-port 5432 \
    --pg-db temporal \
    --pg-user temporal \
    --pg-password temporal \
    --cassandra-hosts cassandra1,cassandra2,cassandra3 \
    --cassandra-keyspace temporal
```

### Dry Run (Recommended First)

Perform a dry run to validate the migration without writing to Cassandra:

```bash
python migrate.py \
    --pg-host localhost \
    --pg-db temporal \
    --cassandra-hosts localhost \
    --cassandra-keyspace temporal \
    --dry-run
```

### Full Options

```
PostgreSQL Connection:
  --pg-host              PostgreSQL host (default: localhost)
  --pg-port              PostgreSQL port (default: 5432)
  --pg-db                PostgreSQL database (default: temporal)
  --pg-user              PostgreSQL user (optional)
  --pg-password          PostgreSQL password (optional)

PostgreSQL TLS:
  --pg-tls               Enable TLS for PostgreSQL connection
  --pg-tls-ca-cert       Path to CA certificate for PostgreSQL
  --pg-tls-client-cert   Path to client certificate (mutual TLS)
  --pg-tls-client-key    Path to client private key (mutual TLS)
  --pg-tls-no-verify     Disable TLS host verification (insecure)

Cassandra Connection:
  --cassandra-hosts      Cassandra hosts, comma-separated (default: localhost)
  --cassandra-port       Cassandra port (default: 9042)
  --cassandra-keyspace   Cassandra keyspace (default: temporal)
  --cassandra-username   Cassandra username (optional)
  --cassandra-password   Cassandra password (optional)
  --cassandra-datacenter Cassandra datacenter (default: datacenter1)

Cassandra TLS:
  --cassandra-tls             Enable TLS for Cassandra connection
  --cassandra-tls-ca-cert     Path to CA certificate for Cassandra
  --cassandra-tls-client-cert Path to client certificate (mutual TLS)
  --cassandra-tls-client-key  Path to client private key (mutual TLS)
  --cassandra-tls-no-verify   Disable TLS host verification (insecure)

Migration:
  --batch-size       Batch size for reading/writing (default: 100)
  --max-workers      Max parallel workers (default: 4)
  --dry-run          Perform dry run without writing
  --skip-tasks       Skip migrating tasks
  --skip-history     Skip migrating history
```

### TLS Examples

**PostgreSQL with TLS (verify server certificate):**
```bash
python migrate.py \
    --pg-host pg.example.com \
    --pg-tls \
    --pg-tls-ca-cert /path/to/ca.crt \
    --cassandra-hosts localhost
```

**PostgreSQL with TLS (no verification - for self-signed certs):**
```bash
python migrate.py \
    --pg-host pg.example.com \
    --pg-tls \
    --pg-tls-no-verify \
    --cassandra-hosts localhost
```

**Cassandra with mutual TLS (client certificates):**
```bash
python migrate.py \
    --pg-host localhost \
    --cassandra-hosts cass.example.com \
    --cassandra-tls \
    --cassandra-tls-ca-cert /path/to/ca.crt \
    --cassandra-tls-client-cert /path/to/client.crt \
    --cassandra-tls-client-key /path/to/client.key
```

**Both databases with TLS:**
```bash
python migrate.py \
    --pg-host pg.example.com \
    --pg-tls \
    --pg-tls-ca-cert /path/to/pg-ca.crt \
    --cassandra-hosts cass.example.com \
    --cassandra-tls \
    --cassandra-tls-ca-cert /path/to/cass-ca.crt
```

### Concurrency

The migration tool supports concurrent processing to speed up migration of large datasets. Use `--max-workers` to control the level of parallelism:

```bash
# Use 8 concurrent workers (default is 4)
python migrate.py \
    --pg-host pg.example.com \
    --cassandra-hosts cass.example.com \
    --max-workers 8 \
    --batch-size 500
```

**Concurrency recommendations:**
- **Small datasets (<100K workflows)**: Use default (4 workers)
- **Medium datasets (100K-1M workflows)**: Use 8-16 workers
- **Large datasets (>1M workflows)**: Use 16-32 workers, monitor database load

**Note**: Higher concurrency increases load on both source and target databases. Monitor database performance and adjust accordingly.

## Migration Process

The migration runs in the following order:

1. **Namespaces** - Migrates namespace definitions
2. **Shards** - Migrates shard metadata
3. **Executions** - Migrates workflow executions with all associated data:
   - Activity info maps
   - Timer info maps
   - Child execution info maps
   - Request cancel info maps
   - Signal info maps
   - Signals requested sets
   - Buffered events
4. **History** - Migrates history nodes and trees
5. **Tasks** - Migrates transfer, timer, replication, and visibility tasks
6. **Queues** - Migrates queue messages and metadata
7. **Cluster Metadata** - Migrates cluster configuration

## Performance Considerations

### For Large Datasets (Millions of Workflows)

1. **Increase batch size** for better throughput:
   ```bash
   --batch-size 500
   ```

2. **Run during low-traffic periods** to minimize impact on the source database

3. **Consider running in stages**:
   ```bash
   # First: Migrate namespaces, shards, and metadata
   python migrate.py --skip-tasks --skip-history ...
   
   # Then: Migrate history (often the largest dataset)
   python migrate.py --skip-tasks ...
   
   # Finally: Migrate tasks
   python migrate.py ...
   ```

4. **Monitor Cassandra compaction** - Large imports may trigger significant compaction

### Estimated Time

| Dataset Size | Estimated Time |
|--------------|----------------|
| 100K workflows | ~30 minutes |
| 1M workflows | ~5 hours |
| 10M workflows | ~2 days |

*Times vary based on network latency, hardware, and data complexity.*

## Validation

After migration, validate the data:

```bash
# Compare counts
psql -h pg-host -d temporal -c "SELECT COUNT(*) FROM executions;"
cqlsh cassandra-host -e "SELECT COUNT(*) FROM temporal.executions WHERE type=1 ALLOW FILTERING;"

# Verify a specific workflow
cqlsh cassandra-host -e "SELECT * FROM temporal.executions WHERE shard_id=1 AND type=1 LIMIT 1;"
```

## Troubleshooting

### Connection Issues

**PostgreSQL:**
```bash
# Test connection
psql -h <host> -p <port> -U <user> -d <database> -c "SELECT 1;"
```

**Cassandra:**
```bash
# Test connection
cqlsh <host> <port> -e "DESCRIBE KEYSPACES;"
```

### Memory Issues

If you encounter memory issues with large datasets:
- Reduce `--batch-size`
- Ensure adequate memory for Python process
- Consider running on a machine closer to the databases

### Timeout Issues

For Cassandra timeouts:
- Increase Cassandra client timeout in the code
- Reduce batch size
- Check Cassandra cluster health

## Limitations

1. **Active workflows** - This tool migrates data at rest. Active workflows should be drained before migration.

2. **Visibility data** - If using Elasticsearch for visibility, that data is not migrated by this tool.

3. **Task queue data** - Task queue assignments may need to be re-established after migration.

4. **Cluster membership** - Cluster membership data is transient and will be re-established when servers start.

## Rollback

If migration fails or needs to be rolled back:

1. **Stop Temporal servers** pointing to Cassandra
2. **Truncate Cassandra tables**:
   ```cql
   TRUNCATE temporal.executions;
   TRUNCATE temporal.history_node;
   TRUNCATE temporal.history_tree;
   -- etc.
   ```
3. **Restart Temporal servers** pointing to PostgreSQL

## Support

For issues specific to this migration tool, please file an issue in the repository.

For general Temporal questions, see:
- [Temporal Documentation](https://docs.temporal.io/)
- [Temporal Community Slack](https://temporal.io/slack)
