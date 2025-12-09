#!/usr/bin/env python3
"""
Temporal PostgreSQL to Cassandra Migration Tool

This script migrates Temporal workflow data from PostgreSQL to Cassandra.
It handles the schema differences between the two persistence stores.

Key Schema Differences:
- PostgreSQL uses separate tables for executions, tasks, timers, etc.
- Cassandra consolidates many entities into a single 'executions' table with a 'type' column
- PostgreSQL uses BYTEA for UUIDs; Cassandra uses native UUID type
- Cassandra uses map/set collections for activity_map, timer_map, etc.

Usage:
    python migrate.py --pg-host localhost --pg-port 5432 --pg-db temporal \
                      --cassandra-hosts localhost --cassandra-keyspace temporal \
                      --batch-size 1000

Requirements:
    pip install psycopg2-binary cassandra-driver tqdm
"""

import argparse
import logging
import os
import ssl
import sys
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed
import struct


class ThreadSafeCounter:
    """Thread-safe counter for tracking statistics"""
    def __init__(self, initial: int = 0):
        self._value = initial
        self._lock = threading.Lock()
    
    def increment(self, amount: int = 1) -> int:
        with self._lock:
            self._value += amount
            return self._value
    
    @property
    def value(self) -> int:
        with self._lock:
            return self._value


class FailureTracker:
    """Thread-safe tracker for migration failures with detailed information"""
    def __init__(self):
        self._failures: List[Dict[str, Any]] = []
        self._lock = threading.Lock()
    
    def add_failure(self, entity_type: str, identifier: str, error: str, details: Optional[Dict] = None):
        """Record a failure with details"""
        with self._lock:
            self._failures.append({
                'type': entity_type,
                'id': identifier,
                'error': str(error),
                'details': details or {},
                'timestamp': datetime.now().isoformat()
            })
    
    def get_failures(self) -> List[Dict]:
        """Get all recorded failures"""
        with self._lock:
            return list(self._failures)
    
    def get_failure_count(self) -> int:
        """Get total failure count"""
        with self._lock:
            return len(self._failures)
    
    def get_failures_by_type(self, entity_type: str) -> List[Dict]:
        """Get failures filtered by entity type"""
        with self._lock:
            return [f for f in self._failures if f['type'] == entity_type]

# Note: For Python 3.12+, asyncore was removed. Use Python 3.11 or earlier,
# or install twisted and use TwistedConnection.
default_connection_class = None

try:
    import psycopg2
    import psycopg2.extras
    from cassandra.cluster import Cluster
    from cassandra.query import BatchStatement, SimpleStatement, ConsistencyLevel
    from cassandra.policies import DCAwareRoundRobinPolicy
    from tqdm import tqdm
except ImportError as e:
    print(f"Missing required dependency: {e}")
    print("Install with: pip install psycopg2-binary cassandra-driver tqdm")
    print("Note: Use Python 3.11 or earlier for best compatibility")
    sys.exit(1)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# Cassandra row types (from schema)
class RowType:
    SHARD = 0
    EXECUTION = 1
    TRANSFER_TASK = 2
    TIMER_TASK = 3
    REPLICATION_TASK = 4
    VISIBILITY_TASK = 5


@dataclass
class MigrationConfig:
    """Configuration for the migration"""
    # PostgreSQL settings
    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: Optional[str] = None
    pg_password: Optional[str] = None
    
    # PostgreSQL TLS settings
    pg_tls_enabled: bool = False
    pg_tls_ca_cert: Optional[str] = None  # Path to CA certificate
    pg_tls_client_cert: Optional[str] = None  # Path to client certificate
    pg_tls_client_key: Optional[str] = None  # Path to client private key
    pg_tls_verify: bool = True  # Verify server certificate
    
    # Cassandra settings
    cassandra_hosts: List[str] = field(default_factory=list)
    cassandra_keyspace: str = 'temporal'
    cassandra_port: int = 9042
    cassandra_username: Optional[str] = None
    cassandra_password: Optional[str] = None
    cassandra_datacenter: str = 'datacenter1'
    
    # Cassandra TLS settings
    cassandra_tls_enabled: bool = False
    cassandra_tls_ca_cert: Optional[str] = None  # Path to CA certificate
    cassandra_tls_client_cert: Optional[str] = None  # Path to client certificate
    cassandra_tls_client_key: Optional[str] = None  # Path to client private key
    cassandra_tls_verify: bool = True  # Verify server certificate
    
    # Migration settings
    batch_size: int = 100
    max_workers: int = 4
    dry_run: bool = False
    skip_tasks: bool = False
    skip_history: bool = False


class PostgreSQLReader:
    """Reads data from PostgreSQL Temporal database"""
    
    def __init__(self, config: MigrationConfig):
        self.config = config
        self.conn = None
    
    def connect(self):
        """Establish connection to PostgreSQL"""
        # Build connection parameters
        conn_params = {
            'host': self.config.pg_host,
            'port': self.config.pg_port,
            'database': self.config.pg_db,
        }
        
        # Add credentials if provided
        if self.config.pg_user:
            conn_params['user'] = self.config.pg_user
        if self.config.pg_password:
            conn_params['password'] = self.config.pg_password
        
        # Configure TLS/SSL if enabled
        if self.config.pg_tls_enabled:
            if self.config.pg_tls_verify:
                # Full verification
                conn_params['sslmode'] = 'verify-full'
            else:
                # Encrypted but no host verification
                conn_params['sslmode'] = 'require'
            
            # Add certificate paths if provided
            if self.config.pg_tls_ca_cert:
                conn_params['sslrootcert'] = self.config.pg_tls_ca_cert
            if self.config.pg_tls_client_cert:
                conn_params['sslcert'] = self.config.pg_tls_client_cert
            if self.config.pg_tls_client_key:
                conn_params['sslkey'] = self.config.pg_tls_client_key
            
            logger.info(f"PostgreSQL TLS enabled (verify={self.config.pg_tls_verify})")
        
        self.conn = psycopg2.connect(**conn_params)
        self.conn.set_session(readonly=True)
        logger.info(f"Connected to PostgreSQL at {self.config.pg_host}:{self.config.pg_port}")
    
    def close(self):
        """Close PostgreSQL connection"""
        if self.conn:
            self.conn.close()
    
    def _bytes_to_uuid(self, data: bytes) -> Optional[uuid.UUID]:
        """Convert PostgreSQL BYTEA to UUID"""
        if data is None:
            return None
        if len(data) == 16:
            return uuid.UUID(bytes=bytes(data))
        # Try to decode as string UUID
        try:
            return uuid.UUID(data.decode('utf-8'))
        except:
            return uuid.UUID(bytes=bytes(data[:16]))
    
    def get_table_count(self, table: str) -> int:
        """Get row count for a table"""
        with self.conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            return cur.fetchone()[0]
    
    def read_shards(self) -> List[Dict]:
        """Read all shards"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("SELECT shard_id, range_id, data, data_encoding FROM shards")
            return [dict(row) for row in cur.fetchall()]
    
    def read_namespaces(self) -> List[Dict]:
        """Read all namespaces"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT partition_id, id, name, notification_version, 
                       data, data_encoding, is_global 
                FROM namespaces
            """)
            return [dict(row) for row in cur.fetchall()]
    
    def read_executions_batch(self, offset: int, limit: int) -> List[Dict]:
        """Read executions in batches"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT shard_id, namespace_id, workflow_id, run_id,
                       next_event_id, last_write_version, data, data_encoding,
                       state, state_encoding, db_record_version
                FROM executions
                ORDER BY shard_id, namespace_id, workflow_id, run_id
                OFFSET %s LIMIT %s
            """, (offset, limit))
            return [dict(row) for row in cur.fetchall()]
    
    def read_current_executions_batch(self, offset: int, limit: int) -> List[Dict]:
        """Read current executions in batches"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT shard_id, namespace_id, workflow_id, run_id,
                       create_request_id, state, status, start_version,
                       start_time, last_write_version, data, data_encoding
                FROM current_executions
                ORDER BY shard_id, namespace_id, workflow_id
                OFFSET %s LIMIT %s
            """, (offset, limit))
            return [dict(row) for row in cur.fetchall()]
    
    def read_activity_info_maps(self, shard_id: int, namespace_id: bytes, 
                                 workflow_id: str, run_id: bytes) -> Dict[int, bytes]:
        """Read activity info maps for an execution"""
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT schedule_id, data 
                FROM activity_info_maps
                WHERE shard_id = %s AND namespace_id = %s 
                      AND workflow_id = %s AND run_id = %s
            """, (shard_id, namespace_id, workflow_id, run_id))
            return {row[0]: bytes(row[1]) for row in cur.fetchall()}
    
    def read_timer_info_maps(self, shard_id: int, namespace_id: bytes,
                              workflow_id: str, run_id: bytes) -> Dict[str, bytes]:
        """Read timer info maps for an execution"""
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT timer_id, data 
                FROM timer_info_maps
                WHERE shard_id = %s AND namespace_id = %s 
                      AND workflow_id = %s AND run_id = %s
            """, (shard_id, namespace_id, workflow_id, run_id))
            return {row[0]: bytes(row[1]) for row in cur.fetchall()}
    
    def read_child_execution_info_maps(self, shard_id: int, namespace_id: bytes,
                                        workflow_id: str, run_id: bytes) -> Dict[int, bytes]:
        """Read child execution info maps"""
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT initiated_id, data 
                FROM child_execution_info_maps
                WHERE shard_id = %s AND namespace_id = %s 
                      AND workflow_id = %s AND run_id = %s
            """, (shard_id, namespace_id, workflow_id, run_id))
            return {row[0]: bytes(row[1]) for row in cur.fetchall()}
    
    def read_request_cancel_info_maps(self, shard_id: int, namespace_id: bytes,
                                       workflow_id: str, run_id: bytes) -> Dict[int, bytes]:
        """Read request cancel info maps"""
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT initiated_id, data 
                FROM request_cancel_info_maps
                WHERE shard_id = %s AND namespace_id = %s 
                      AND workflow_id = %s AND run_id = %s
            """, (shard_id, namespace_id, workflow_id, run_id))
            return {row[0]: bytes(row[1]) for row in cur.fetchall()}
    
    def read_signal_info_maps(self, shard_id: int, namespace_id: bytes,
                               workflow_id: str, run_id: bytes) -> Dict[int, bytes]:
        """Read signal info maps"""
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT initiated_id, data 
                FROM signal_info_maps
                WHERE shard_id = %s AND namespace_id = %s 
                      AND workflow_id = %s AND run_id = %s
            """, (shard_id, namespace_id, workflow_id, run_id))
            return {row[0]: bytes(row[1]) for row in cur.fetchall()}
    
    def read_signals_requested(self, shard_id: int, namespace_id: bytes,
                                workflow_id: str, run_id: bytes) -> set:
        """Read signals requested set"""
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT signal_id 
                FROM signals_requested_sets
                WHERE shard_id = %s AND namespace_id = %s 
                      AND workflow_id = %s AND run_id = %s
            """, (shard_id, namespace_id, workflow_id, run_id))
            return {row[0] for row in cur.fetchall()}
    
    def read_buffered_events(self, shard_id: int, namespace_id: bytes,
                              workflow_id: str, run_id: bytes) -> List[Tuple[bytes, str]]:
        """Read buffered events"""
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT data, data_encoding 
                FROM buffered_events
                WHERE shard_id = %s AND namespace_id = %s 
                      AND workflow_id = %s AND run_id = %s
                ORDER BY id
            """, (shard_id, namespace_id, workflow_id, run_id))
            return [(bytes(row[0]), row[1]) for row in cur.fetchall()]
    
    def read_transfer_tasks_batch(self, offset: int, limit: int) -> List[Dict]:
        """Read transfer tasks in batches"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT shard_id, task_id, data, data_encoding
                FROM transfer_tasks
                ORDER BY shard_id, task_id
                OFFSET %s LIMIT %s
            """, (offset, limit))
            return [dict(row) for row in cur.fetchall()]
    
    def read_timer_tasks_batch(self, offset: int, limit: int) -> List[Dict]:
        """Read timer tasks in batches"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT shard_id, visibility_timestamp, task_id, data, data_encoding
                FROM timer_tasks
                ORDER BY shard_id, visibility_timestamp, task_id
                OFFSET %s LIMIT %s
            """, (offset, limit))
            return [dict(row) for row in cur.fetchall()]
    
    def read_replication_tasks_batch(self, offset: int, limit: int) -> List[Dict]:
        """Read replication tasks in batches"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT shard_id, task_id, data, data_encoding
                FROM replication_tasks
                ORDER BY shard_id, task_id
                OFFSET %s LIMIT %s
            """, (offset, limit))
            return [dict(row) for row in cur.fetchall()]
    
    def read_visibility_tasks_batch(self, offset: int, limit: int) -> List[Dict]:
        """Read visibility tasks in batches"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT shard_id, task_id, data, data_encoding
                FROM visibility_tasks
                ORDER BY shard_id, task_id
                OFFSET %s LIMIT %s
            """, (offset, limit))
            return [dict(row) for row in cur.fetchall()]
    
    def read_history_nodes_batch(self, offset: int, limit: int) -> List[Dict]:
        """Read history nodes in batches"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT shard_id, tree_id, branch_id, node_id, txn_id,
                       prev_txn_id, data, data_encoding
                FROM history_node
                ORDER BY shard_id, tree_id, branch_id, node_id, txn_id
                OFFSET %s LIMIT %s
            """, (offset, limit))
            return [dict(row) for row in cur.fetchall()]
    
    def read_history_trees_batch(self, offset: int, limit: int) -> List[Dict]:
        """Read history trees in batches"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT shard_id, tree_id, branch_id, data, data_encoding
                FROM history_tree
                ORDER BY shard_id, tree_id, branch_id
                OFFSET %s LIMIT %s
            """, (offset, limit))
            return [dict(row) for row in cur.fetchall()]
    
    def read_tasks_batch(self, offset: int, limit: int) -> List[Dict]:
        """Read tasks in batches"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT range_hash, task_queue_id, task_id, data, data_encoding
                FROM tasks
                ORDER BY range_hash, task_queue_id, task_id
                OFFSET %s LIMIT %s
            """, (offset, limit))
            return [dict(row) for row in cur.fetchall()]
    
    def read_task_queues(self) -> List[Dict]:
        """Read all task queues"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT range_hash, task_queue_id, range_id, data, data_encoding
                FROM task_queues
            """)
            return [dict(row) for row in cur.fetchall()]
    
    def read_queue(self) -> List[Dict]:
        """Read queue table"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT queue_type, message_id, message_payload, message_encoding
                FROM queue
            """)
            return [dict(row) for row in cur.fetchall()]
    
    def read_queue_metadata(self) -> List[Dict]:
        """Read queue metadata"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT queue_type, data, data_encoding, version
                FROM queue_metadata
            """)
            return [dict(row) for row in cur.fetchall()]
    
    def read_cluster_metadata(self) -> List[Dict]:
        """Read cluster metadata"""
        with self.conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT metadata_partition, cluster_name, data, data_encoding, version
                FROM cluster_metadata_info
            """)
            return [dict(row) for row in cur.fetchall()]


class CassandraWriter:
    """Writes data to Cassandra Temporal database"""
    
    def __init__(self, config: MigrationConfig):
        self.config = config
        self.cluster = None
        self.session = None
        self.prepared_statements = {}
    
    def _create_ssl_context(self) -> Optional[ssl.SSLContext]:
        """Create SSL context for Cassandra TLS connection"""
        if not self.config.cassandra_tls_enabled:
            return None
        
        # Create SSL context
        ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        
        # Configure certificate verification
        if self.config.cassandra_tls_verify:
            ssl_context.verify_mode = ssl.CERT_REQUIRED
            ssl_context.check_hostname = True
        else:
            ssl_context.verify_mode = ssl.CERT_NONE
            ssl_context.check_hostname = False
        
        # Load CA certificate if provided
        if self.config.cassandra_tls_ca_cert:
            ssl_context.load_verify_locations(self.config.cassandra_tls_ca_cert)
        
        # Load client certificate and key if provided (for mutual TLS)
        if self.config.cassandra_tls_client_cert and self.config.cassandra_tls_client_key:
            ssl_context.load_cert_chain(
                certfile=self.config.cassandra_tls_client_cert,
                keyfile=self.config.cassandra_tls_client_key
            )
        
        logger.info(f"Cassandra TLS enabled (verify={self.config.cassandra_tls_verify})")
        return ssl_context
    
    def connect(self):
        """Establish connection to Cassandra"""
        # Configure authentication if credentials provided
        auth_provider = None
        if self.config.cassandra_username and self.config.cassandra_password:
            from cassandra.auth import PlainTextAuthProvider
            auth_provider = PlainTextAuthProvider(
                username=self.config.cassandra_username,
                password=self.config.cassandra_password
            )
        
        # Configure TLS/SSL if enabled
        ssl_context = self._create_ssl_context()
        
        # Build cluster configuration
        cluster_kwargs = {
            'contact_points': self.config.cassandra_hosts,
            'port': self.config.cassandra_port,
            'load_balancing_policy': DCAwareRoundRobinPolicy(
                local_dc=self.config.cassandra_datacenter
            )
        }
        
        if auth_provider:
            cluster_kwargs['auth_provider'] = auth_provider
        
        if ssl_context:
            cluster_kwargs['ssl_context'] = ssl_context
        
        # Use asyncio connection class for Python 3.12+
        if default_connection_class is not None:
            cluster_kwargs['connection_class'] = default_connection_class
        
        self.cluster = Cluster(**cluster_kwargs)
        self.session = self.cluster.connect(self.config.cassandra_keyspace)
        self.session.default_consistency_level = ConsistencyLevel.LOCAL_QUORUM
        logger.info(f"Connected to Cassandra at {self.config.cassandra_hosts}")
        
        self._prepare_statements()
    
    def close(self):
        """Close Cassandra connection"""
        if self.session:
            self.session.shutdown()
        if self.cluster:
            self.cluster.shutdown()
    
    def _prepare_statements(self):
        """Prepare CQL statements for better performance"""
        
        # Namespaces
        self.prepared_statements['namespace'] = self.session.prepare("""
            INSERT INTO namespaces (namespaces_partition, name, id, detail, 
                                    detail_encoding, is_global_namespace, notification_version)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """)
        
        self.prepared_statements['namespace_by_id'] = self.session.prepare("""
            INSERT INTO namespaces_by_id (id, name)
            VALUES (?, ?)
        """)
        
        # Executions (consolidated table)
        self.prepared_statements['execution'] = self.session.prepare("""
            INSERT INTO executions (
                shard_id, type, namespace_id, workflow_id, run_id,
                current_run_id, visibility_ts, task_id,
                execution, execution_encoding,
                execution_state, execution_state_encoding,
                next_event_id, workflow_last_write_version, workflow_state,
                db_record_version,
                activity_map, activity_map_encoding,
                timer_map, timer_map_encoding,
                child_executions_map, child_executions_map_encoding,
                request_cancel_map, request_cancel_map_encoding,
                signal_map, signal_map_encoding,
                signal_requested,
                buffered_events_list
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """)
        
        # Shard row in executions table
        self.prepared_statements['shard'] = self.session.prepare("""
            INSERT INTO executions (
                shard_id, type, namespace_id, workflow_id, run_id,
                visibility_ts, task_id, range_id, shard, shard_encoding
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """)
        
        # Transfer task row in executions table
        self.prepared_statements['transfer_task'] = self.session.prepare("""
            INSERT INTO executions (
                shard_id, type, namespace_id, workflow_id, run_id,
                visibility_ts, task_id, transfer, transfer_encoding
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """)
        
        # Timer task row in executions table
        self.prepared_statements['timer_task'] = self.session.prepare("""
            INSERT INTO executions (
                shard_id, type, namespace_id, workflow_id, run_id,
                visibility_ts, task_id, timer, timer_encoding
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """)
        
        # Replication task row in executions table
        self.prepared_statements['replication_task'] = self.session.prepare("""
            INSERT INTO executions (
                shard_id, type, namespace_id, workflow_id, run_id,
                visibility_ts, task_id, replication, replication_encoding
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """)
        
        # Visibility task row in executions table
        self.prepared_statements['visibility_task'] = self.session.prepare("""
            INSERT INTO executions (
                shard_id, type, namespace_id, workflow_id, run_id,
                visibility_ts, task_id, visibility_task_data, visibility_task_encoding
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """)
        
        # History node
        self.prepared_statements['history_node'] = self.session.prepare("""
            INSERT INTO history_node (tree_id, branch_id, node_id, txn_id, 
                                      prev_txn_id, data, data_encoding)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """)
        
        # History tree
        self.prepared_statements['history_tree'] = self.session.prepare("""
            INSERT INTO history_tree (tree_id, branch_id, branch, branch_encoding)
            VALUES (?, ?, ?, ?)
        """)
        
        # Tasks
        self.prepared_statements['task'] = self.session.prepare("""
            INSERT INTO tasks (namespace_id, task_queue_name, task_queue_type,
                              type, task_id, task, task_encoding)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """)
        
        # Task queue
        self.prepared_statements['task_queue'] = self.session.prepare("""
            INSERT INTO tasks (namespace_id, task_queue_name, task_queue_type,
                              type, task_id, range_id, task_queue, task_queue_encoding)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """)
        
        # Queue
        self.prepared_statements['queue'] = self.session.prepare("""
            INSERT INTO queue (queue_type, message_id, message_payload, message_encoding)
            VALUES (?, ?, ?, ?)
        """)
        
        # Queue metadata
        self.prepared_statements['queue_metadata'] = self.session.prepare("""
            INSERT INTO queue_metadata (queue_type, data, data_encoding, version)
            VALUES (?, ?, ?, ?)
        """)
        
        # Cluster metadata
        self.prepared_statements['cluster_metadata'] = self.session.prepare("""
            INSERT INTO cluster_metadata_info (metadata_partition, cluster_name, 
                                               data, data_encoding, version)
            VALUES (?, ?, ?, ?, ?)
        """)
    
    def _bytes_to_uuid(self, data: bytes) -> Optional[uuid.UUID]:
        """Convert bytes to UUID"""
        if data is None:
            return None
        if len(data) == 16:
            return uuid.UUID(bytes=bytes(data))
        try:
            return uuid.UUID(data.decode('utf-8'))
        except:
            return uuid.UUID(bytes=bytes(data[:16]))
    
    def write_namespace(self, ns: Dict):
        """Write a namespace to Cassandra"""
        ns_id = self._bytes_to_uuid(ns['id'])
        
        # Write to namespaces table
        self.session.execute(
            self.prepared_statements['namespace'],
            (
                ns['partition_id'],
                ns['name'],
                ns_id,
                bytes(ns['data']),
                ns['data_encoding'],
                ns['is_global'],
                ns['notification_version']
            )
        )
        
        # Write to namespaces_by_id table
        self.session.execute(
            self.prepared_statements['namespace_by_id'],
            (ns_id, ns['name'])
        )
    
    def write_shard(self, shard: Dict):
        """Write a shard to Cassandra executions table"""
        # In Cassandra, shards are stored in the executions table with type=SHARD
        empty_uuid = uuid.UUID('00000000-0000-0000-0000-000000000000')
        min_ts = datetime(1970, 1, 1)
        
        self.session.execute(
            self.prepared_statements['shard'],
            (
                shard['shard_id'],
                RowType.SHARD,
                empty_uuid,  # namespace_id
                '',          # workflow_id
                empty_uuid,  # run_id
                min_ts,      # visibility_ts
                0,           # task_id
                shard['range_id'],
                bytes(shard['data']),
                shard['data_encoding']
            )
        )
    
    def write_execution(self, execution: Dict, activity_map: Dict[int, bytes],
                        timer_map: Dict[str, bytes], child_map: Dict[int, bytes],
                        cancel_map: Dict[int, bytes], signal_map: Dict[int, bytes],
                        signals_requested: set, buffered_events: List[Tuple[bytes, str]]):
        """Write an execution to Cassandra"""
        namespace_id = self._bytes_to_uuid(execution['namespace_id'])
        run_id = self._bytes_to_uuid(execution['run_id'])
        min_ts = datetime(1970, 1, 1)
        
        # Convert buffered events to Cassandra format
        buffered_list = None
        if buffered_events:
            buffered_list = [
                {'encoding_type': enc, 'version': 0, 'data': data}
                for data, enc in buffered_events
            ]
        
        # Convert signals_requested to set of UUIDs
        signal_uuids = None
        if signals_requested:
            signal_uuids = set()
            for sig in signals_requested:
                try:
                    signal_uuids.add(uuid.UUID(sig))
                except:
                    pass
        
        self.session.execute(
            self.prepared_statements['execution'],
            (
                execution['shard_id'],
                RowType.EXECUTION,
                namespace_id,
                execution['workflow_id'],
                run_id,
                run_id,  # current_run_id
                min_ts,  # visibility_ts
                0,       # task_id
                bytes(execution['data']),
                execution['data_encoding'],
                bytes(execution['state']),
                execution['state_encoding'],
                execution['next_event_id'],
                execution['last_write_version'],
                0,  # workflow_state
                execution['db_record_version'],
                activity_map or None,
                execution['data_encoding'] if activity_map else None,
                timer_map or None,
                execution['data_encoding'] if timer_map else None,
                child_map or None,
                execution['data_encoding'] if child_map else None,
                cancel_map or None,
                execution['data_encoding'] if cancel_map else None,
                signal_map or None,
                execution['data_encoding'] if signal_map else None,
                signal_uuids,
                buffered_list
            )
        )
    
    def write_transfer_task(self, task: Dict, namespace_id: uuid.UUID, 
                            workflow_id: str, run_id: uuid.UUID):
        """Write a transfer task to Cassandra executions table"""
        min_ts = datetime(1970, 1, 1)
        
        self.session.execute(
            self.prepared_statements['transfer_task'],
            (
                task['shard_id'],
                RowType.TRANSFER_TASK,
                namespace_id,
                workflow_id,
                run_id,
                min_ts,
                task['task_id'],
                bytes(task['data']),
                task['data_encoding']
            )
        )
    
    def write_timer_task(self, task: Dict, namespace_id: uuid.UUID,
                         workflow_id: str, run_id: uuid.UUID):
        """Write a timer task to Cassandra executions table"""
        self.session.execute(
            self.prepared_statements['timer_task'],
            (
                task['shard_id'],
                RowType.TIMER_TASK,
                namespace_id,
                workflow_id,
                run_id,
                task['visibility_timestamp'],
                task['task_id'],
                bytes(task['data']),
                task['data_encoding']
            )
        )
    
    def write_replication_task(self, task: Dict, namespace_id: uuid.UUID,
                               workflow_id: str, run_id: uuid.UUID):
        """Write a replication task to Cassandra executions table"""
        min_ts = datetime(1970, 1, 1)
        
        self.session.execute(
            self.prepared_statements['replication_task'],
            (
                task['shard_id'],
                RowType.REPLICATION_TASK,
                namespace_id,
                workflow_id,
                run_id,
                min_ts,
                task['task_id'],
                bytes(task['data']),
                task['data_encoding']
            )
        )
    
    def write_visibility_task(self, task: Dict, namespace_id: uuid.UUID,
                              workflow_id: str, run_id: uuid.UUID):
        """Write a visibility task to Cassandra executions table"""
        min_ts = datetime(1970, 1, 1)
        
        self.session.execute(
            self.prepared_statements['visibility_task'],
            (
                task['shard_id'],
                RowType.VISIBILITY_TASK,
                namespace_id,
                workflow_id,
                run_id,
                min_ts,
                task['task_id'],
                bytes(task['data']),
                task['data_encoding']
            )
        )
    
    def write_history_node(self, node: Dict):
        """Write a history node to Cassandra"""
        tree_id = self._bytes_to_uuid(node['tree_id'])
        branch_id = self._bytes_to_uuid(node['branch_id'])
        
        self.session.execute(
            self.prepared_statements['history_node'],
            (
                tree_id,
                branch_id,
                node['node_id'],
                node['txn_id'],
                node['prev_txn_id'],
                bytes(node['data']),
                node['data_encoding']
            )
        )
    
    def write_history_tree(self, tree: Dict):
        """Write a history tree to Cassandra"""
        tree_id = self._bytes_to_uuid(tree['tree_id'])
        branch_id = self._bytes_to_uuid(tree['branch_id'])
        
        self.session.execute(
            self.prepared_statements['history_tree'],
            (
                tree_id,
                branch_id,
                bytes(tree['data']),
                tree['data_encoding']
            )
        )
    
    def write_queue(self, queue: Dict):
        """Write a queue message to Cassandra"""
        self.session.execute(
            self.prepared_statements['queue'],
            (
                queue['queue_type'],
                queue['message_id'],
                bytes(queue['message_payload']),
                queue['message_encoding']
            )
        )
    
    def write_queue_metadata(self, meta: Dict):
        """Write queue metadata to Cassandra"""
        self.session.execute(
            self.prepared_statements['queue_metadata'],
            (
                meta['queue_type'],
                bytes(meta['data']),
                meta['data_encoding'],
                meta['version']
            )
        )
    
    def write_cluster_metadata(self, meta: Dict):
        """Write cluster metadata to Cassandra"""
        self.session.execute(
            self.prepared_statements['cluster_metadata'],
            (
                meta['metadata_partition'],
                meta['cluster_name'],
                bytes(meta['data']),
                meta['data_encoding'],
                meta['version']
            )
        )


class TemporalMigrator:
    """Main migration orchestrator with concurrent processing support"""
    
    def __init__(self, config: MigrationConfig):
        self.config = config
        self.pg_reader = PostgreSQLReader(config)
        self.cassandra_writer = CassandraWriter(config)
        
        # Thread-safe counters for concurrent operations
        self.stats = {
            'namespaces': ThreadSafeCounter(),
            'shards': ThreadSafeCounter(),
            'executions': ThreadSafeCounter(),
            'transfer_tasks': ThreadSafeCounter(),
            'timer_tasks': ThreadSafeCounter(),
            'replication_tasks': ThreadSafeCounter(),
            'visibility_tasks': ThreadSafeCounter(),
            'history_nodes': ThreadSafeCounter(),
            'history_trees': ThreadSafeCounter(),
            'tasks': ThreadSafeCounter(),
            'queues': ThreadSafeCounter(),
            'errors': ThreadSafeCounter()
        }
        
        # Detailed failure tracking
        self.failures = FailureTracker()
        
        # Thread pool for concurrent processing
        self.executor = None
        
        # Lock for progress bar updates and console output
        self.pbar_lock = threading.Lock()
        self.console_lock = threading.Lock()
        
        # Real-time reporting interval (report every N items)
        self.report_interval = 1000
    
    def _get_stats_dict(self) -> Dict[str, int]:
        """Get current stats as a regular dictionary"""
        return {k: v.value for k, v in self.stats.items()}
    
    def _report_progress(self, entity_type: str, success_count: int, force: bool = False):
        """Report progress in real-time"""
        if force or (success_count > 0 and success_count % self.report_interval == 0):
            failure_count = self.failures.get_failure_count()
            with self.console_lock:
                tqdm.write(f"  [{entity_type}] Migrated: {success_count} | Failures: {failure_count}")
    
    def _report_failure(self, entity_type: str, identifier: str, error: Exception, details: Optional[Dict] = None):
        """Report and track a failure"""
        self.stats['errors'].increment()
        self.failures.add_failure(entity_type, identifier, str(error), details)
        
        # Log failure immediately
        with self.console_lock:
            tqdm.write(f"  ✗ FAILED [{entity_type}] {identifier}: {error}")
    
    def connect(self):
        """Connect to both databases"""
        self.pg_reader.connect()
        if not self.config.dry_run:
            self.cassandra_writer.connect()
    
    def close(self):
        """Close all connections"""
        self.pg_reader.close()
        if not self.config.dry_run:
            self.cassandra_writer.close()
    
    def migrate_namespaces(self):
        """Migrate all namespaces"""
        logger.info("Migrating namespaces...")
        namespaces = self.pg_reader.read_namespaces()
        
        for ns in tqdm(namespaces, desc="Namespaces"):
            try:
                if not self.config.dry_run:
                    self.cassandra_writer.write_namespace(ns)
                count = self.stats['namespaces'].increment()
                self._report_progress('Namespaces', count)
            except Exception as e:
                self._report_failure('Namespace', ns.get('name', 'unknown'), e, {'partition_id': ns.get('partition_id')})
        
        self._report_progress('Namespaces', self.stats['namespaces'].value, force=True)
        logger.info(f"Migrated {self.stats['namespaces'].value} namespaces")
    
    def migrate_shards(self):
        """Migrate all shards"""
        logger.info("Migrating shards...")
        shards = self.pg_reader.read_shards()
        
        for shard in tqdm(shards, desc="Shards"):
            try:
                if not self.config.dry_run:
                    self.cassandra_writer.write_shard(shard)
                count = self.stats['shards'].increment()
                self._report_progress('Shards', count)
            except Exception as e:
                self._report_failure('Shard', str(shard.get('shard_id', 'unknown')), e)
        
        self._report_progress('Shards', self.stats['shards'].value, force=True)
        logger.info(f"Migrated {self.stats['shards'].value} shards")
    
    def _migrate_single_execution(self, execution: Dict, pbar) -> bool:
        """Migrate a single execution with its associated data. Returns True on success."""
        workflow_id = execution.get('workflow_id', 'unknown')
        run_id = execution.get('run_id', b'')
        
        try:
            # Read associated maps
            activity_map = self.pg_reader.read_activity_info_maps(
                execution['shard_id'], execution['namespace_id'],
                workflow_id, run_id
            )
            timer_map = self.pg_reader.read_timer_info_maps(
                execution['shard_id'], execution['namespace_id'],
                workflow_id, run_id
            )
            child_map = self.pg_reader.read_child_execution_info_maps(
                execution['shard_id'], execution['namespace_id'],
                workflow_id, run_id
            )
            cancel_map = self.pg_reader.read_request_cancel_info_maps(
                execution['shard_id'], execution['namespace_id'],
                workflow_id, run_id
            )
            signal_map = self.pg_reader.read_signal_info_maps(
                execution['shard_id'], execution['namespace_id'],
                workflow_id, run_id
            )
            signals_requested = self.pg_reader.read_signals_requested(
                execution['shard_id'], execution['namespace_id'],
                workflow_id, run_id
            )
            buffered_events = self.pg_reader.read_buffered_events(
                execution['shard_id'], execution['namespace_id'],
                workflow_id, run_id
            )
            
            if not self.config.dry_run:
                self.cassandra_writer.write_execution(
                    execution, activity_map, timer_map, child_map,
                    cancel_map, signal_map, signals_requested, buffered_events
                )
            
            count = self.stats['executions'].increment()
            self._report_progress('Executions', count)
            
            with self.pbar_lock:
                pbar.update(1)
            return True
        except Exception as e:
            # Report failure with workflow details
            self._report_failure(
                'Execution', 
                workflow_id,
                e,
                {
                    'shard_id': execution.get('shard_id'),
                    'namespace_id': str(execution.get('namespace_id', b''))[:36],
                    'run_id': str(run_id)[:36]
                }
            )
            with self.pbar_lock:
                pbar.update(1)
            return False
    
    def migrate_executions(self):
        """Migrate all executions with their associated data using concurrent processing"""
        logger.info(f"Migrating executions (concurrency: {self.config.max_workers})...")
        total = self.pg_reader.get_table_count('executions')
        
        with tqdm(total=total, desc="Executions") as pbar:
            offset = 0
            with ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
                while True:
                    batch = self.pg_reader.read_executions_batch(offset, self.config.batch_size)
                    if not batch:
                        break
                    
                    # Submit all executions in the batch for concurrent processing
                    futures = [
                        executor.submit(self._migrate_single_execution, execution, pbar)
                        for execution in batch
                    ]
                    
                    # Wait for all futures in this batch to complete
                    for future in as_completed(futures):
                        try:
                            future.result()
                        except Exception as e:
                            logger.error(f"Unexpected error in execution migration: {e}")
                            self.stats['errors'].increment()
                    
                    offset += len(batch)
        
        logger.info(f"Migrated {self.stats['executions'].value} executions")
    
    def _migrate_history_node(self, node: Dict, pbar) -> bool:
        """Migrate a single history node. Returns True on success."""
        node_id = f"tree:{str(node.get('tree_id', b''))[:16]}/node:{node.get('node_id', '?')}"
        try:
            if not self.config.dry_run:
                self.cassandra_writer.write_history_node(node)
            count = self.stats['history_nodes'].increment()
            self._report_progress('History Nodes', count)
            with self.pbar_lock:
                pbar.update(1)
            return True
        except Exception as e:
            self._report_failure('History Node', node_id, e, {
                'tree_id': str(node.get('tree_id', b''))[:36],
                'branch_id': str(node.get('branch_id', b''))[:36],
                'node_id': node.get('node_id')
            })
            with self.pbar_lock:
                pbar.update(1)
            return False
    
    def _migrate_history_tree(self, tree: Dict, pbar) -> bool:
        """Migrate a single history tree. Returns True on success."""
        tree_id = f"tree:{str(tree.get('tree_id', b''))[:16]}"
        try:
            if not self.config.dry_run:
                self.cassandra_writer.write_history_tree(tree)
            count = self.stats['history_trees'].increment()
            self._report_progress('History Trees', count)
            with self.pbar_lock:
                pbar.update(1)
            return True
        except Exception as e:
            self._report_failure('History Tree', tree_id, e, {
                'tree_id': str(tree.get('tree_id', b''))[:36],
                'branch_id': str(tree.get('branch_id', b''))[:36]
            })
            with self.pbar_lock:
                pbar.update(1)
            return False
    
    def migrate_history(self):
        """Migrate history nodes and trees using concurrent processing"""
        if self.config.skip_history:
            logger.info("Skipping history migration")
            return
        
        # Migrate history nodes
        logger.info(f"Migrating history nodes (concurrency: {self.config.max_workers})...")
        total_nodes = self.pg_reader.get_table_count('history_node')
        
        with tqdm(total=total_nodes, desc="History Nodes") as pbar:
            offset = 0
            with ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
                while True:
                    batch = self.pg_reader.read_history_nodes_batch(offset, self.config.batch_size)
                    if not batch:
                        break
                    
                    futures = [
                        executor.submit(self._migrate_history_node, node, pbar)
                        for node in batch
                    ]
                    
                    for future in as_completed(futures):
                        try:
                            future.result()
                        except Exception as e:
                            logger.error(f"Unexpected error in history node migration: {e}")
                            self.stats['errors'].increment()
                    
                    offset += len(batch)
        
        logger.info(f"Migrated {self.stats['history_nodes'].value} history nodes")
        
        # Migrate history trees
        logger.info(f"Migrating history trees (concurrency: {self.config.max_workers})...")
        total_trees = self.pg_reader.get_table_count('history_tree')
        
        with tqdm(total=total_trees, desc="History Trees") as pbar:
            offset = 0
            with ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
                while True:
                    batch = self.pg_reader.read_history_trees_batch(offset, self.config.batch_size)
                    if not batch:
                        break
                    
                    futures = [
                        executor.submit(self._migrate_history_tree, tree, pbar)
                        for tree in batch
                    ]
                    
                    for future in as_completed(futures):
                        try:
                            future.result()
                        except Exception as e:
                            logger.error(f"Unexpected error in history tree migration: {e}")
                            self.stats['errors'].increment()
                    
                    offset += len(batch)
        
        logger.info(f"Migrated {self.stats['history_trees'].value} history trees")
    
    def migrate_tasks(self):
        """Migrate transfer, timer, replication, and visibility tasks"""
        if self.config.skip_tasks:
            logger.info("Skipping tasks migration")
            return
        
        # Note: Tasks in PostgreSQL are stored in separate tables
        # In Cassandra, they're stored in the executions table with different type values
        # For simplicity, we migrate them with placeholder namespace/workflow/run IDs
        # In production, you'd need to extract these from the task data
        
        empty_uuid = uuid.UUID('00000000-0000-0000-0000-000000000000')
        
        # Transfer tasks
        logger.info("Migrating transfer tasks...")
        total = self.pg_reader.get_table_count('transfer_tasks')
        with tqdm(total=total, desc="Transfer Tasks") as pbar:
            offset = 0
            while True:
                batch = self.pg_reader.read_transfer_tasks_batch(offset, self.config.batch_size)
                if not batch:
                    break
                for task in batch:
                    task_id = f"shard:{task.get('shard_id')}/task:{task.get('task_id')}"
                    try:
                        if not self.config.dry_run:
                            self.cassandra_writer.write_transfer_task(
                                task, empty_uuid, '', empty_uuid
                            )
                        count = self.stats['transfer_tasks'].increment()
                        self._report_progress('Transfer Tasks', count)
                    except Exception as e:
                        self._report_failure('Transfer Task', task_id, e, {
                            'shard_id': task.get('shard_id'),
                            'task_id': task.get('task_id')
                        })
                    pbar.update(1)
                offset += len(batch)
        
        # Timer tasks
        logger.info("Migrating timer tasks...")
        total = self.pg_reader.get_table_count('timer_tasks')
        with tqdm(total=total, desc="Timer Tasks") as pbar:
            offset = 0
            while True:
                batch = self.pg_reader.read_timer_tasks_batch(offset, self.config.batch_size)
                if not batch:
                    break
                for task in batch:
                    task_id = f"shard:{task.get('shard_id')}/task:{task.get('task_id')}"
                    try:
                        if not self.config.dry_run:
                            self.cassandra_writer.write_timer_task(
                                task, empty_uuid, '', empty_uuid
                            )
                        count = self.stats['timer_tasks'].increment()
                        self._report_progress('Timer Tasks', count)
                    except Exception as e:
                        self._report_failure('Timer Task', task_id, e, {
                            'shard_id': task.get('shard_id'),
                            'task_id': task.get('task_id')
                        })
                    pbar.update(1)
                offset += len(batch)
        
        # Replication tasks
        logger.info("Migrating replication tasks...")
        total = self.pg_reader.get_table_count('replication_tasks')
        with tqdm(total=total, desc="Replication Tasks") as pbar:
            offset = 0
            while True:
                batch = self.pg_reader.read_replication_tasks_batch(offset, self.config.batch_size)
                if not batch:
                    break
                for task in batch:
                    task_id = f"shard:{task.get('shard_id')}/task:{task.get('task_id')}"
                    try:
                        if not self.config.dry_run:
                            self.cassandra_writer.write_replication_task(
                                task, empty_uuid, '', empty_uuid
                            )
                        count = self.stats['replication_tasks'].increment()
                        self._report_progress('Replication Tasks', count)
                    except Exception as e:
                        self._report_failure('Replication Task', task_id, e, {
                            'shard_id': task.get('shard_id'),
                            'task_id': task.get('task_id')
                        })
                    pbar.update(1)
                offset += len(batch)
        
        # Visibility tasks
        logger.info("Migrating visibility tasks...")
        total = self.pg_reader.get_table_count('visibility_tasks')
        with tqdm(total=total, desc="Visibility Tasks") as pbar:
            offset = 0
            while True:
                batch = self.pg_reader.read_visibility_tasks_batch(offset, self.config.batch_size)
                if not batch:
                    break
                for task in batch:
                    task_id = f"shard:{task.get('shard_id')}/task:{task.get('task_id')}"
                    try:
                        if not self.config.dry_run:
                            self.cassandra_writer.write_visibility_task(
                                task, empty_uuid, '', empty_uuid
                            )
                        count = self.stats['visibility_tasks'].increment()
                        self._report_progress('Visibility Tasks', count)
                    except Exception as e:
                        self._report_failure('Visibility Task', task_id, e, {
                            'shard_id': task.get('shard_id'),
                            'task_id': task.get('task_id')
                        })
                    pbar.update(1)
                offset += len(batch)
        
        logger.info(f"Migrated {self.stats['transfer_tasks'].value} transfer tasks, "
                   f"{self.stats['timer_tasks'].value} timer tasks, "
                   f"{self.stats['replication_tasks'].value} replication tasks, "
                   f"{self.stats['visibility_tasks'].value} visibility tasks")
    
    def migrate_queues(self):
        """Migrate queue and queue metadata"""
        logger.info("Migrating queues...")
        
        # Queue messages
        queues = self.pg_reader.read_queue()
        for q in tqdm(queues, desc="Queue Messages"):
            queue_id = f"type:{q.get('queue_type')}/msg:{q.get('message_id')}"
            try:
                if not self.config.dry_run:
                    self.cassandra_writer.write_queue(q)
                count = self.stats['queues'].increment()
                self._report_progress('Queues', count)
            except Exception as e:
                self._report_failure('Queue Message', queue_id, e, {
                    'queue_type': q.get('queue_type'),
                    'message_id': q.get('message_id')
                })
        
        # Queue metadata
        queue_meta = self.pg_reader.read_queue_metadata()
        for meta in tqdm(queue_meta, desc="Queue Metadata"):
            meta_id = f"type:{meta.get('queue_type')}"
            try:
                if not self.config.dry_run:
                    self.cassandra_writer.write_queue_metadata(meta)
            except Exception as e:
                self._report_failure('Queue Metadata', meta_id, e, {
                    'queue_type': meta.get('queue_type')
                })
        
        logger.info(f"Migrated {self.stats['queues'].value} queue messages")
    
    def migrate_cluster_metadata(self):
        """Migrate cluster metadata"""
        logger.info("Migrating cluster metadata...")
        
        cluster_meta = self.pg_reader.read_cluster_metadata()
        for meta in tqdm(cluster_meta, desc="Cluster Metadata"):
            meta_id = f"cluster:{meta.get('cluster_name', 'unknown')}"
            try:
                if not self.config.dry_run:
                    self.cassandra_writer.write_cluster_metadata(meta)
            except Exception as e:
                self._report_failure('Cluster Metadata', meta_id, e, {
                    'cluster_name': meta.get('cluster_name'),
                    'metadata_partition': meta.get('metadata_partition')
                })
        
        logger.info(f"Migrated {len(cluster_meta)} cluster metadata entries")
    
    def _print_failure_summary(self):
        """Print a detailed summary of all failures"""
        failures = self.failures.get_failures()
        if not failures:
            return
        
        logger.info("")
        logger.info("=" * 60)
        logger.info("FAILURE SUMMARY")
        logger.info("=" * 60)
        
        # Group failures by type
        failures_by_type: Dict[str, List[Dict]] = {}
        for f in failures:
            entity_type = f['type']
            if entity_type not in failures_by_type:
                failures_by_type[entity_type] = []
            failures_by_type[entity_type].append(f)
        
        for entity_type, type_failures in failures_by_type.items():
            logger.info(f"\n{entity_type} Failures ({len(type_failures)}):")
            logger.info("-" * 40)
            
            # Show first 10 failures of each type
            for i, f in enumerate(type_failures[:10]):
                logger.info(f"  [{i+1}] ID: {f['id']}")
                logger.info(f"      Error: {f['error']}")
                if f['details']:
                    details_str = ', '.join(f"{k}={v}" for k, v in f['details'].items())
                    logger.info(f"      Details: {details_str}")
            
            if len(type_failures) > 10:
                logger.info(f"  ... and {len(type_failures) - 10} more {entity_type} failures")
        
        logger.info("")
        logger.info(f"Total failures: {len(failures)}")
        logger.info("=" * 60)
    
    def run(self):
        """Run the full migration"""
        start_time = datetime.now()
        logger.info("=" * 60)
        logger.info("Starting Temporal PostgreSQL to Cassandra Migration")
        logger.info(f"Concurrency: {self.config.max_workers} workers")
        logger.info(f"Batch size: {self.config.batch_size}")
        logger.info(f"Dry run: {self.config.dry_run}")
        logger.info(f"Progress reports every {self.report_interval} items")
        logger.info("=" * 60)
        
        try:
            self.connect()
            
            # Migration order matters - namespaces first, then shards, then executions
            self.migrate_namespaces()
            self.migrate_shards()
            self.migrate_executions()
            self.migrate_history()
            self.migrate_tasks()
            self.migrate_queues()
            self.migrate_cluster_metadata()
            
        finally:
            self.close()
        
        end_time = datetime.now()
        duration = end_time - start_time
        
        # Get final stats
        final_stats = self._get_stats_dict()
        
        logger.info("")
        logger.info("=" * 60)
        logger.info("MIGRATION COMPLETE")
        logger.info("=" * 60)
        logger.info(f"Duration: {duration}")
        logger.info("")
        logger.info("Success Statistics:")
        for key, value in final_stats.items():
            if key != 'errors':
                logger.info(f"  ✓ {key}: {value}")
        
        logger.info("")
        logger.info(f"Total Errors: {final_stats['errors']}")
        logger.info("=" * 60)
        
        # Print detailed failure summary if there were errors
        if final_stats['errors'] > 0:
            self._print_failure_summary()
            logger.warning(f"\nMigration completed with {final_stats['errors']} errors")
            logger.info("Note: Failed items can be retried. Check the failure summary above.")
            return 1
        
        logger.info("\n✓ Migration completed successfully with no errors!")
        return 0


def parse_args():
    """Parse command line arguments"""
    parser = argparse.ArgumentParser(
        description='Migrate Temporal data from PostgreSQL to Cassandra',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Basic migration (no TLS)
  python migrate.py --pg-host pg.example.com --cassandra-hosts cass1,cass2

  # PostgreSQL with TLS (verify server)
  python migrate.py --pg-host pg.example.com --pg-tls --pg-tls-ca-cert /path/to/ca.crt

  # PostgreSQL with TLS (no verification - insecure)
  python migrate.py --pg-host pg.example.com --pg-tls --pg-tls-no-verify

  # Cassandra with TLS and client certificates (mutual TLS)
  python migrate.py --cassandra-hosts cass.example.com --cassandra-tls \\
      --cassandra-tls-ca-cert /path/to/ca.crt \\
      --cassandra-tls-client-cert /path/to/client.crt \\
      --cassandra-tls-client-key /path/to/client.key

  # Both with TLS, no host verification
  python migrate.py --pg-host pg.example.com --pg-tls --pg-tls-no-verify \\
      --cassandra-hosts cass.example.com --cassandra-tls --cassandra-tls-no-verify
"""
    )
    
    # PostgreSQL connection settings
    pg_group = parser.add_argument_group('PostgreSQL Connection')
    pg_group.add_argument('--pg-host', default='localhost', help='PostgreSQL host')
    pg_group.add_argument('--pg-port', type=int, default=5432, help='PostgreSQL port')
    pg_group.add_argument('--pg-db', default='temporal', help='PostgreSQL database')
    pg_group.add_argument('--pg-user', help='PostgreSQL user (optional)')
    pg_group.add_argument('--pg-password', help='PostgreSQL password (optional)')
    
    # PostgreSQL TLS settings
    pg_tls_group = parser.add_argument_group('PostgreSQL TLS')
    pg_tls_group.add_argument('--pg-tls', action='store_true',
                              help='Enable TLS for PostgreSQL connection')
    pg_tls_group.add_argument('--pg-tls-ca-cert',
                              help='Path to CA certificate for PostgreSQL')
    pg_tls_group.add_argument('--pg-tls-client-cert',
                              help='Path to client certificate for PostgreSQL (mutual TLS)')
    pg_tls_group.add_argument('--pg-tls-client-key',
                              help='Path to client private key for PostgreSQL (mutual TLS)')
    pg_tls_group.add_argument('--pg-tls-no-verify', action='store_true',
                              help='Disable TLS host verification for PostgreSQL (insecure)')
    
    # Cassandra connection settings
    cass_group = parser.add_argument_group('Cassandra Connection')
    cass_group.add_argument('--cassandra-hosts', default='localhost',
                           help='Cassandra hosts (comma-separated)')
    cass_group.add_argument('--cassandra-port', type=int, default=9042,
                           help='Cassandra port')
    cass_group.add_argument('--cassandra-keyspace', default='temporal',
                           help='Cassandra keyspace')
    cass_group.add_argument('--cassandra-username', help='Cassandra username (optional)')
    cass_group.add_argument('--cassandra-password', help='Cassandra password (optional)')
    cass_group.add_argument('--cassandra-datacenter', default='datacenter1',
                           help='Cassandra datacenter')
    
    # Cassandra TLS settings
    cass_tls_group = parser.add_argument_group('Cassandra TLS')
    cass_tls_group.add_argument('--cassandra-tls', action='store_true',
                                help='Enable TLS for Cassandra connection')
    cass_tls_group.add_argument('--cassandra-tls-ca-cert',
                                help='Path to CA certificate for Cassandra')
    cass_tls_group.add_argument('--cassandra-tls-client-cert',
                                help='Path to client certificate for Cassandra (mutual TLS)')
    cass_tls_group.add_argument('--cassandra-tls-client-key',
                                help='Path to client private key for Cassandra (mutual TLS)')
    cass_tls_group.add_argument('--cassandra-tls-no-verify', action='store_true',
                                help='Disable TLS host verification for Cassandra (insecure)')
    
    # Migration settings
    mig_group = parser.add_argument_group('Migration')
    mig_group.add_argument('--batch-size', type=int, default=100,
                          help='Batch size for reading/writing')
    mig_group.add_argument('--max-workers', type=int, default=4,
                          help='Max parallel workers')
    mig_group.add_argument('--dry-run', action='store_true',
                          help='Perform dry run without writing to Cassandra')
    mig_group.add_argument('--skip-tasks', action='store_true',
                          help='Skip migrating tasks')
    mig_group.add_argument('--skip-history', action='store_true',
                          help='Skip migrating history')
    
    return parser.parse_args()


def main():
    args = parse_args()
    
    config = MigrationConfig(
        # PostgreSQL connection
        pg_host=args.pg_host,
        pg_port=args.pg_port,
        pg_db=args.pg_db,
        pg_user=args.pg_user,
        pg_password=args.pg_password,
        
        # PostgreSQL TLS
        pg_tls_enabled=args.pg_tls,
        pg_tls_ca_cert=args.pg_tls_ca_cert,
        pg_tls_client_cert=args.pg_tls_client_cert,
        pg_tls_client_key=args.pg_tls_client_key,
        pg_tls_verify=not args.pg_tls_no_verify,
        
        # Cassandra connection
        cassandra_hosts=args.cassandra_hosts.split(','),
        cassandra_port=args.cassandra_port,
        cassandra_keyspace=args.cassandra_keyspace,
        cassandra_username=args.cassandra_username,
        cassandra_password=args.cassandra_password,
        cassandra_datacenter=args.cassandra_datacenter,
        
        # Cassandra TLS
        cassandra_tls_enabled=args.cassandra_tls,
        cassandra_tls_ca_cert=args.cassandra_tls_ca_cert,
        cassandra_tls_client_cert=args.cassandra_tls_client_cert,
        cassandra_tls_client_key=args.cassandra_tls_client_key,
        cassandra_tls_verify=not args.cassandra_tls_no_verify,
        
        # Migration settings
        batch_size=args.batch_size,
        max_workers=args.max_workers,
        dry_run=args.dry_run,
        skip_tasks=args.skip_tasks,
        skip_history=args.skip_history
    )
    
    migrator = TemporalMigrator(config)
    return migrator.run()


if __name__ == '__main__':
    sys.exit(main())
