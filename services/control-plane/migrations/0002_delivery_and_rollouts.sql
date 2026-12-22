CREATE TABLE file_objects (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  file_key varchar(512) UNIQUE NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  deleted_at timestamptz
);
CREATE TABLE file_versions (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  file_id uuid NOT NULL REFERENCES file_objects(id) ON DELETE CASCADE,
  version integer NOT NULL CHECK (version > 0),
  storage_path varchar(768) UNIQUE NOT NULL,
  checksum_sha256 char(64) NOT NULL,
  byte_size bigint NOT NULL CHECK (byte_size >= 0),
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE(file_id, version)
);
CREATE TABLE file_replicas (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  file_version_id uuid NOT NULL REFERENCES file_versions(id) ON DELETE CASCADE,
  node_id uuid NOT NULL REFERENCES edge_nodes(id) ON DELETE CASCADE,
  state varchar(24) NOT NULL DEFAULT 'pending',
  checksum_sha256 char(64),
  verified_at timestamptz,
  attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  last_error text,
  updated_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE(file_version_id, node_id)
);
CREATE TABLE replication_jobs (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  idempotency_key varchar(256) UNIQUE NOT NULL,
  file_version_id uuid NOT NULL REFERENCES file_versions(id) ON DELETE CASCADE,
  node_id uuid NOT NULL REFERENCES edge_nodes(id) ON DELETE CASCADE,
  state varchar(24) NOT NULL DEFAULT 'queued',
  attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  next_attempt_at timestamptz,
  last_error text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE configuration_rollouts (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  configuration_id uuid NOT NULL REFERENCES configuration_versions(id) ON DELETE RESTRICT,
  state varchar(24) NOT NULL DEFAULT 'pending',
  strategy varchar(24) NOT NULL DEFAULT 'canary',
  target_json text NOT NULL,
  previous_version integer NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz
);
CREATE TABLE configuration_acknowledgments (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  rollout_id uuid NOT NULL REFERENCES configuration_rollouts(id) ON DELETE CASCADE,
  node_id uuid NOT NULL REFERENCES edge_nodes(id) ON DELETE CASCADE,
  state varchar(24) NOT NULL DEFAULT 'pending',
  applied_checksum_sha256 char(64),
  error text,
  acknowledged_at timestamptz,
  UNIQUE(rollout_id, node_id)
);
CREATE TABLE certificate_deployments (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  certificate_id uuid NOT NULL REFERENCES certificates(id) ON DELETE CASCADE,
  node_id uuid NOT NULL REFERENCES edge_nodes(id) ON DELETE CASCADE,
  state varchar(24) NOT NULL DEFAULT 'pending',
  acknowledged_at timestamptz,
  error text,
  UNIQUE(certificate_id, node_id)
);
CREATE TABLE audit_events (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  occurred_at timestamptz NOT NULL DEFAULT now(),
  actor varchar(128) NOT NULL,
  action varchar(128) NOT NULL,
  resource_type varchar(64) NOT NULL,
  resource_id varchar(128) NOT NULL,
  detail_json text NOT NULL DEFAULT '{}'
);
CREATE INDEX file_replicas_file_state_idx ON file_replicas(file_version_id, state);
CREATE INDEX replication_jobs_state_idx ON replication_jobs(state, next_attempt_at);
CREATE INDEX audit_events_occurred_idx ON audit_events(occurred_at DESC);
