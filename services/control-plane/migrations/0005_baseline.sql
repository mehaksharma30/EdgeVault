ALTER TABLE configuration_versions DROP CONSTRAINT IF EXISTS configuration_versions_version_check;
ALTER TABLE configuration_versions ADD CONSTRAINT configuration_versions_version_check CHECK (version >= 0);
INSERT INTO configuration_versions(version,content_json,checksum_sha256)
SELECT 0, body, encode(digest(body,'sha256'),'hex') FROM (VALUES ('{"max_file_bytes":1073741824,"idle_timeout_seconds":30}')) AS baseline(body)
ON CONFLICT DO NOTHING;
CREATE INDEX IF NOT EXISTS replica_check ON file_replicas(updated_at);
