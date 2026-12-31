package neon

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/sphr2k/neonops/internal/registry"
)

const (
	PageserverPG   = 6400
	PageserverHTTP = 9898
	SafekeeperPG   = 5454
	SafekeeperHTTP = 7676
	BrokerPort     = 50051
	ComputePort    = 55433
	// ComputeHTTP serves metrics. Everything else on it needs a key that no one has.
	ComputeHTTP = 3080
)

// PublicKeyPath is where the storage components find the public key.
const PublicKeyPath = "/auth/public.pem"

func remoteStorage(s registry.S3Config, component string) string {
	return fmt.Sprintf("{endpoint=%q,bucket_name=%q,bucket_region=%q,prefix_in_bucket=%q}", s.Endpoint, s.Bucket, s.Region, s.Prefix+component)
}

// PageserverConfig evicts every second. Downloads from fast object storage can fill a small
// volume within five seconds, and compaction does not survive a full disk: five failures
// switch it off for a day, then the pageserver stops accepting WAL.
func PageserverConfig(s registry.S3Config, brokerHost, upcallURL, token string) map[string]string {
	return map[string]string{
		"identity.toml": "id=1\n",
		"pageserver.toml": fmt.Sprintf(`broker_endpoint='http://%s:%d'
pg_distrib_dir='/usr/local/'
listen_pg_addr='0.0.0.0:%d'
listen_http_addr='0.0.0.0:%d'
control_plane_api=%q
control_plane_api_token=%q
http_auth_type='NeonJWT'
pg_auth_type='NeonJWT'
auth_validation_public_key_path=%q
virtual_file_io_mode='buffered'
disk_usage_based_eviction={max_usage_pct=60,min_avail_bytes=0,period='1s'}
remote_storage=%s
`, brokerHost, BrokerPort, PageserverPG, PageserverHTTP, upcallURL, token, PublicKeyPath, remoteStorage(s, "pageserver")),
	}
}

func SafekeeperCommand(s registry.S3Config, host, brokerHost string) []string {
	return []string{"safekeeper",
		fmt.Sprintf("--listen-pg=0.0.0.0:%d", SafekeeperPG),
		fmt.Sprintf("--advertise-pg=%s:%d", host, SafekeeperPG),
		fmt.Sprintf("--listen-http=0.0.0.0:%d", SafekeeperHTTP),
		"--id=1",
		fmt.Sprintf("--broker-endpoint=http://%s:%d", brokerHost, BrokerPort),
		"--partial-backup-timeout=3m",
		"--pg-auth-public-key-path=" + PublicKeyPath,
		"--http-auth-public-key-path=" + PublicKeyPath,
		"-D", "/data",
		"--remote-storage=" + remoteStorage(s, "safekeeper"),
	}
}

type TenantConfig struct {
	PITRInterval          string `json:"pitr_interval"`
	CheckpointTimeout     string `json:"checkpoint_timeout"`
	CheckpointDistance    int64  `json:"checkpoint_distance"`
	CompactionTargetSize  int64  `json:"compaction_target_size"`
	CompactionThreshold   int    `json:"compaction_threshold"`
	CompactionUpperLimit  int    `json:"compaction_upper_limit"`
	L0FlushDelayThreshold int    `json:"l0_flush_delay_threshold"`
	L0FlushStallThreshold int    `json:"l0_flush_stall_threshold"`
}

// NewTenantConfig fits a tenant's working set into the cache volume. Uncompacted L0
// layers and the output of a running compaction must be on local disk at the same time.
// If they do not fit, the pageserver fills its disk and hangs. Neon does not limit the
// L0 stack by default, so stall writes at 8 layers and size a layer at 1/40 of the volume.
func NewTenantConfig(cacheBytes int64) TenantConfig {
	const mib = 1 << 20
	layer := min(max(cacheBytes/40, 16*mib), 256*mib)
	return TenantConfig{PITRInterval: "7days", CheckpointTimeout: "1m", CheckpointDistance: layer, CompactionTargetSize: min(layer, 128*mib),
		CompactionThreshold: 4, CompactionUpperLimit: 4, L0FlushDelayThreshold: 6, L0FlushStallThreshold: 8}
}

// Scram returns a deterministic verifier so that unchanged credentials do not look like drift.
func Scram(username, password, saltSeed string) (string, error) {
	const iterations = 4096
	seed := sha256.Sum256([]byte(saltSeed + "/" + username))
	salt := seed[:16]
	salted, err := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	if err != nil {
		return "", err
	}
	mac := func(msg string) []byte {
		h := hmac.New(sha256.New, salted)
		h.Write([]byte(msg))
		return h.Sum(nil)
	}
	stored := sha256.Sum256(mac("Client Key"))
	b64 := base64.StdEncoding.EncodeToString
	return fmt.Sprintf("SCRAM-SHA-256$%d:%s$%s:%s", iterations, b64(salt), b64(stored[:]), b64(mac("Server Key"))), nil
}

// Admin is the only role in the compute configuration. compute_ctl gives such a role CREATEDB, CREATEROLE and,
// through neon_superuser, access to all data, so no application gets one.
const Admin = "neonops_admin"

type Compute struct {
	Name, TenantID, TimelineID, AdminPassword string
	PageserverHost, SafekeeperHost            string
	// StorageToken grants access to the tenant on the pageserver and the safekeeper.
	StorageToken string
	// MemoryLimit of the container in bytes.
	MemoryLimit int64
}

// Config names no databases: they change without a restart, through SQL.
func (c Compute) Config() ([]byte, error) {
	verifier, err := Scram(Admin, c.AdminPassword, c.TimelineID)
	if err != nil {
		return nil, err
	}
	type setting struct {
		Name    string `json:"name"`
		Value   string `json:"value"`
		Vartype string `json:"vartype"`
	}
	settings := []setting{
		{"fsync", "on", "bool"},
		{"synchronous_commit", "on", "enum"},
		// After a crash PostgreSQL must exit, so that the container starts again from the pageserver.
		// It cannot recover from its local WAL and would crash forever.
		{"restart_after_crash", "off", "bool"},
		{"port", fmt.Sprint(ComputePort), "integer"},
		{"wal_level", "logical", "enum"},
		{"listen_addresses", "0.0.0.0", "string"},
		{"unix_socket_directories", "", "string"},
		{"password_encryption", "scram-sha-256", "enum"},
		{"shared_buffers", fmt.Sprintf("%dMB", max(c.MemoryLimit/4/(1<<20), 128)), "string"},
		{"max_connections", "100", "integer"},
		// Whoever creates a role may use its privileges, for example to dump its tables.
		{"createrole_self_grant", "set, inherit", "string"},
		{"synchronous_standby_names", "walproposer", "string"},
		{"shared_preload_libraries", "neon", "string"},
		// Slow writers down when the pageserver falls behind.
		{"max_replication_write_lag", "500MB", "string"},
		{"neon.safekeepers", fmt.Sprintf("%s:%d", c.SafekeeperHost, SafekeeperPG), "string"},
		{"neon.pageserver_connstring", fmt.Sprintf("host=%s port=%d", c.PageserverHost, PageserverPG), "string"},
		{"neon.tenant_id", c.TenantID, "string"},
		{"neon.timeline_id", c.TimelineID, "string"},
	}
	return json.Marshal(map[string]any{
		"spec": map[string]any{
			"format_version": 1, "timestamp": "2025-01-01T00:00:00Z", "operation_uuid": "00000000-0000-0000-0000-000000000000",
			"suspend_timeout_seconds": -1, "delta_operations": []any{}, "storage_auth_token": c.StorageToken,
			"cluster": map[string]any{
				"cluster_id": c.Name, "name": c.Name, "state": "restarted", "settings": settings,
				"roles":     []any{map[string]any{"name": Admin, "encrypted_password": verifier, "options": nil}},
				"databases": []any{},
			},
		},
		"compute_ctl_config": map[string]any{"jwks": map[string]any{"keys": []any{}}},
	})
}

// ComputeCommand returns arguments for the image entrypoint, compute_ctl.
func ComputeCommand(name string) []string {
	return []string{"/usr/local/bin/compute_ctl", "--pgdata", "/tmp/pgdata",
		"-C", fmt.Sprintf("postgresql://cloud_admin@localhost:%d/postgres", ComputePort),
		"-b", "/usr/local/bin/postgres", "--compute-id", name, "--config", "/config/config.json"}
}
