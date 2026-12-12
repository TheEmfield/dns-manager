package config

import "time"

type Config struct {
	Socket          string        `yaml:"socket"           env:"DNSMGR_SOCKET"           env-default:"/run/dnsmgr.sock"`
	ResolvPath      string        `yaml:"resolv_path"      env:"DNSMGR_RESOLV_PATH"      env-default:"/etc/resolv.conf"`
	StatePath       string        `yaml:"state_path"       env:"DNSMGR_STATE_PATH"       env-default:"/var/lib/dnsmgr/state.json"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout" env:"DNSMGR_SHUTDOWN_TIMEOUT" env-default:"5s"`

	Backup  Backup  `yaml:"backup"`
	Cluster Cluster `yaml:"cluster"`
}

type Backup struct {
	Mount         string        `yaml:"mount"          env:"DNSMGR_BACKUP_MOUNT"          env-default:"/mnt/backup"`
	Dir           string        `yaml:"dir"            env:"DNSMGR_BACKUP_DIR"            env-default:"dnsmgr"`
	CheckInterval time.Duration `yaml:"check_interval" env:"DNSMGR_BACKUP_CHECK_INTERVAL" env-default:"30s"`
}

type Cluster struct {
	Enabled      bool          `yaml:"enabled"       env:"DNSMGR_CLUSTER_ENABLED"       env-default:"false"`
	NodeID       string        `yaml:"node_id"       env:"DNSMGR_CLUSTER_NODE_ID"`
	PeerAddr     string        `yaml:"peer_addr"     env:"DNSMGR_CLUSTER_PEER_ADDR"`
	Listen       string        `yaml:"listen"        env:"DNSMGR_CLUSTER_LISTEN"        env-default:":7701"`
	SyncInterval time.Duration `yaml:"sync_interval" env:"DNSMGR_CLUSTER_SYNC_INTERVAL" env-default:"5s"`

	Insecure bool `yaml:"insecure" env:"DNSMGR_CLUSTER_INSECURE" env-default:"false"`
	TLS      TLS  `yaml:"tls"`
}

type TLS struct {
	Cert       string `yaml:"cert"        env:"DNSMGR_CLUSTER_TLS_CERT"`
	Key        string `yaml:"key"         env:"DNSMGR_CLUSTER_TLS_KEY"`
	CA         string `yaml:"ca"          env:"DNSMGR_CLUSTER_TLS_CA"`
	ServerName string `yaml:"server_name" env:"DNSMGR_CLUSTER_TLS_SERVER_NAME"`
}
