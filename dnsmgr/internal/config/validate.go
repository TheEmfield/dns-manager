package config

import (
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

var nodeIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

func (c *Config) Validate() error {
	var errs []error
	add := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	for name, v := range map[string]string{
		"socket":       c.Socket,
		"resolv_path":  c.ResolvPath,
		"state_path":   c.StatePath,
		"backup.mount": c.Backup.Mount,
	} {
		if !filepath.IsAbs(v) {
			add("%s must be an absolute path, got %q", name, v)
		}
	}

	mount := filepath.Clean(c.Backup.Mount)
	if mount == "/" {
		add("backup.mount must be the mount point of a separate disk, not /")
	}
	if !filepath.IsLocal(c.Backup.Dir) {
		add("backup.dir must be a relative path inside the backup disk, got %q", c.Backup.Dir)
	}
	if strings.HasPrefix(filepath.Clean(c.StatePath)+"/", mount+"/") {
		add("state_path must not be on the backup disk (%s): the backup would not be a separate copy", mount)
	}

	if c.ShutdownTimeout <= 0 {
		add("shutdown_timeout must be positive")
	}
	if c.Backup.CheckInterval <= 0 {
		add("backup.check_interval must be positive")
	}

	if c.Cluster.Enabled {
		errs = append(errs, c.Cluster.validate()...)
	}
	return errors.Join(errs...)
}

func (c *Cluster) validate() []error {
	var errs []error
	add := func(format string, a ...any) { errs = append(errs, fmt.Errorf("cluster: "+format, a...)) }

	if !nodeIDPattern.MatchString(c.NodeID) {
		add("node_id must match %s and be unique in the cluster, got %q", nodeIDPattern, c.NodeID)
	}
	if err := checkHostPort(c.PeerAddr, true); err != nil {
		add("peer_addr: %v", err)
	}
	if err := checkHostPort(c.Listen, false); err != nil {
		add("listen: %v", err)
	}
	if c.SyncInterval <= 0 {
		add("sync_interval must be positive")
	}
	if !c.Insecure {
		for name, v := range map[string]string{
			"tls.cert": c.TLS.Cert, "tls.key": c.TLS.Key, "tls.ca": c.TLS.CA, "tls.server_name": c.TLS.ServerName,
		} {
			if strings.TrimSpace(v) == "" {
				add("%s is required (or set insecure: true for local tests only)", name)
			}
		}
	}
	return errs
}

func checkHostPort(addr string, hostRequired bool) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("want host:port, got %q", addr)
	}
	if hostRequired && host == "" {
		return fmt.Errorf("host is required in %q", addr)
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
		return fmt.Errorf("bad port in %q", addr)
	}
	return nil
}
