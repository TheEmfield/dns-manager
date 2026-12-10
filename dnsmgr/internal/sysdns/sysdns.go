package sysdns

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/TheEmfield/dns-manager/internal/atomicfile"
	"github.com/TheEmfield/dns-manager/internal/domain"
)

const (
	defaultFilePerm = 0o644
	keyNameserver   = "nameserver"

	nameserverFields = 2
	addrFieldIndex   = 1
)

type File struct {
	path string
}

func New(path string) *File {
	return &File{path: path}
}

func (f *File) Read() ([]string, error) {
	file, err := os.Open(f.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []string{}, nil
		}
		return nil, fmt.Errorf("open resolv file: %w", err)
	}
	defer file.Close()

	servers := make([]string, 0)
	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		raw, ok := parseNameserver(scanner.Text())
		if !ok {
			continue
		}

		addr, err := domain.NormalizeAddr(raw)
		if err != nil {
			log.Printf("sysdns: skipping invalid nameserver %q in %s: %v", raw, f.path, err)
			continue
		}

		if !slices.Contains(servers, addr) {
			servers = append(servers, addr)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan resolv file: %w", err)
	}

	return servers, nil
}

func (f *File) Write(servers []string) error {
	normalized := make([]string, 0, len(servers))
	for _, s := range servers {
		n, err := domain.NormalizeAddr(s)
		if err != nil {
			return fmt.Errorf("refusing to write %q: %w", s, err)
		}
		normalized = append(normalized, n)
	}

	target := f.resolveTarget()

	perm := os.FileMode(defaultFilePerm)
	if fi, err := os.Stat(target); err == nil {
		perm = fi.Mode().Perm()
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat resolv file: %w", err)
	}

	raw, err := os.ReadFile(target)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read resolv file: %w", err)
	}

	var out []string
	inserted := false
	insert := func() {
		for _, s := range normalized {
			out = append(out, keyNameserver+" "+s)
		}
		inserted = true
	}

	if len(raw) > 0 {
		for _, line := range strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n") {
			if _, ok := parseNameserver(line); ok {
				if !inserted {
					insert()
				}
				continue
			}
			out = append(out, line)
		}
	}
	if !inserted {
		insert()
	}

	data := ""
	if len(out) > 0 {
		data = strings.Join(out, "\n") + "\n"
	}
	return atomicfile.Write(target, []byte(data), perm)
}

func (f *File) resolveTarget() string {
	resolved, err := filepath.EvalSymlinks(f.path)
	if err == nil {
		return resolved
	}
	return f.path
}

func parseNameserver(line string) (string, bool) {
	fields := strings.Fields(line)
	if len(fields) < nameserverFields || fields[0] != keyNameserver {
		return "", false
	}
	return fields[addrFieldIndex], true
}
