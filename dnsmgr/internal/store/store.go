package store

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/TheEmfield/dns-manager/internal/atomicfile"
	"github.com/TheEmfield/dns-manager/internal/domain"
)

const (
	dirPerm  = 0o755
	filePerm = 0o644

	mountInfoPath = "/proc/self/mountinfo"

	mountPointFieldIndex = 4
	mountInfoMinFields   = mountPointFieldIndex + 1
	jsonIndent           = "  "
)

var mountInfoUnescape = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

type FileStore struct {
	path       string
	mountPoint string // "" = проверка монтирования не нужна
}

func NewFile(path string) *FileStore { return &FileStore{path: path} }

func NewMountedFile(mountPoint, path string) *FileStore {
	return &FileStore{path: path, mountPoint: mountPoint}
}

func (s *FileStore) Load() (domain.State, error) {
	if err := s.checkMount(); err != nil {
		return domain.State{}, err
	}

	data, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return domain.State{}, domain.ErrNoState
		}
		return domain.State{}, fmt.Errorf("read state file %s: %w", s.path, err)
	}

	var st domain.State
	if err := json.Unmarshal(data, &st); err != nil {
		return domain.State{}, fmt.Errorf("unmarshal state file %s: %w", s.path, err)
	}
	if st.Servers == nil {
		st.Servers = []string{}
	}

	return st, nil
}

func (s *FileStore) Save(st domain.State) error {
	if err := s.checkMount(); err != nil {
		return err
	}

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, dirPerm); err != nil {
		return fmt.Errorf("create state dir %s: %w", dir, err)
	}

	if st.Servers == nil {
		st.Servers = []string{}
	}
	data, err := json.MarshalIndent(st, "", jsonIndent)
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}
	data = append(data, '\n')

	if err := atomicfile.Write(s.path, data, filePerm); err != nil {
		return fmt.Errorf("atomic write state file %s: %w", s.path, err)
	}

	return nil
}

func (s *FileStore) checkMount() error {
	if s.mountPoint == "" {
		return nil
	}
	ok, err := IsMountPoint(s.mountPoint)
	if err != nil {
		return fmt.Errorf("%w: check mount %s: %v", domain.ErrBackupUnavailable, s.mountPoint, err)
	}
	if !ok {
		return fmt.Errorf("%w: %s is not mounted", domain.ErrBackupUnavailable, s.mountPoint)
	}
	return nil
}

func IsMountPoint(dir string) (bool, error) {
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return false, err
	}

	f, err := os.Open(mountInfoPath)
	if err != nil {
		return false, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < mountInfoMinFields {
			continue
		}
		if mountInfoUnescape.Replace(fields[mountPointFieldIndex]) == resolved {
			return true, nil
		}
	}
	return false, sc.Err()
}
