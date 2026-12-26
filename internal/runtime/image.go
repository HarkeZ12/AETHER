package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// DefaultRoot is where a worker keeps its images and instances.
const DefaultRoot = "/var/lib/aether"

// Image is a read-only base filesystem and the instructions for starting it:
//
//	<root>/images/<alias>/rootfs/
//	<root>/images/<alias>/image.json
type Image struct {
	Rootfs   string
	Manifest Manifest
	uid, gid int
}

// Manifest is the content of image.json. Paths are absolute inside the image.
type Manifest struct {
	Command string            `json:"command"`
	Args    []string          `json:"args"`
	Workdir string            `json:"workdir"`
	User    string            `json:"user"` // numeric "uid:gid", never root
	Env     map[string]string `json:"env"`
}

// The alias becomes part of a path and of the overlay mount options, where
// slashes, commas and colons have a meaning.
var aliasPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

var errImageMissing = errors.New("not installed")

// FindImage loads an installed image by its alias.
func FindImage(root, alias string) (Image, error) {
	if !aliasPattern.MatchString(alias) {
		return Image{}, fmt.Errorf("invalid image alias %q", alias)
	}
	dir := filepath.Join(root, "images", alias)
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return Image{}, fmt.Errorf("image %s: %w", alias, errImageMissing)
	}
	img, err := LoadImage(dir)
	if err != nil {
		return Image{}, fmt.Errorf("image %s: %w", alias, err)
	}
	return img, nil
}

// LoadImage reads and checks the image stored in dir.
func LoadImage(dir string) (Image, error) {
	f, err := os.Open(filepath.Join(dir, "image.json"))
	if err != nil {
		return Image{}, err
	}
	defer f.Close()

	img := Image{Rootfs: filepath.Join(dir, "rootfs")}
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields() // a misspelled field must not be skipped silently
	if err := dec.Decode(&img.Manifest); err != nil {
		return Image{}, fmt.Errorf("image.json: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return Image{}, errors.New("image.json: unexpected data after the manifest")
	}
	if img.uid, img.gid, err = img.Manifest.check(); err != nil {
		return Image{}, fmt.Errorf("image.json: %w", err)
	}
	if info, err := os.Lstat(img.Rootfs); err != nil {
		return Image{}, err
	} else if !info.IsDir() {
		return Image{}, errors.New("rootfs is not a directory")
	}
	return img, nil
}

func (m Manifest) check() (uid, gid int, err error) {
	if !path.IsAbs(m.Command) {
		return 0, 0, errors.New("command must be an absolute path")
	}
	if !path.IsAbs(m.Workdir) {
		return 0, 0, errors.New("workdir must be an absolute path")
	}
	for name := range m.Env {
		if name == "" || strings.Contains(name, "=") {
			return 0, 0, fmt.Errorf("invalid environment name %q", name)
		}
	}
	u, g, ok := strings.Cut(m.User, ":")
	uid, uidErr := strconv.Atoi(u)
	gid, gidErr := strconv.Atoi(g)
	if !ok || uidErr != nil || gidErr != nil || uid < 1 || gid < 1 {
		return 0, 0, errors.New(`user must be a numeric non-root "uid:gid"`)
	}
	return uid, gid, nil
}
