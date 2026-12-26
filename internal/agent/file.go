package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"time"

	"github.com/HarkeZ12/AETHER/internal/runtime"
)

// Local runs replicas with the real runtime.
type Local struct{ Root string }

func (l Local) Start(s runtime.Spec) (runtime.Instance, runtime.Result, error) {
	s.Root = l.Root
	return runtime.Start(s)
}
func (l Local) List() ([]runtime.Instance, error) { return runtime.List(l.Root) }
func (l Local) Stop(id string) error              { return runtime.Stop(l.Root, id) }
func (l Local) Remove(id string) error            { return runtime.Remove(l.Root, id) }
func (l Local) Cleanup() ([]string, error)        { return runtime.Cleanup(l.Root) }

// FollowFile takes the desired replicas from a file with an "assignments" array
// and applies every change until ctx ends. It is meant for a single worker
// without a controller.
func (a *Agent) FollowFile(ctx context.Context, path string) {
	var seen []byte
	unreadable := ""
	for {
		data, err := os.ReadFile(path)
		if err == nil && (seen == nil || !bytes.Equal(data, seen)) {
			seen = data
			var file struct {
				Assignments *[]Assignment `json:"assignments"`
			}
			err = json.Unmarshal(data, &file)
			switch {
			case err != nil:
			case file.Assignments == nil:
				// Without this, a wrong file would stop everything.
				a.Log.Error("no assignments array, keeping the previous one", "file", path)
			default:
				err = a.SetDesired(*file.Assignments)
			}
			if err != nil {
				a.Log.Error("invalid assignments, keeping the previous ones", "file", path, "error", err)
			}
		} else if err != nil && err.Error() != unreadable {
			a.Log.Error("cannot read assignments", "error", err)
			unreadable = err.Error()
		}
		if err == nil {
			unreadable = ""
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}
