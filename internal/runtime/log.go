package runtime

import (
	"os"
	"time"
)

// maxLog is where a log file is set aside and a new one begins. One old file is
// kept, so an instance's output never takes more than twice this much disk.
const maxLog = 5 << 20

// maxLogRate is per second. An instance that writes more has to wait. Otherwise
// it could keep the disk busy and slow down everything else on the worker.
const maxLogRate = 1 << 20

// cappedLog is the output of a detached instance.
type cappedLog struct {
	path string
	file *os.File
	size int

	second  time.Time // when the current second began
	written int       // since then
}

func openLog(path string) (*cappedLog, error) {
	l := &cappedLog{path: path}
	return l, l.open()
}

func (l *cappedLog) open() (err error) {
	l.size = 0
	l.file, err = os.OpenFile(l.path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	return err
}

// Write never fails. Losing output, for example because the disk is full, must
// not end the application, which an error here would do.
func (l *cappedLog) Write(p []byte) (int, error) {
	if l.size > 0 && l.size+len(p) > maxLog {
		l.file.Close()
		os.Rename(l.path, l.path+".old")
		l.open()
	}
	if time.Since(l.second) >= time.Second {
		l.second, l.written = time.Now(), 0
	}
	if l.written += len(p); l.written > maxLogRate {
		time.Sleep(time.Until(l.second.Add(time.Second)))
	}
	l.file.Write(p) // harmless if open failed
	l.size += len(p)
	return len(p), nil
}

func (l *cappedLog) Close() error { return l.file.Close() }
