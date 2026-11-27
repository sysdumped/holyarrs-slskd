package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const (
	releaseKeep = 7 * 24 * time.Hour // how long a search result can still be grabbed
	releaseMost = 5000
)

// release is one folder of one user, found by a search.
type release struct {
	ID        string     `json:"id"`
	Title     string     `json:"title"`
	Username  string     `json:"username"`
	Directory string     `json:"directory"`
	Files     []wantFile `json:"files"`
	Size      int64      `json:"size"`
	Format    string     `json:"format"`
	Bitrate   int        `json:"bitrate,omitempty"`
	Free      bool       `json:"free"`
	Queue     int64      `json:"queue"`
	Speed     int64      `json:"speed"`
	Found     time.Time  `json:"found"`
}

// dlJob is one download HolyArrs handed over.
type dlJob struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	Category  string     `json:"category,omitempty"`
	Username  string     `json:"username"`
	Directory string     `json:"directory"`
	Files     []wantFile `json:"files"`
	// Dest is the folder inside slskd's downloads folder that the job's
	// files land in. Batch says slskd was given Dest (0.26+); without it
	// slskd chose the folder itself.
	Dest  string `json:"dest"`
	Batch string `json:"batch,omitempty"` // 1.0.0 jobs: one batch
	// Batches are the slskd batches, one per remote folder; Multi says the
	// files came from several folders (CD1, CD2) and each has its own.
	Batches []string `json:"batches,omitempty"`
	Multi   bool     `json:"multi,omitempty"`
	AddedAt int64    `json:"added_at"`
	DoneAt  int64    `json:"done_at,omitempty"`
	// Final is set once the job finished or failed for good, so it keeps
	// that state after slskd forgets the transfers.
	Final  string `json:"final,omitempty"`
	Detail string `json:"detail,omitempty"`
}

type storeData struct {
	Releases map[string]*release `json:"releases"`
	Jobs     map[string]*dlJob   `json:"jobs"`
}

// store keeps search results and downloads in a JSON file in the data folder.
type store struct {
	path string
	mu   sync.Mutex
	d    storeData
}

func openStore(path string) (*store, error) {
	s := &store{path: path, d: storeData{Releases: map[string]*release{}, Jobs: map[string]*dlJob{}}}
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	var d storeData
	if err := json.Unmarshal(b, &d); err != nil {
		return s, err
	}
	if d.Releases != nil {
		s.d.Releases = d.Releases
	}
	if d.Jobs != nil {
		s.d.Jobs = d.Jobs
	}
	return s, nil
}

// save writes the file whole, through a temporary file.
func (s *store) save() error {
	s.mu.Lock()
	b, err := json.Marshal(s.d)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *store) addReleases(rs []*release, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range rs {
		s.d.Releases[r.ID] = r
	}
	// Drop old ones, then the oldest beyond the cap.
	for id, r := range s.d.Releases {
		if now.Sub(r.Found) > releaseKeep {
			delete(s.d.Releases, id)
		}
	}
	if extra := len(s.d.Releases) - releaseMost; extra > 0 {
		all := make([]*release, 0, len(s.d.Releases))
		for _, r := range s.d.Releases {
			all = append(all, r)
		}
		sort.Slice(all, func(i, j int) bool { return all[i].Found.Before(all[j].Found) })
		for _, r := range all[:extra] {
			delete(s.d.Releases, r.ID)
		}
	}
}

func (s *store) release(id string) (release, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.d.Releases[id]
	if !ok {
		return release{}, false
	}
	return *r, true
}

func (s *store) putJob(j dlJob) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.d.Jobs[j.ID] = &j
}

func (s *store) job(id string) (dlJob, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.d.Jobs[id]
	if !ok {
		return dlJob{}, false
	}
	return *j, true
}

func (s *store) jobs() []dlJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]dlJob, 0, len(s.d.Jobs))
	for _, j := range s.d.Jobs {
		out = append(out, *j)
	}
	sort.Slice(out, func(i, k int) bool { return out[i].AddedAt < out[k].AddedAt })
	return out
}

func (s *store) deleteJob(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.d.Jobs, id)
}
