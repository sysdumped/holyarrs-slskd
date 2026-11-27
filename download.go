package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Download states, as HolyArrs knows them.
const (
	stateQueued      = "queued"
	stateDownloading = "downloading"
	stateFinished    = "finished"
	stateFailed      = "failed"
)

// lostAfter is how long a job may be missing from slskd's list, right after
// it was added, before it counts as failed.
const lostAfter = 2 * time.Minute

// addJob is the "downloader" hook's op "add".
type addJob struct {
	Name     string `json:"name"`
	Category string `json:"category,omitempty"`
	File     []byte `json:"file,omitempty"`
	Magnet   string `json:"magnet,omitempty"`
	Stopped  bool   `json:"stopped,omitempty"`
}

// jobOut is one download as HolyArrs reads it. HolyArrs reads its own
// downloads.Job type, whose fields have no JSON names, so these keys are the
// Go field names.
type jobOut struct {
	ID          string    `json:"ID"`
	Name        string    `json:"Name"`
	Category    string    `json:"Category"`
	SavePath    string    `json:"SavePath"`
	ContentPath string    `json:"ContentPath"`
	Size        int64     `json:"Size"`
	Progress    float64   `json:"Progress"`
	Speed       int64     `json:"Speed"`
	ETA         int64     `json:"ETA"`
	State       string    `json:"State"`
	Detail      string    `json:"Detail"`
	Files       []fileOut `json:"Files"`
	AddedAt     int64     `json:"AddedAt"`
	DoneAt      int64     `json:"DoneAt"`
}

type fileOut struct {
	Name     string  `json:"name"`
	Size     int64   `json:"size"`
	Progress float64 `json:"progress"`
}

func (p *plugin) handleDownloader(ctx context.Context, op string, payload json.RawMessage) (any, error) {
	var in struct {
		ID          string `json:"id"`
		Category    string `json:"category"`
		DeleteFiles bool   `json:"delete_files"`
	}
	if op != "add" && op != "health" && len(payload) > 0 {
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, errors.New("the request could not be read")
		}
	}
	switch op {
	case "health":
		v, err := p.sl.Version(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]string{"version": "slskd " + trimTo(v, 40)}, nil
	case "add":
		var a addJob
		if err := json.Unmarshal(payload, &a); err != nil {
			return nil, errors.New("the request could not be read")
		}
		id, err := p.add(ctx, a)
		if err != nil {
			return nil, err
		}
		return map[string]string{"id": id}, nil
	case "list":
		return p.list(ctx, in.Category)
	case "get":
		return p.get(ctx, in.ID)
	case "remove":
		return nil, p.remove(ctx, in.ID, in.DeleteFiles)
	case "pause", "resume":
		return nil, errors.New("slskd can't pause or resume a download")
	}
	return nil, fmt.Errorf("unknown op %q", trimTo(op, 40))
}

func (p *plugin) add(ctx context.Context, a addJob) (string, error) {
	if len(a.File) == 0 {
		return "", errors.New("this download client only takes Soulseek Releases from the slskd Source")
	}
	var n grabNote
	if err := json.Unmarshal(a.File, &n); err != nil || n.V != 1 {
		return "", errors.New("this Release is not a Soulseek Release from the slskd Source")
	}
	if n.Username == "" || len(n.Files) == 0 || len(n.Files) > 2000 {
		return "", errors.New("the Soulseek Release names no user or no files")
	}
	for _, f := range n.Files {
		if f.Filename == "" || f.Size < 0 {
			return "", errors.New("the Soulseek Release has a file without a name")
		}
	}

	p.addMu.Lock()
	defer p.addMu.Unlock()
	now := p.now()
	// HolyArrs may send the same grab again when its first answer was lost.
	for _, j := range p.st.jobs() {
		if j.Username == n.Username && j.Directory == n.Directory && j.Category == a.Category &&
			(j.Final == "" || now.Sub(time.Unix(j.AddedAt, 0)) < 10*time.Minute) {
			return j.ID, nil
		}
	}

	name := strings.TrimSpace(a.Name)
	if name == "" {
		name = n.Title
	}
	j := dlJob{ID: randomHex(12), Name: name, Category: a.Category, Username: n.Username,
		Directory: n.Directory, Files: n.Files, AddedAt: now.Unix()}
	j.Batch = newUUID()
	j.Dest = "holyarrs/" + j.ID + "/" + safeName(cmpOr(n.Title, name, j.ID))
	err := p.sl.EnqueueBatch(ctx, j.Batch, n.Username, j.Dest, j.ID, n.Files)
	if errors.Is(err, errNotFound) {
		// slskd before 0.26: no batches. It saves into a folder named
		// after the remote folder.
		j.Batch = ""
		j.Dest = safeName(cmpOr(remoteBase(n.Directory), j.ID))
		err = p.sl.Enqueue(ctx, n.Username, n.Files)
	}
	if err != nil {
		return "", err
	}
	if a.Stopped {
		p.log.Printf("download %s was asked to start paused; slskd can't pause, so it starts now", j.ID)
	}
	p.st.putJob(j)
	if err := p.st.save(); err != nil {
		p.log.Printf("state could not be saved: %v", err)
	}
	p.log.Printf("download %s: %d files from one user", j.ID, len(j.Files))
	return j.ID, nil
}

func (p *plugin) list(ctx context.Context, category string) ([]jobOut, error) {
	ts, err := p.sl.Downloads(ctx)
	if err != nil {
		return nil, err
	}
	out := []jobOut{}
	changed := false
	for _, j := range p.st.jobs() {
		if category != "" && j.Category != category {
			continue
		}
		o, nj := p.status(j, ts)
		if nj.Final != j.Final || nj.DoneAt != j.DoneAt || nj.Detail != j.Detail {
			p.st.putJob(nj)
			changed = true
		}
		out = append(out, o)
	}
	if changed {
		if err := p.st.save(); err != nil {
			p.log.Printf("state could not be saved: %v", err)
		}
	}
	return out, nil
}

func (p *plugin) get(ctx context.Context, id string) (jobOut, error) {
	j, ok := p.st.job(id)
	if !ok {
		return jobOut{}, errors.New("no such download")
	}
	ts, err := p.sl.Downloads(ctx)
	if err != nil {
		return jobOut{}, err
	}
	o, nj := p.status(j, ts)
	if nj.Final != j.Final || nj.DoneAt != j.DoneAt || nj.Detail != j.Detail {
		p.st.putJob(nj)
		if err := p.st.save(); err != nil {
			p.log.Printf("state could not be saved: %v", err)
		}
	}
	return o, nil
}

func (p *plugin) remove(ctx context.Context, id string, deleteFiles bool) error {
	j, ok := p.st.job(id)
	if !ok {
		return nil // already gone
	}
	ts, err := p.sl.Downloads(ctx)
	if err != nil {
		return err
	}
	for _, t := range p.mine(j, ts) {
		if err := p.sl.Cancel(ctx, t.Username, t.ID); err != nil {
			return err
		}
	}
	if deleteFiles {
		if j.Batch != "" {
			err = p.sl.DeleteFolder(ctx, "holyarrs/"+j.ID)
		} else {
			for _, f := range j.Files {
				if err = p.sl.DeleteFile(ctx, j.Dest+"/"+remoteBase(f.Filename)); err != nil {
					break
				}
			}
		}
		if err != nil {
			return fmt.Errorf("the download was removed, but its files could not be deleted: %w", err)
		}
	}
	p.st.deleteJob(id)
	if err := p.st.save(); err != nil {
		p.log.Printf("state could not be saved: %v", err)
	}
	return nil
}

// mine are the transfers that belong to j: its user and its files, and its
// batch when slskd reports one.
func (p *plugin) mine(j dlJob, ts []transfer) []transfer {
	want := make(map[string]bool, len(j.Files))
	for _, f := range j.Files {
		want[f.Filename] = true
	}
	var out []transfer
	for _, t := range ts {
		if t.Username != j.Username || !want[t.Filename] {
			continue
		}
		if j.Batch != "" && t.BatchID != "" && !strings.EqualFold(t.BatchID, j.Batch) {
			continue
		}
		out = append(out, t)
	}
	return out
}

// status works out one job's state from its transfers, and returns the job
// with any final state it reached.
func (p *plugin) status(j dlJob, ts []transfer) (jobOut, dlJob) {
	o := jobOut{ID: j.ID, Name: j.Name, Category: j.Category, SavePath: p.cfg.DownloadsPath,
		ContentPath: joinPath(p.cfg.DownloadsPath, j.Dest), AddedAt: j.AddedAt, DoneAt: j.DoneAt}
	for _, f := range j.Files {
		o.Size += f.Size
	}
	mine := p.mine(j, ts)
	byName := map[string]transfer{}
	for _, t := range mine {
		byName[t.Filename] = t
	}

	var got int64
	done, failed, active := 0, 0, 0
	var why string
	place := 0
	for _, f := range j.Files {
		fo := fileOut{Name: remoteBase(f.Filename), Size: f.Size}
		t, ok := byName[f.Filename]
		switch {
		case !ok:
			if j.Final == stateFinished {
				fo.Progress = 1
				got += f.Size
			}
		case strings.Contains(t.State, "Succeeded"):
			done++
			fo.Progress = 1
			got += f.Size
		case strings.Contains(t.State, "Completed"):
			failed++
			if why == "" {
				why = strings.TrimSpace(strings.TrimPrefix(t.State, "Completed,"))
			}
			got += t.BytesTransferred
		case strings.Contains(t.State, "InProgress") || strings.Contains(t.State, "Initializing"):
			active++
			o.Speed += int64(t.AverageSpeed)
			got += t.BytesTransferred
		default:
			if t.PlaceInQueue != nil && *t.PlaceInQueue > 0 && (place == 0 || *t.PlaceInQueue < place) {
				place = *t.PlaceInQueue
			}
		}
		if ok && f.Size > 0 && fo.Progress < 1 {
			fo.Progress = min(float64(t.BytesTransferred)/float64(f.Size), 1)
		}
		o.Files = append(o.Files, fo)
	}
	if o.Size > 0 {
		o.Progress = min(float64(got)/float64(o.Size), 1)
	}

	now := p.now()
	switch {
	case j.Final != "":
		o.State, o.Detail = j.Final, j.Detail
		if j.Final == stateFinished {
			o.Progress = 1
		}
	case len(mine) == 0 && now.Sub(time.Unix(j.AddedAt, 0)) < lostAfter:
		o.State, o.Detail = stateQueued, "waiting for slskd"
	case len(mine) == 0:
		j.Final, j.Detail = stateFailed, "slskd no longer lists these downloads"
		o.State, o.Detail = j.Final, j.Detail
	case done == len(j.Files):
		j.Final, j.DoneAt = stateFinished, now.Unix()
		o.State, o.Progress, o.DoneAt = stateFinished, 1, j.DoneAt
	case failed > 0 && active == 0 && done+failed == len(mine):
		j.Final = stateFailed
		j.Detail = fmt.Sprintf("%d of %d files failed (%s)", failed, len(j.Files), cmpOr(why, "error"))
		o.State, o.Detail = j.Final, j.Detail
	case active > 0:
		o.State = stateDownloading
		if remaining := o.Size - got; o.Speed > 0 && remaining > 0 {
			o.ETA = remaining / o.Speed
		}
	default:
		o.State, o.Detail = stateQueued, "queued by the other user"
		if place > 0 {
			o.Detail = fmt.Sprintf("queued by the other user, place %d", place)
		}
	}
	return o, j
}

func joinPath(base, rel string) string {
	if base == "" {
		return rel
	}
	return strings.TrimRight(base, "/") + "/" + rel
}

// safeName is s made safe as one folder name on any file system.
func safeName(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || strings.ContainsRune(`<>:"/\|?*`, r) {
			return '_'
		}
		return r
	}, s)
	s = strings.Trim(s, ". ")
	if r := []rune(s); len(r) > 120 {
		s = strings.TrimRight(string(r[:120]), ". ")
	}
	if s == "" {
		s = "download"
	}
	return s
}

func cmpOr(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}
