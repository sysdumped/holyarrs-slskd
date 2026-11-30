package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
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
	j.Dest = "holyarrs/" + j.ID + "/" + safeName(cmpOr(n.Title, name, j.ID))

	// One batch per remote folder: an album in CD1 and CD2 folders keeps
	// them apart, so tracks with the same name don't meet.
	dirs, byDir := splitByDir(n.Files)
	j.Multi = len(dirs) > 1
	var err error
	for _, d := range dirs {
		dest := j.Dest
		if j.Multi && d != n.Directory {
			dest += "/" + safeName(cmpOr(remoteBase(d), "folder"))
		}
		b := newUUID()
		if err = p.sl.EnqueueBatch(ctx, b, n.Username, dest, j.ID, byDir[d]); err != nil {
			break
		}
		j.Batches = append(j.Batches, b)
	}
	if errors.Is(err, errNotFound) && len(j.Batches) == 0 {
		// slskd before 0.26: no batches. It saves each file into a folder
		// named after its remote folder.
		j.Dest = ""
		err = p.sl.Enqueue(ctx, n.Username, n.Files)
	}
	if err != nil {
		for _, b := range j.Batches {
			p.log.Printf("download %s: batch %s was sent before an error; cancel it in slskd if it is not wanted", j.ID, b)
		}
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
	root, err := p.root(ctx)
	if err != nil {
		return nil, err
	}
	out := []jobOut{}
	changed := false
	for _, j := range p.st.jobs() {
		if category != "" && j.Category != category {
			continue
		}
		o, nj := p.status(j, ts, root)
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
	root, err := p.root(ctx)
	if err != nil {
		return jobOut{}, err
	}
	o, nj := p.status(j, ts, root)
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
		if j.batched() {
			err = p.sl.DeleteFolder(ctx, "holyarrs/"+j.ID)
		} else {
			for _, f := range j.Files {
				if err = p.sl.DeleteFile(ctx, j.relPath(f)); err != nil {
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
		if t.BatchID != "" && j.batched() && !j.hasBatch(t.BatchID) {
			continue
		}
		out = append(out, t)
	}
	return out
}

// status works out one job's state from its transfers, and returns the job
// with any final state it reached.
func (p *plugin) status(j dlJob, ts []transfer, root string) (jobOut, dlJob) {
	o := jobOut{ID: j.ID, Name: j.Name, Category: j.Category, SavePath: root,
		ContentPath: joinPath(root, j.contentDir()), AddedAt: j.AddedAt, DoneAt: j.DoneAt}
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
		// HolyArrs finds each file at SavePath + Name, so Name carries
		// the folders below the downloads folder.
		fo := fileOut{Name: j.relPath(f), Size: f.Size}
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

// root is slskd's downloads folder as HolyArrs should be told it: the
// downloads_path setting when set, else the folder slskd reports, which the
// owner maps under Different folder names in the download client.
//
// Without a known folder HolyArrs could not find any file, so it gets an
// error that says what to set rather than an empty path.
func (p *plugin) root(ctx context.Context) (string, error) {
	if p.cfg.DownloadsPath != "" {
		return p.cfg.DownloadsPath, nil
	}
	p.rootMu.Lock()
	defer p.rootMu.Unlock()
	if p.slskdRoot != "" {
		return p.slskdRoot, nil
	}
	d, err := p.sl.DownloadsDir(ctx)
	var se statusError
	switch {
	case errors.As(err, &se) && se.code == http.StatusForbidden:
		// slskd 0.26 shares its settings with administrator keys only.
		err = errors.New("slskd shares its downloads folder only with an administrator API key; fill in the plugin's Downloads folder setting with that folder as HolyArrs sees it")
	case err != nil:
		err = fmt.Errorf("slskd's downloads folder could not be read (%w); fill in the plugin's Downloads folder setting", err)
	}
	if err != nil {
		p.log.Print(err)
		return "", err
	}
	p.slskdRoot = strings.TrimRight(d, "/")
	return p.slskdRoot, nil
}

// splitByDir groups files by remote folder, in the order first seen.
func splitByDir(files []wantFile) ([]string, map[string][]wantFile) {
	var dirs []string
	by := map[string][]wantFile{}
	for _, f := range files {
		d := remoteDir(f.Filename)
		if _, ok := by[d]; !ok {
			dirs = append(dirs, d)
		}
		by[d] = append(by[d], f)
	}
	return dirs, by
}

// batched says slskd took the job in batches with our own folder (0.26+).
func (j dlJob) batched() bool { return j.Batch != "" || len(j.Batches) > 0 }

func (j dlJob) hasBatch(id string) bool {
	if strings.EqualFold(j.Batch, id) {
		return true
	}
	for _, b := range j.Batches {
		if strings.EqualFold(b, id) {
			return true
		}
	}
	return false
}

// relPath is where slskd saves f, below its downloads folder.
func (j dlJob) relPath(f wantFile) string {
	base := remoteBase(f.Filename)
	leaf := remoteBase(remoteDir(f.Filename))
	switch {
	case j.batched() && j.Multi && remoteDir(f.Filename) != j.Directory:
		return j.Dest + "/" + safeName(cmpOr(leaf, "folder")) + "/" + base
	case j.batched():
		return j.Dest + "/" + base
	default:
		// Older slskd: a folder named after the remote folder, which on
		// Linux keeps every character but "/" and NUL.
		return strings.ReplaceAll(leaf, "\x00", "_") + "/" + base
	}
}

// contentDir is the job's own folder below the downloads folder.
func (j dlJob) contentDir() string {
	if j.batched() {
		return j.Dest
	}
	if j.Multi || len(j.Files) == 0 {
		return ""
	}
	return strings.ReplaceAll(remoteBase(remoteDir(j.Files[0].Filename)), "\x00", "_")
}
