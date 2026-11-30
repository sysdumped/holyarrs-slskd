package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func ip(n int) *int { return &n }

// fakeSlskd is a small slskd: searches, batches, downloads and deletes.
type fakeSlskd struct {
	mu        sync.Mutex
	key       string
	noBatches bool
	// noFileManagement is slskd with remote_file_management off.
	noFileManagement bool
	// adminOnlyOptions is slskd 0.26, which shows its settings to
	// administrator keys only.
	adminOnlyOptions bool
	responses        []searchResponse
	transfers        []transfer
	batches          []map[string]any
	legacy           []string // users enqueued the old way
	deleted          []string // decoded paths
	cancelled        []string
	searches         []string
}

func (f *fakeSlskd) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("X-API-Key") != f.key {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	p := strings.TrimPrefix(r.URL.Path, "/api/v0")
	js := func(v any) { w.Header().Set("Content-Type", "application/json"); json.NewEncoder(w).Encode(v) }
	switch {
	case r.Method == "GET" && p == "/options" && f.adminOnlyOptions:
		w.WriteHeader(http.StatusForbidden)
	case r.Method == "GET" && p == "/options":
		js(map[string]any{"directories": map[string]any{"downloads": "/app/downloads", "incomplete": "/app/incomplete"}})
	case r.Method == "GET" && p == "/application/version":
		js("0.26.2")
	case r.Method == "POST" && p == "/searches":
		var in map[string]any
		json.NewDecoder(r.Body).Decode(&in)
		f.searches = append(f.searches, in["searchText"].(string))
		js(map[string]any{"id": in["id"]})
	case r.Method == "GET" && strings.HasPrefix(p, "/searches/") && strings.HasSuffix(p, "/responses"):
		js(f.responses)
	case r.Method == "GET" && strings.HasPrefix(p, "/searches/"):
		js(map[string]any{"isComplete": true, "state": "Completed, TimedOut"})
	case r.Method == "DELETE" && strings.HasPrefix(p, "/searches/"):
		w.WriteHeader(http.StatusNoContent)
	case r.Method == "POST" && p == "/transfers/downloads/batches":
		if f.noBatches {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var in map[string]any
		json.NewDecoder(r.Body).Decode(&in)
		f.batches = append(f.batches, in)
		for _, x := range in["files"].([]any) {
			m := x.(map[string]any)
			f.transfers = append(f.transfers, transfer{ID: newUUID(), BatchID: in["id"].(string), Username: in["username"].(string),
				Filename: m["filename"].(string), Size: int64(m["size"].(float64)), State: "Queued, Remotely"})
		}
		w.WriteHeader(http.StatusCreated)
	case r.Method == "POST" && strings.HasPrefix(p, "/transfers/downloads/"):
		user := strings.TrimPrefix(r.URL.EscapedPath(), "/api/v0/transfers/downloads/")
		var files []wantFile
		json.NewDecoder(r.Body).Decode(&files)
		f.legacy = append(f.legacy, user)
		for _, x := range files {
			f.transfers = append(f.transfers, transfer{ID: newUUID(), Username: user, Filename: x.Filename, Size: x.Size, State: "Requested"})
		}
		w.WriteHeader(http.StatusCreated)
	case r.Method == "GET" && p == "/transfers/downloads":
		js([]any{map[string]any{"directories": []any{map[string]any{"files": f.transfers}}}})
	case r.Method == "DELETE" && strings.HasPrefix(p, "/transfers/downloads/"):
		f.cancelled = append(f.cancelled, p)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == "DELETE" && strings.HasPrefix(p, "/files/downloads/") && f.noFileManagement:
		w.WriteHeader(http.StatusForbidden)
	case r.Method == "DELETE" && strings.HasPrefix(p, "/files/downloads/"):
		enc := p[strings.LastIndex(p, "/")+1:]
		b, _ := base64.StdEncoding.DecodeString(enc)
		f.deleted = append(f.deleted, string(b))
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeSlskd) setState(state string, bytes int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.transfers {
		f.transfers[i].State = state
		f.transfers[i].BytesTransferred = bytes
	}
}

var album = searchResponse{
	Username: "alice", HasFreeUploadSlot: true, UploadSpeed: 500000,
	Files: []searchFile{
		{Filename: `@@music\Radiohead\OK Computer (1997)\01 Airbag.flac`, Size: 30_000_000},
		{Filename: `@@music\Radiohead\OK Computer (1997)\02 Paranoid Android.flac`, Size: 40_000_000},
		{Filename: `@@music\Radiohead\OK Computer (1997)\cover.jpg`, Size: 200_000},
		{Filename: `@@music\Radiohead\OK Computer (1997)\video.mkv`, Size: 900_000_000},
	},
}

var lowMP3 = searchResponse{
	Username: "bob", QueueLength: 5,
	Files: []searchFile{
		{Filename: `share/OK Computer/01.mp3`, Size: 3_000_000, BitRate: ip(128)},
	},
}

func newTest(t *testing.T, f *fakeSlskd) (*plugin, *httptest.Server) {
	t.Helper()
	f.key = "k"
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	st, _ := openStore(filepath.Join(t.TempDir(), "state.json"))
	cfg := config{Address: srv.URL, APIKey: "k", DownloadsPath: "/downloads", SearchTime: 5 * time.Second,
		Format: formatAny, MinBitrate: 256, MaxResults: 50}
	sl := newSlskd(srv.URL, "k")
	sl.client.Transport = &http.Transport{Proxy: nil}
	return newPlugin(cfg, sl, st, log.New(io.Discard, "", 0)), srv
}

func fetch(t *testing.T, p *plugin, path, query string) feedAnswer {
	t.Helper()
	b, _ := json.Marshal(feedCall{Method: "GET", Path: path, Query: query})
	out, err := p.handleRelease(context.Background(), "fetch", b)
	if err != nil {
		t.Fatalf("fetch %s: %v", path, err)
	}
	return out.(feedAnswer)
}

type parsedItem struct {
	Title     string `xml:"title"`
	Link      string `xml:"link"`
	Size      int64  `xml:"size"`
	Enclosure struct {
		URL  string `xml:"url,attr"`
		Type string `xml:"type,attr"`
	} `xml:"enclosure"`
}

func items(t *testing.T, body []byte) []parsedItem {
	t.Helper()
	var x struct {
		Items []parsedItem `xml:"channel>item"`
	}
	if err := xml.Unmarshal(body, &x); err != nil {
		t.Fatalf("bad rss: %v\n%s", err, body)
	}
	return x.Items
}

func TestCaps(t *testing.T) {
	p, _ := newTest(t, &fakeSlskd{})
	a := fetch(t, p, "/api", "t=caps")
	if a.Status != 200 || !strings.Contains(string(a.Body), `<music-search available="yes" supportedParams="q,artist,album"/>`) {
		t.Fatalf("caps: %d %s", a.Status, a.Body)
	}
}

func TestSearchGroupsAndFilters(t *testing.T) {
	f := &fakeSlskd{responses: []searchResponse{lowMP3, album}}
	p, _ := newTest(t, f)
	a := fetch(t, p, "/api", "t=music&artist=Radiohead&album=OK+Computer&cat=3000")
	its := items(t, a.Body)
	if len(its) != 1 {
		t.Fatalf("want 1 release (the 128 kbps one dropped), got %d: %+v", len(its), its)
	}
	it := its[0]
	if it.Title != "Radiohead - OK Computer (1997) [FLAC]" {
		t.Errorf("title %q", it.Title)
	}
	if it.Size != 70_200_000 {
		t.Errorf("size %d: the video must be left out, the cover kept", it.Size)
	}
	if !strings.HasPrefix(it.Enclosure.URL, "plugin://slskd/grab/") || it.Enclosure.Type != grabType {
		t.Errorf("enclosure %+v", it.Enclosure)
	}
	if f.searches[0] != "Radiohead OK Computer" {
		t.Errorf("search text %q", f.searches[0])
	}
}

func TestMovieSearchAndEmptyFeedAreEmpty(t *testing.T) {
	f := &fakeSlskd{responses: []searchResponse{album}}
	p, _ := newTest(t, f)
	for _, q := range []string{"t=movie&q=Heat", "t=search", "t=search&q=x&cat=2000"} {
		if n := len(items(t, fetch(t, p, "/api", q).Body)); n != 0 {
			t.Errorf("%s: %d items", q, n)
		}
	}
	if len(f.searches) != 0 {
		t.Errorf("slskd was searched: %v", f.searches)
	}
}

func TestSearchText(t *testing.T) {
	if got := searchText(`AC/DC - "Back in Black" (Remastered)`); got != "AC DC Back in Black Remastered" {
		t.Errorf("got %q", got)
	}
	if got := searchText("Watain Rabid Death\u2019s Curse"); got != "Watain Rabid Death s Curse" {
		t.Errorf("got %q", got)
	}
}

func TestGrabAddFinish(t *testing.T) {
	f := &fakeSlskd{responses: []searchResponse{album}}
	p, _ := newTest(t, f)
	it := items(t, fetch(t, p, "/api", "t=music&artist=Radiohead&album=OK+Computer").Body)[0]
	grab := fetch(t, p, strings.TrimPrefix(it.Link, "plugin://slskd"), "")
	if grab.Status != 200 {
		t.Fatalf("grab %d", grab.Status)
	}
	add, _ := json.Marshal(addJob{Name: it.Title, Category: "music", File: grab.Body})
	out, err := p.handleDownloader(context.Background(), "add", add)
	if err != nil {
		t.Fatal(err)
	}
	id := out.(map[string]string)["id"]
	if len(f.batches) != 1 {
		t.Fatalf("batches %d", len(f.batches))
	}
	dest := f.batches[0]["options"].(map[string]any)["destination"].(string)
	if dest != "holyarrs/"+id+"/Radiohead - OK Computer (1997) [FLAC]" {
		t.Errorf("destination %q", dest)
	}
	if n := len(f.batches[0]["files"].([]any)); n != 3 {
		t.Errorf("files %d", n)
	}

	// The same grab again gets the same id.
	out2, _ := p.handleDownloader(context.Background(), "add", add)
	if out2.(map[string]string)["id"] != id || len(f.batches) != 1 {
		t.Errorf("repeated add made a new download")
	}

	list := func() jobOut {
		b, _ := json.Marshal(map[string]string{"category": "music"})
		out, err := p.handleDownloader(context.Background(), "list", b)
		if err != nil {
			t.Fatal(err)
		}
		js := out.([]jobOut)
		if len(js) != 1 {
			t.Fatalf("list %d", len(js))
		}
		return js[0]
	}
	if j := list(); j.State != stateQueued {
		t.Errorf("state %s", j.State)
	}
	f.setState("InProgress", 1_000_000)
	if j := list(); j.State != stateDownloading || j.Progress <= 0 {
		t.Errorf("state %s progress %f", j.State, j.Progress)
	}
	f.setState("Completed, Succeeded", 0)
	j := list()
	if j.State != stateFinished || j.Progress != 1 || j.ContentPath != "/downloads/"+dest || j.DoneAt == 0 {
		t.Errorf("finished: %+v", j)
	}
	// HolyArrs looks for each file at SavePath + Name.
	if j.SavePath != "/downloads" || j.Files[0].Name != dest+"/01 Airbag.flac" {
		t.Errorf("file paths: save %q, first %q", j.SavePath, j.Files[0].Name)
	}
	// It stays finished after slskd forgets the transfers.
	f.mu.Lock()
	f.transfers = nil
	f.mu.Unlock()
	if j := list(); j.State != stateFinished {
		t.Errorf("after slskd cleared: %s", j.State)
	}

	// Other categories don't see it.
	b, _ := json.Marshal(map[string]string{"category": "other"})
	if out, _ := p.handleDownloader(context.Background(), "list", b); len(out.([]jobOut)) != 0 {
		t.Error("listed in another category")
	}

	// The JSON keys are the ones HolyArrs reads.
	raw, _ := json.Marshal(j)
	for _, k := range []string{`"ID"`, `"SavePath"`, `"ContentPath"`, `"Progress"`, `"State"`, `"Files"`} {
		if !strings.Contains(string(raw), k) {
			t.Errorf("missing %s in %s", k, raw)
		}
	}

	rm, _ := json.Marshal(map[string]any{"id": id, "delete_files": true})
	if _, err := p.handleDownloader(context.Background(), "remove", rm); err != nil {
		t.Fatal(err)
	}
	if len(f.deleted) != 1 || f.deleted[0] != "holyarrs/"+id {
		t.Errorf("deleted %v", f.deleted)
	}
	g, _ := json.Marshal(map[string]string{"id": id})
	if _, err := p.handleDownloader(context.Background(), "get", g); err == nil {
		t.Error("removed download still found")
	}
}

func TestFailedDownload(t *testing.T) {
	f := &fakeSlskd{responses: []searchResponse{album}}
	p, _ := newTest(t, f)
	it := items(t, fetch(t, p, "/api", "t=search&q=Radiohead").Body)[0]
	grab := fetch(t, p, strings.TrimPrefix(it.Link, "plugin://slskd"), "")
	add, _ := json.Marshal(addJob{Name: it.Title, File: grab.Body})
	out, _ := p.handleDownloader(context.Background(), "add", add)
	f.setState("Completed, Rejected", 0)
	g, _ := json.Marshal(map[string]string{"id": out.(map[string]string)["id"]})
	o, err := p.handleDownloader(context.Background(), "get", g)
	if err != nil {
		t.Fatal(err)
	}
	if j := o.(jobOut); j.State != stateFailed || !strings.Contains(j.Detail, "Rejected") {
		t.Errorf("%s %q", j.State, j.Detail)
	}
}

func TestOldSlskdWithoutBatches(t *testing.T) {
	f := &fakeSlskd{responses: []searchResponse{album}, noBatches: true}
	p, _ := newTest(t, f)
	it := items(t, fetch(t, p, "/api", "t=search&q=Radiohead").Body)[0]
	grab := fetch(t, p, strings.TrimPrefix(it.Link, "plugin://slskd"), "")
	add, _ := json.Marshal(addJob{Name: it.Title, File: grab.Body})
	out, err := p.handleDownloader(context.Background(), "add", add)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.legacy) != 1 || f.legacy[0] != "alice" {
		t.Fatalf("legacy %v", f.legacy)
	}
	f.setState("Completed, Succeeded", 0)
	g, _ := json.Marshal(map[string]string{"id": out.(map[string]string)["id"]})
	o, _ := p.handleDownloader(context.Background(), "get", g)
	if j := o.(jobOut); j.ContentPath != "/downloads/OK Computer (1997)" || j.State != stateFinished {
		t.Errorf("%+v", j)
	}
}

func TestRefusals(t *testing.T) {
	p, _ := newTest(t, &fakeSlskd{})
	add, _ := json.Marshal(addJob{Name: "x", Magnet: "magnet:?xt=urn:btih:abc"})
	if _, err := p.handleDownloader(context.Background(), "add", add); err == nil {
		t.Error("a magnet was taken")
	}
	add, _ = json.Marshal(addJob{Name: "x", File: []byte("d8:announce...")})
	if _, err := p.handleDownloader(context.Background(), "add", add); err == nil {
		t.Error("a torrent file was taken")
	}
	if _, err := p.handleDownloader(context.Background(), "pause", []byte(`{"id":"x"}`)); err == nil {
		t.Error("pause did not say no")
	}
	if a := fetch(t, p, "/grab/nope", ""); a.Status != 404 {
		t.Errorf("unknown grab: %d", a.Status)
	}
	out, err := p.handleDownloader(context.Background(), "health", nil)
	if err != nil || out.(map[string]string)["version"] != "slskd 0.26.2" {
		t.Errorf("health %v %v", out, err)
	}
	p.sl.key = "wrong"
	if _, err := p.handleDownloader(context.Background(), "health", nil); err == nil || !strings.Contains(err.Error(), "API key") {
		t.Errorf("bad key: %v", err)
	}
}

// TestHookLoop runs the plugin's poll loop against a fake HolyArrs.
func TestHookLoop(t *testing.T) {
	var mu sync.Mutex
	var answers []map[string]any
	sent := false
	ha := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" || r.URL.Path != "/api/v1/plugin-hooks/downloader" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if r.Method == "GET" {
			if sent {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			sent = true
			json.NewEncoder(w).Encode(job{ID: "j1", Op: "pause", Payload: json.RawMessage(`{"id":"x"}`)})
			return
		}
		var a map[string]any
		json.NewDecoder(r.Body).Decode(&a)
		answers = append(answers, a)
	}))
	defer ha.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p, _ := newTest(t, &fakeSlskd{})
	h := newHookLoop(ha.URL, "tok", hookDownloader, "sources.downloader", 2, p.handleDownloader, log.New(io.Discard, "", 0))
	h.pause = func(ctx context.Context, d time.Duration) bool { return sleep(ctx, 10*time.Millisecond) }
	go h.run(ctx)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(answers)
		mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(answers) != 1 || answers[0]["job"] != "j1" || !strings.Contains(answers[0]["error"].(string), "pause") {
		t.Fatalf("answers %v", answers)
	}
}

func TestConfig(t *testing.T) {
	env := map[string]string{
		"HOLYARRS_PLUGIN_SETTING_ADDRESS":        "http://slskd:5030/",
		"HOLYARRS_PLUGIN_SETTING_API_KEY":        "k",
		"HOLYARRS_PLUGIN_SETTING_DOWNLOADS_PATH": "/data/slskd/",
		"HOLYARRS_PLUGIN_SETTING_SEARCH_SECONDS": "900",
		"HOLYARRS_PLUGIN_SETTING_FORMAT":         "flac",
	}
	c, problems := loadConfig(func(k string) string { return env[k] })
	if c.Address != "http://slskd:5030" || c.DownloadsPath != "/data/slskd" || c.SearchTime != 15*time.Second || c.Format != formatFLAC {
		t.Errorf("%+v", c)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "search_seconds") {
		t.Errorf("problems %v", problems)
	}
}

func TestTwoDiscAlbum(t *testing.T) {
	two := searchResponse{Username: "carol", HasFreeUploadSlot: true, Files: []searchFile{
		{Filename: `Music\Alice in Chains\Rainier Fog (2018)\CD1\01 The One You Know.flac`, Size: 10},
		{Filename: `Music\Alice in Chains\Rainier Fog (2018)\CD1\02 Rainier Fog.flac`, Size: 10},
		{Filename: `Music\Alice in Chains\Rainier Fog (2018)\CD2\01 Drone.flac`, Size: 10},
		{Filename: `Music\Alice in Chains\Rainier Fog (2018)\cover.jpg`, Size: 1},
	}}
	f := &fakeSlskd{responses: []searchResponse{two}}
	p, _ := newTest(t, f)
	p.cfg.DownloadsPath = "" // use slskd's own folder
	its := items(t, fetch(t, p, "/api", "t=music&artist=Alice+in+Chains&album=Rainier+Fog").Body)
	if len(its) != 1 || its[0].Title != "Alice in Chains - Rainier Fog (2018) [FLAC]" || its[0].Size != 31 {
		t.Fatalf("want one release of both discs: %+v", its)
	}
	grab := fetch(t, p, strings.TrimPrefix(its[0].Link, "plugin://slskd"), "")
	add, _ := json.Marshal(addJob{Name: its[0].Title, File: grab.Body})
	out, err := p.handleDownloader(context.Background(), "add", add)
	if err != nil {
		t.Fatal(err)
	}
	id := out.(map[string]string)["id"]
	if len(f.batches) != 3 {
		t.Fatalf("want one batch per folder (album, CD1, CD2), got %d", len(f.batches))
	}
	base := "holyarrs/" + id + "/Alice in Chains - Rainier Fog (2018) [FLAC]"
	var dests []string
	for _, b := range f.batches {
		dests = append(dests, b["options"].(map[string]any)["destination"].(string))
	}
	want := []string{base + "/CD1", base + "/CD2", base}
	for _, w := range want {
		found := false
		for _, d := range dests {
			found = found || d == w
		}
		if !found {
			t.Errorf("no batch into %q: %v", w, dests)
		}
	}
	f.setState("Completed, Succeeded", 0)
	g, _ := json.Marshal(map[string]string{"id": id})
	o, _ := p.handleDownloader(context.Background(), "get", g)
	j := o.(jobOut)
	if j.State != stateFinished || j.SavePath != "/app/downloads" {
		t.Fatalf("%s %q", j.State, j.SavePath)
	}
	names := map[string]bool{}
	for _, fo := range j.Files {
		names[fo.Name] = true
	}
	for _, n := range []string{base + "/CD1/01 The One You Know.flac", base + "/CD2/01 Drone.flac", base + "/cover.jpg"} {
		if !names[n] {
			t.Errorf("missing %q in %v", n, names)
		}
	}
}

func TestDeleteWithoutRemoteFileManagement(t *testing.T) {
	f := &fakeSlskd{responses: []searchResponse{album}, noFileManagement: true}
	p, _ := newTest(t, f)
	it := items(t, fetch(t, p, "/api", "t=search&q=Radiohead").Body)[0]
	grab := fetch(t, p, strings.TrimPrefix(it.Link, "plugin://slskd"), "")
	add, _ := json.Marshal(addJob{Name: it.Title, File: grab.Body})
	out, _ := p.handleDownloader(context.Background(), "add", add)
	rm, _ := json.Marshal(map[string]any{"id": out.(map[string]string)["id"], "delete_files": true})
	_, err := p.handleDownloader(context.Background(), "remove", rm)
	if err == nil || !strings.Contains(err.Error(), "remote_file_management") {
		t.Fatalf("want a remote_file_management hint, got %v", err)
	}
}

func TestNoDownloadsFolderSaysWhatToSet(t *testing.T) {
	f := &fakeSlskd{responses: []searchResponse{album}, adminOnlyOptions: true}
	p, _ := newTest(t, f)
	p.cfg.DownloadsPath = ""
	it := items(t, fetch(t, p, "/api", "t=search&q=Radiohead").Body)[0]
	grab := fetch(t, p, strings.TrimPrefix(it.Link, "plugin://slskd"), "")
	add, _ := json.Marshal(addJob{Name: it.Title, File: grab.Body})
	if _, err := p.handleDownloader(context.Background(), "add", add); err != nil {
		t.Fatal(err)
	}
	_, err := p.handleDownloader(context.Background(), "list", []byte(`{}`))
	if err == nil || !strings.Contains(err.Error(), "Downloads folder") {
		t.Fatalf("want a hint to set the Downloads folder, got %v", err)
	}
	p.cfg.DownloadsPath = "/downloads/slsk/completed"
	out, err := p.handleDownloader(context.Background(), "list", []byte(`{}`))
	if err != nil || out.([]jobOut)[0].SavePath != "/downloads/slsk/completed" {
		t.Fatalf("%v %v", out, err)
	}
}

func TestMusicSearchIgnoresOddCategories(t *testing.T) {
	f := &fakeSlskd{responses: []searchResponse{album}}
	p, _ := newTest(t, f)
	if n := len(items(t, fetch(t, p, "/api", "t=music&artist=Radiohead&album=OK+Computer&cat=100123").Body)); n != 1 {
		t.Fatalf("a music search with custom categories gave %d releases", n)
	}
	if n := len(items(t, fetch(t, p, "/api", "t=search&q=Some+Show&cat=5000").Body)); n != 0 || len(f.searches) != 1 {
		t.Fatalf("a show search reached slskd: %d releases, searches %v", n, f.searches)
	}
}

func TestReleasesHaveNoPostingDate(t *testing.T) {
	p, _ := newTest(t, &fakeSlskd{responses: []searchResponse{album}})
	body := fetch(t, p, "/api", "t=music&artist=Radiohead&album=OK+Computer").Body
	if len(items(t, body)) != 1 || strings.Contains(string(body), "pubDate") {
		t.Fatalf("a release has a posting date, which HolyArrs would hold:\n%s", body)
	}
}
