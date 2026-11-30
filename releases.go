package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// pluginID is this plugin's id, which is also its Source address:
// plugin://slskd.
const pluginID = "slskd"

// grabType is the Release file's type. It must not be a torrent or nzb
// type, or HolyArrs would treat the Release as one.
const grabType = "application/x-soulseek+json"

// Torznab categories.
const (
	catAudio    = 3000
	catMP3      = 3010
	catLossless = 3040
)

type plugin struct {
	cfg   config
	sl    *slskd
	st    *store
	log   *log.Logger
	now   func() time.Time
	addMu sync.Mutex // one add at a time, so a repeated add is seen

	rootMu    sync.Mutex
	slskdRoot string // slskd's own downloads folder, read once
}

func newPlugin(cfg config, sl *slskd, st *store, l *log.Logger) *plugin {
	return &plugin{cfg: cfg, sl: sl, st: st, log: l, now: time.Now}
}

// feedCall and feedAnswer are the "releases" hook's op "fetch": one HTTP-like
// call HolyArrs makes of plugin://slskd, and the answer.
type feedCall struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Query  string `json:"query,omitempty"`
}

type feedAnswer struct {
	Status int    `json:"status"`
	Type   string `json:"type,omitempty"`
	Body   []byte `json:"body,omitempty"`
}

func (p *plugin) handleRelease(ctx context.Context, op string, payload json.RawMessage) (any, error) {
	if op != "fetch" {
		return nil, fmt.Errorf("unknown op %q", trimTo(op, 40))
	}
	var c feedCall
	if err := json.Unmarshal(payload, &c); err != nil {
		return nil, errors.New("the call could not be read")
	}
	if c.Method != "" && c.Method != http.MethodGet {
		return feedAnswer{Status: http.StatusMethodNotAllowed}, nil
	}
	switch {
	case c.Path == "/api" || c.Path == "/api/":
		return p.torznab(ctx, c.Query), nil
	case strings.HasPrefix(c.Path, "/grab/"):
		return p.grabFile(strings.TrimPrefix(c.Path, "/grab/")), nil
	}
	return feedAnswer{Status: http.StatusNotFound}, nil
}

func xmlAnswer(body []byte) feedAnswer {
	return feedAnswer{Status: http.StatusOK, Type: "application/xml; charset=utf-8", Body: body}
}

func (p *plugin) torznab(ctx context.Context, rawQuery string) feedAnswer {
	q, _ := url.ParseQuery(rawQuery)
	switch q.Get("t") {
	case "caps":
		return xmlAnswer([]byte(capsXML))
	case "music", "search":
	default:
		// Movie and show searches: Soulseek here is for music only.
		p.log.Printf("a %s search was left out: this Source is for music only", trimTo(q.Get("t"), 20))
		return xmlAnswer(rssXML(nil))
	}
	// A music search is music whatever categories the Source was given; a
	// plain text search keeps them, so a show title isn't searched here.
	if q.Get("t") == "search" && !wantsAudio(q.Get("cat")) {
		p.log.Printf("a search in categories %s was left out: they are not music (3000-3999)", trimTo(q.Get("cat"), 60))
		return xmlAnswer(rssXML(nil))
	}
	artist, album := strings.TrimSpace(q.Get("artist")), strings.TrimSpace(q.Get("album"))
	text := strings.TrimSpace(strings.Join([]string{artist, album, q.Get("q")}, " "))
	text = searchText(text)
	if text == "" {
		// A feed read with no words: Soulseek has no "newest" list.
		return xmlAnswer(rssXML(nil))
	}
	limit := p.cfg.MaxResults
	if n, err := strconv.Atoi(q.Get("limit")); err == nil && n > 0 && n < limit {
		limit = n
	}
	resps, err := p.sl.Search(ctx, text, p.cfg.SearchTime)
	if err != nil {
		p.log.Printf("search failed: %v", err)
		status := http.StatusBadGateway
		var se statusError
		if errors.As(err, &se) && (se.code == http.StatusUnauthorized || se.code == http.StatusForbidden) {
			status = http.StatusUnauthorized
		}
		return feedAnswer{Status: status, Type: "text/plain", Body: []byte(err.Error())}
	}
	rs := groupReleases(resps, p.cfg, artist, p.now())
	if len(rs) > limit {
		rs = rs[:limit]
	}
	p.st.addReleases(rs, p.now())
	if err := p.st.save(); err != nil {
		p.log.Printf("state could not be saved: %v", err)
	}
	p.log.Printf("search %q: %d answers, %d releases", text, len(resps), len(rs))
	return xmlAnswer(rssXML(rs))
}

// wantsAudio says whether a cat= list includes music, or is empty.
func wantsAudio(cats string) bool {
	if strings.TrimSpace(cats) == "" {
		return true
	}
	for _, c := range strings.Split(cats, ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(c)); err == nil && n >= 3000 && n < 4000 {
			return true
		}
	}
	return false
}

// searchText cleans a query for Soulseek: a word starting with "-" would
// exclude it, and most punctuation only narrows matches.
func searchText(s string) string {
	s = strings.Map(func(r rune) rune {
		switch r {
		case '"', '\'', '(', ')', '[', ']', '{', '}', ',', ':', ';', '!', '?', '/', '\\', '*', '&', '+',
			'\u2018', '\u2019', '\u201c', '\u201d', '\u00b4', '`':
			return ' '
		}
		return r
	}, s)
	var words []string
	for _, w := range strings.Fields(s) {
		w = strings.TrimLeft(w, "-")
		if w != "" {
			words = append(words, w)
		}
	}
	return strings.Join(words, " ")
}

// grabFile is the Release file: the note the download client reads.
func (p *plugin) grabFile(id string) feedAnswer {
	r, ok := p.st.release(id)
	if !ok {
		return feedAnswer{Status: http.StatusNotFound, Type: "text/plain", Body: []byte("this search result has expired; search again")}
	}
	b, _ := json.Marshal(grabNote{V: 1, Username: r.Username, Directory: r.Directory, Title: r.Title, Files: r.Files})
	return feedAnswer{Status: http.StatusOK, Type: grabType, Body: b}
}

// grabNote is the Release file's content.
type grabNote struct {
	V         int        `json:"v"`
	Username  string     `json:"username"`
	Directory string     `json:"directory"`
	Title     string     `json:"title"`
	Files     []wantFile `json:"files"`
}

var (
	lossless = map[string]bool{"flac": true, "alac": true, "wav": true, "aiff": true, "aif": true, "ape": true, "wv": true}
	lossy    = map[string]bool{"mp3": true, "m4a": true, "aac": true, "ogg": true, "opus": true}
	extras   = map[string]bool{"jpg": true, "jpeg": true, "png": true, "cue": true, "log": true}
	discDir  = regexp.MustCompile(`(?i)^(cd|disc|disk)\s*\d+$`)
)

// remoteDir and remoteBase split a Soulseek path, which may use \ or /.
func remoteDir(name string) string {
	if i := strings.LastIndexAny(name, `\/`); i >= 0 {
		return name[:i]
	}
	return ""
}

func remoteBase(name string) string {
	if i := strings.LastIndexAny(name, `\/`); i >= 0 {
		return name[i+1:]
	}
	return name
}

func extOf(f searchFile) string {
	e := strings.ToLower(strings.TrimPrefix(f.Extension, "."))
	if e == "" {
		e = strings.ToLower(strings.TrimPrefix(path.Ext(remoteBase(f.Filename)), "."))
	}
	return e
}

// groupReleases turns search answers into Releases: one per user and folder,
// keeping only folders whose audio matches the format settings.
func groupReleases(resps []searchResponse, cfg config, artist string, now time.Time) []*release {
	var out []*release
	for _, rsp := range resps {
		if rsp.Username == "" {
			continue
		}
		byDir := map[string][]searchFile{}
		var order []string
		for _, f := range rsp.Files {
			d := albumDir(remoteDir(f.Filename))
			if _, ok := byDir[d]; !ok {
				order = append(order, d)
			}
			byDir[d] = append(byDir[d], f)
		}
		for _, d := range order {
			if r := folderRelease(rsp, d, byDir[d], cfg, artist, now); r != nil {
				out = append(out, r)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Free != b.Free {
			return a.Free
		}
		if a.Queue != b.Queue {
			return a.Queue < b.Queue
		}
		return a.Speed > b.Speed
	})
	return out
}

func folderRelease(rsp searchResponse, dir string, files []searchFile, cfg config, artist string, now time.Time) *release {
	var keep []wantFile
	var size int64
	audio, losslessN, minRate := 0, 0, 0
	exts := map[string]int{}
	for _, f := range files {
		e := extOf(f)
		switch {
		case lossless[e]:
			losslessN++
		case lossy[e]:
			if f.BitRate != nil && *f.BitRate > 0 && (minRate == 0 || *f.BitRate < minRate) {
				minRate = *f.BitRate
			}
		case extras[e]:
			if f.Size <= 20<<20 {
				keep = append(keep, wantFile{Filename: f.Filename, Size: f.Size})
				size += f.Size
			}
			continue
		default:
			continue
		}
		audio++
		exts[e]++
		keep = append(keep, wantFile{Filename: f.Filename, Size: f.Size})
		size += f.Size
	}
	if audio == 0 {
		return nil
	}
	allLossless := losslessN == audio
	switch cfg.Format {
	case formatFLAC:
		if exts["flac"] != audio {
			return nil
		}
	case formatMP3:
		if exts["mp3"] != audio {
			return nil
		}
	}
	if !allLossless && losslessN > 0 {
		return nil // a mixed folder is rarely one clean album
	}
	if !allLossless && cfg.MinBitrate > 0 && minRate > 0 && minRate < cfg.MinBitrate {
		return nil
	}

	format := topExt(exts)
	tag := strings.ToUpper(format)
	if !allLossless && minRate > 0 {
		tag += " " + strconv.Itoa(minRate)
	}
	title := folderTitle(dir, artist)
	if !strings.Contains(strings.ToLower(title), strings.ToLower(format)) {
		title += " [" + tag + "]"
	}
	sum := sha256.Sum256([]byte(rsp.Username + "\x00" + dir))
	return &release{
		ID: hex.EncodeToString(sum[:12]), Title: title, Username: rsp.Username, Directory: dir,
		Files: keep, Size: size, Format: format, Bitrate: minRate,
		Free: rsp.HasFreeUploadSlot, Queue: rsp.QueueLength, Speed: rsp.UploadSpeed, Found: now,
	}
}

// albumDir is the folder a file's album is in: a "CD1" or "Disc 2" folder
// counts as part of its parent, so a two-disc album is one Release.
func albumDir(dir string) string {
	if discDir.MatchString(strings.TrimSpace(remoteBase(dir))) && remoteDir(dir) != "" {
		return remoteDir(dir)
	}
	return dir
}

func topExt(exts map[string]int) string {
	best, n := "", -1
	for e, c := range exts {
		if c > n || (c == n && e < best) {
			best, n = e, c
		}
	}
	return best
}

// folderTitle names a Release after its folder: "Disc 1" folders take their
// parent's name too, and the searched artist is added when missing.
func folderTitle(dir, artist string) string {
	leaf := remoteBase(dir)
	if discDir.MatchString(strings.TrimSpace(leaf)) {
		if parent := remoteBase(remoteDir(dir)); parent != "" {
			leaf = parent + " " + leaf
		}
	}
	leaf = strings.TrimSpace(strings.Map(func(r rune) rune {
		if r < 0x20 || r == '<' || r == '>' {
			return ' '
		}
		return r
	}, leaf))
	if leaf == "" {
		leaf = "Unknown folder"
	}
	if artist != "" && !strings.Contains(strings.ToLower(leaf), strings.ToLower(artist)) {
		leaf = artist + " - " + leaf
	}
	return leaf
}

const capsXML = `<?xml version="1.0" encoding="UTF-8"?>
<caps>
  <server title="slskd (Soulseek)"/>
  <limits max="100" default="50"/>
  <searching>
    <search available="yes" supportedParams="q"/>
    <tv-search available="no" supportedParams="q"/>
    <movie-search available="no" supportedParams="q"/>
    <music-search available="yes" supportedParams="q,artist,album"/>
    <audio-search available="yes" supportedParams="q,artist,album"/>
  </searching>
  <categories>
    <category id="3000" name="Audio">
      <subcat id="3010" name="Audio/MP3"/>
      <subcat id="3040" name="Audio/Lossless"/>
    </category>
  </categories>
</caps>
`

type rssItem struct {
	Title     string `xml:"title"`
	GUID      string `xml:"guid"`
	Link      string `xml:"link"`
	Size      int64  `xml:"size"`
	PubDate   string `xml:"pubDate,omitempty"`
	Enclosure struct {
		URL    string `xml:"url,attr"`
		Length int64  `xml:"length,attr"`
		Type   string `xml:"type,attr"`
	} `xml:"enclosure"`
	Attrs []rssAttr `xml:"torznab:attr"`
}

type rssAttr struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

func rssXML(rs []*release) []byte {
	type channel struct {
		Title string    `xml:"title"`
		Items []rssItem `xml:"item"`
	}
	doc := struct {
		XMLName xml.Name `xml:"rss"`
		Version string   `xml:"version,attr"`
		NS      string   `xml:"xmlns:torznab,attr"`
		Channel channel  `xml:"channel"`
	}{Version: "2.0", NS: "http://torznab.com/schemas/2015/feed", Channel: channel{Title: "slskd"}}
	for _, r := range rs {
		link := "plugin://" + pluginID + "/grab/" + r.ID
		// No pubDate: a Soulseek share has no posting date, and the search
		// time would look like a fresh post, which HolyArrs' automatic
		// searches hold for the whole protocol wait, restarted each search.
		it := rssItem{Title: r.Title, GUID: r.ID, Link: link, Size: r.Size}
		it.Enclosure.URL, it.Enclosure.Length, it.Enclosure.Type = link, r.Size, grabType
		cat := catAudio
		if lossless[r.Format] {
			cat = catLossless
		} else if r.Format == "mp3" {
			cat = catMP3
		}
		it.Attrs = []rssAttr{{"category", strconv.Itoa(catAudio)}, {"category", strconv.Itoa(cat)}, {"size", strconv.FormatInt(r.Size, 10)}}
		doc.Channel.Items = append(doc.Channel.Items, it)
	}
	var b bytes.Buffer
	b.WriteString(xml.Header)
	e := xml.NewEncoder(&b)
	e.Indent("", "  ")
	_ = e.Encode(doc)
	return b.Bytes()
}

func trimTo(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
