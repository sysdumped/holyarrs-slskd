package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// slskd talks to the owner's slskd over its HTTP API (v0). Requests go
// through the HolyArrs proxy, which Go's net/http picks up from the
// environment; the owner allows slskd's host on the Plugins page.
type slskd struct {
	base   string
	key    string
	client *http.Client
	// noProxy is set when HolyArrs gave no proxy: it does that only when
	// the owner allowed no host, so slskd can't be reached at all.
	noProxy bool
}

func newSlskd(base, key string) *slskd {
	return &slskd{base: strings.TrimRight(base, "/"), key: key,
		client:  &http.Client{Timeout: 30 * time.Second},
		noProxy: os.Getenv("HTTP_PROXY") == "" && os.Getenv("http_proxy") == ""}
}

// errNotFound is slskd answering 404.
var errNotFound = errors.New("not found")

// statusError is any other answer slskd refused with.
type statusError struct{ code int }

func (e statusError) Error() string {
	switch e.code {
	case http.StatusUnauthorized:
		return "slskd refused the API key; check the api_key setting"
	case http.StatusForbidden:
		return "slskd refused this; the API key needs role readwrite"
	}
	return fmt.Sprintf("slskd answered status %d", e.code)
}

func (s *slskd) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.base+"/api/v0"+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("X-API-Key", s.key)
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := s.client.Do(req)
	if err != nil {
		if s.noProxy {
			return fmt.Errorf("slskd could not be reached: %w; HolyArrs gave this plugin no way out: add slskd's host and port, such as slskd:5030, to the servers it may reach", plain(err))
		}
		return fmt.Errorf("slskd could not be reached: %w", plain(err))
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return errNotFound
	}
	if resp.StatusCode/100 != 2 {
		return statusError{resp.StatusCode}
	}
	if out == nil {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<20)).Decode(out); err != nil {
		return fmt.Errorf("slskd's answer could not be read: %w", err)
	}
	return nil
}

// Version is slskd's version.
func (s *slskd) Version(ctx context.Context) (string, error) {
	var v string
	err := s.do(ctx, http.MethodGet, "/application/version", nil, &v)
	return v, err
}

// DownloadsDir is slskd's downloads folder, as slskd itself sees it.
func (s *slskd) DownloadsDir(ctx context.Context) (string, error) {
	var o struct {
		Directories struct {
			Downloads string `json:"downloads"`
		} `json:"directories"`
	}
	if err := s.do(ctx, http.MethodGet, "/options", nil, &o); err != nil {
		return "", err
	}
	if o.Directories.Downloads == "" {
		return "", errors.New("slskd did not say where its downloads folder is")
	}
	return o.Directories.Downloads, nil
}

// Search types, as slskd's API sends them.
type searchFile struct {
	Filename   string `json:"filename"`
	Size       int64  `json:"size"`
	BitRate    *int   `json:"bitRate"`
	BitDepth   *int   `json:"bitDepth"`
	SampleRate *int   `json:"sampleRate"`
	Length     *int   `json:"length"`
	Extension  string `json:"extension"`
}

type searchResponse struct {
	Username          string       `json:"username"`
	Files             []searchFile `json:"files"`
	HasFreeUploadSlot bool         `json:"hasFreeUploadSlot"`
	QueueLength       int64        `json:"queueLength"`
	UploadSpeed       int64        `json:"uploadSpeed"`
}

type searchState struct {
	ID         string `json:"id"`
	IsComplete bool   `json:"isComplete"`
	State      string `json:"state"`
}

// Search runs one search and returns the answers once it ends or wait runs
// out. The search is removed from slskd afterwards.
func (s *slskd) Search(ctx context.Context, text string, wait time.Duration) ([]searchResponse, error) {
	id := newUUID()
	in := map[string]any{
		"id":            id,
		"searchText":    text,
		"searchTimeout": wait.Milliseconds(),
		"responseLimit": 200,
		"fileLimit":     20000,
	}
	if err := s.do(ctx, http.MethodPost, "/searches", in, nil); err != nil {
		return nil, err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		s.do(cctx, http.MethodDelete, "/searches/"+id, nil, nil)
	}()

	deadline := time.Now().Add(wait + 5*time.Second)
	for {
		var st searchState
		if err := s.do(ctx, http.MethodGet, "/searches/"+id, nil, &st); err != nil {
			return nil, err
		}
		if st.IsComplete || strings.Contains(st.State, "Completed") || time.Now().After(deadline) {
			break
		}
		if !sleep(ctx, time.Second) {
			return nil, ctx.Err()
		}
	}
	var out []searchResponse
	if err := s.do(ctx, http.MethodGet, "/searches/"+id+"/responses", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// transfer is one file download as slskd reports it.
type transfer struct {
	ID               string  `json:"id"`
	BatchID          string  `json:"batchId"`
	Username         string  `json:"username"`
	Filename         string  `json:"filename"`
	Size             int64   `json:"size"`
	State            string  `json:"state"`
	BytesTransferred int64   `json:"bytesTransferred"`
	AverageSpeed     float64 `json:"averageSpeed"`
	PlaceInQueue     *int    `json:"placeInQueue"`
	Exception        string  `json:"exception"`
}

type wantFile struct {
	Filename string `json:"filename"`
	Size     int64  `json:"size"`
}

// EnqueueBatch asks slskd (0.26 or newer) to download files from user into
// destination, a folder inside slskd's downloads folder. errNotFound means
// this slskd has no batches.
func (s *slskd) EnqueueBatch(ctx context.Context, batchID, user, destination, externalID string, files []wantFile) error {
	in := map[string]any{
		"id":       batchID,
		"username": user,
		"files":    files,
		"options":  map[string]any{"destination": destination, "externalId": externalID},
	}
	err := s.do(ctx, http.MethodPost, "/transfers/downloads/batches", in, nil)
	var se statusError
	if errors.As(err, &se) && se.code == http.StatusMethodNotAllowed {
		return errNotFound
	}
	return err
}

// Enqueue asks an older slskd to download files from user. It saves them in
// a folder named after the remote folder.
func (s *slskd) Enqueue(ctx context.Context, user string, files []wantFile) error {
	return s.do(ctx, http.MethodPost, "/transfers/downloads/"+url.PathEscape(user), files, nil)
}

// Downloads lists every download slskd knows.
func (s *slskd) Downloads(ctx context.Context) ([]transfer, error) {
	var users []struct {
		Directories []struct {
			Files []transfer `json:"files"`
		} `json:"directories"`
	}
	if err := s.do(ctx, http.MethodGet, "/transfers/downloads", nil, &users); err != nil {
		return nil, err
	}
	var out []transfer
	for _, u := range users {
		for _, d := range u.Directories {
			out = append(out, d.Files...)
		}
	}
	return out, nil
}

// Cancel stops one download and takes it off slskd's list.
func (s *slskd) Cancel(ctx context.Context, user, id string) error {
	err := s.do(ctx, http.MethodDelete, "/transfers/downloads/"+url.PathEscape(user)+"/"+url.PathEscape(id)+"?remove=true", nil, nil)
	if errors.Is(err, errNotFound) {
		return nil
	}
	return err
}

// DeleteFolder deletes a folder inside slskd's downloads folder.
func (s *slskd) DeleteFolder(ctx context.Context, rel string) error {
	return s.deleteRel(ctx, "/files/downloads/directories/", rel)
}

// DeleteFile deletes a file inside slskd's downloads folder.
func (s *slskd) DeleteFile(ctx context.Context, rel string) error {
	return s.deleteRel(ctx, "/files/downloads/files/", rel)
}

func (s *slskd) deleteRel(ctx context.Context, prefix, rel string) error {
	enc := url.PathEscape(base64.StdEncoding.EncodeToString([]byte(rel)))
	err := s.do(ctx, http.MethodDelete, prefix+enc, nil, nil)
	if errors.Is(err, errNotFound) {
		return nil
	}
	var se statusError
	if errors.As(err, &se) && se.code == http.StatusForbidden {
		// slskd answers 403 to every file delete unless remote file
		// management is on, whatever the key's role.
		return errors.New("slskd does not allow deleting files; set remote_file_management: true in slskd.yml (or SLSKD_REMOTE_FILE_MANAGEMENT=true) and give the API key role readwrite")
	}
	return err
}
