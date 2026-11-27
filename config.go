package main

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Format is which audio files a search keeps.
const (
	formatAny  = "any"
	formatFLAC = "flac"
	formatMP3  = "mp3"
)

type config struct {
	Address       string        // slskd's base address, such as http://slskd:5030
	APIKey        string        // an slskd API key
	DownloadsPath string        // slskd's downloads folder as HolyArrs sees it
	SearchTime    time.Duration // how long slskd searches
	Format        string        // formatAny, formatFLAC or formatMP3
	MinBitrate    int           // kbps, for lossy files only
	MaxResults    int           // most Releases one search returns
}

// loadConfig reads the settings. Bad values fall back to the default and are
// reported, so the plugin still starts and the owner sees why in the log.
func loadConfig(getenv func(string) string) (config, []string) {
	var problems []string
	get := func(key string) string { return strings.TrimSpace(getenv("HOLYARRS_PLUGIN_SETTING_" + key)) }
	num := func(key string, def, lo, hi int) int {
		v := get(key)
		if v == "" {
			return def
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < lo || n > hi {
			problems = append(problems, fmt.Sprintf("setting %s must be a whole number from %d to %d; using %d", strings.ToLower(key), lo, hi, def))
			return def
		}
		return n
	}

	c := config{
		Address:       strings.TrimRight(get("ADDRESS"), "/"),
		APIKey:        get("API_KEY"),
		DownloadsPath: strings.TrimRight(get("DOWNLOADS_PATH"), "/"),
		SearchTime:    time.Duration(num("SEARCH_SECONDS", 15, 5, 45)) * time.Second,
		Format:        strings.ToLower(get("FORMAT")),
		MinBitrate:    num("MIN_BITRATE", 256, 0, 320),
		MaxResults:    num("MAX_RESULTS", 50, 1, 100),
	}
	if c.Address == "" {
		c.Address = "http://slskd:5030"
	}
	if u, err := url.Parse(c.Address); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		problems = append(problems, "setting address must look like http://slskd:5030")
	}
	if c.APIKey == "" {
		problems = append(problems, "setting api_key is empty; add an API key in slskd's settings (web.authentication.api_keys) and paste it here")
	}
	if c.DownloadsPath == "" {
		problems = append(problems, "setting downloads_path is empty; HolyArrs won't know where finished downloads are")
	}
	switch c.Format {
	case formatAny, formatFLAC, formatMP3:
	case "":
		c.Format = formatAny
	default:
		problems = append(problems, "setting format must be any, flac or mp3; using any")
		c.Format = formatAny
	}
	return c, problems
}
