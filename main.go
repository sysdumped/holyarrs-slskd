// Command holyarrs-slskd is a HolyArrs plugin that brings Soulseek, through
// the owner's own slskd, as a music Source and a download client.
//
// As a Source (hook "releases") it answers Torznab calls: a music search is
// run on slskd, the answers are grouped by user and folder, and each folder
// becomes one Release. Its Release file is a small JSON note that names the
// user and the files.
//
// As a download client (hook "downloader") it takes that note, asks slskd to
// download the files into a folder of their own, and reports progress and the
// finished folder back to HolyArrs, which imports it.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
)

// version is set at build time with -ldflags "-X main.version=1.0.0".
var version = "dev"

const (
	envTarget = "HOLYARRS_PLUGIN_TARGET"
	envToken  = "HOLYARRS_PLUGIN_TOKEN"
	envData   = "HOLYARRS_PLUGIN_DATA"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	l := log.New(os.Stderr, "", 0)

	cfg, problems := loadConfig(os.Getenv)
	for _, p := range problems {
		l.Print(p)
	}
	target, token := os.Getenv(envTarget), os.Getenv(envToken)
	os.Unsetenv(envToken)
	data := os.Getenv(envData)
	if data == "" {
		data = "."
	}

	st, err := openStore(filepath.Join(data, "state.json"))
	if err != nil {
		l.Printf("saved state could not be read, starting empty: %v", err)
	}
	p := newPlugin(cfg, newSlskd(cfg.Address, cfg.APIKey), st, l)

	if target == "" || token == "" {
		// Without them there is no work to ask for. Wait to be stopped
		// rather than exit, which would turn the plugin off.
		l.Printf("%s or %s is not set; HolyArrs 1.3.0 or newer is needed", envTarget, envToken)
		<-ctx.Done()
		return
	}
	l.Printf("holyarrs-slskd %s started", version)

	var wg sync.WaitGroup
	for _, h := range []*hookLoop{
		newHookLoop(target, token, hookReleases, "sources.releases", 4, p.handleRelease, l),
		newHookLoop(target, token, hookDownloader, "sources.downloader", 4, p.handleDownloader, l),
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.run(ctx)
		}()
	}
	wg.Wait()
	if err := st.save(); err != nil {
		l.Printf("state could not be saved: %v", err)
	}
	l.Print("stopped")
}
