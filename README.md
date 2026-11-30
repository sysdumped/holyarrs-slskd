# slskd (Soulseek) for HolyArrs

A [HolyArrs](https://holyarrs.com) plugin that finds and downloads **music** on
Soulseek through the [slskd](https://github.com/slskd/slskd) you run. It is
both a **Source** and a **download client**, with its own download type,
`soulseek`.

- **Source:** a music search in HolyArrs is run on slskd. The answers are
  grouped by user and folder, and each folder becomes one Release, such as
  `Radiohead - OK Computer (1997) [FLAC]`.
- **Download client:** a grab asks slskd to download that folder into
  `holyarrs/<download id>/<Release name>` inside slskd's downloads folder.
  The plugin follows the progress and tells HolyArrs where the finished
  album is, so HolyArrs imports it.

Your Soulseek login stays in slskd. The plugin only talks to the slskd
address you allow, and to HolyArrs.

## Needs

- HolyArrs 1.3.2 or newer, on Linux (the Docker image works).
- slskd 0.26 or newer. Older slskd works too, but then slskd picks the
  folder name itself and two grabs of folders with the same name can mix.
- HolyArrs must be able to read slskd's downloads folder, for example the
  same volume mounted in both containers.

## Set up

1. In slskd, add an API key under `web.authentication.api_keys` with
   `role: readwrite`. For *Remove after import* and removing downloads with
   their files, also set `remote_file_management: true` in `slskd.yml` (or
   `SLSKD_REMOTE_FILE_MANAGEMENT=true`): without it slskd refuses every file
   delete.
2. Install the plugin in HolyArrs and allow slskd's host and port, such as
   `slskd:5030`, as a server of your own. Use a name, not an IP address: if
   slskd runs elsewhere, give it a name in HolyArrs' container (for example
   `extra_hosts: ["slskd:192.168.1.20"]`).
3. Fill in the settings:

   | Setting | What to put |
   |---|---|
   | slskd address | Such as `http://slskd:5030` |
   | API key | The key from step 1 (stored encrypted) |
   | Downloads folder, as HolyArrs sees it | slskd's downloads folder as the path HolyArrs uses, such as `/downloads/slskd` |
   | Audio format | `any`, `flac` or `mp3` |
   | Lowest bitrate for lossy files | In kbps, default 256; `0` keeps all |
   | Search time | 5 to 45 seconds, default 15 |
   | Most Releases per search | 1 to 100, default 50 |

4. Add a **Source** with the address `plugin://slskd` and the download type
   `soulseek`. The download type `soulseek` is offered when you add the
   Source; editing an existing Source may offer only Torrents and Usenet, so
   add it again if `soulseek` is missing. With the wrong type, HolyArrs sends
   Soulseek Releases to your torrent client, which fails with "This
   Downloader cannot yet fetch download files through a Source proxy".
5. Add a **download client** under *From a plugin*, pick this plugin and the
   download type `soulseek`. With the downloads folder set as above, no
   *Different folder names* pair is needed.

   With an `administrator` API key you may instead leave the downloads folder
   empty: the plugin then reads slskd's own folder (in the slskd image,
   `/app/downloads`) and you map it under *Different folder names*, such as
   `/app/downloads` → `/downloads/slskd`. slskd 0.26 shows that folder to
   administrator keys only.

Each download lands in `holyarrs/<download id>/<Release name>/` inside
slskd's downloads folder; a two-disc album keeps `CD1` and `CD2` inside it.

## What it asks for

| | |
|---|---|
| Permissions | `sources.releases` (to be a Source), `sources.downloader` (to be a download client; HolyArrs shows a red warning for this one) |
| Hosts | None of its own. You allow your slskd host on the Plugins page |
| Folders | None. slskd writes the files and HolyArrs reads them |
| Data folder | `state.json`: recent search results (kept 7 days) and the downloads it follows |

## What it does not do

- No movies or shows: those searches return nothing.
- No pausing: slskd can't pause a download, so pause and resume say so.
- No telemetry, no other hosts, no code downloaded at run time.
- With *delete files*, removing a download asks slskd to delete only that
  download's own `holyarrs/<download id>` folder.

## Build and test

```sh
go vet ./...
go test ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -mod=readonly -o build/amd64/plugin .
```

## Licence

MIT
