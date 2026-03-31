# sharestream

`sharestream` is a Windows-friendly single-binary HTTP server that reads raw Annex B HEVC from stdin, serves one embedded HTML page, and decodes the stream in the browser with WebCodecs.

## Usage

```sh
sharestream --listen 0.0.0.0:8080
```

Pipeline examples:

```sh
virtcap | sharestream
virtcap | hevcrelay | sharestream
```

## Behavior

- `/` serves a single embedded HTML page.
- `/status` returns `{"in_use":true|false}`.
- `/stream` allows one active viewer at a time.
- `/stream?takeover=1` disconnects the current viewer and takes the single stream slot.
- Backpressure is explicit: the active stream response reads stdin directly and flushes bytes to the client without extra buffering or replay.

## Browser Notes

- The page is intentionally minimal.
- The page checks WebCodecs support at runtime.
- The page parses raw Annex B HEVC into access units in JavaScript before feeding them to `VideoDecoder`.
