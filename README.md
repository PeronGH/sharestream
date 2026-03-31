# sharestream

`sharestream` is a Windows-friendly single-binary HTTP server that reads raw Annex B HEVC from stdin, parses it into access units, and serves a multi-client WebCodecs stream in the browser.

## Usage

```sh
sharestream --listen 0.0.0.0:8080
```

Pipeline examples:

```sh
virtcap | sharestream
```

## Behavior

- `/` serves a single embedded HTML page.
- `/status` returns `{"has_input":true|false,"viewer_count":number,"started":true|false}`.
- `/ws` serves a multi-client WebSocket stream.
- `sharestream` always drains stdin, even when no browser is connected.
- HEVC Annex B parsing, access-unit assembly, keyframe tracking, and restart-point management all happen in Go.
- Each client has its own queue and can be resynced to the latest keyframe without affecting other viewers.

## Browser Notes

- The page is intentionally minimal.
- The page checks WebCodecs support at runtime.
- The page does not parse Annex B itself; it consumes server-framed access units over WebSocket and feeds them directly to `VideoDecoder`.
