# sharestream

`sharestream` is a single-binary HTTP server that reads raw Annex B HEVC from stdin, parses it into access units, and serves a multi-client WebCodecs stream in the browser.

## Usage

```sh
sharestream
```

Pipeline examples:

```sh
virtcap | sharestream
```
