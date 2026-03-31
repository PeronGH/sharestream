package sharestream

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestIndexServesEmbeddedPage(t *testing.T) {
	server := NewServer(strings.NewReader(""), log.New(io.Discard, "", 0))
	testServer := httptest.NewServer(server)
	defer testServer.Close()

	response, err := http.Get(testServer.URL + "/")
	if err != nil {
		t.Fatalf("GET / error = %v", err)
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("ReadAll(/) error = %v", err)
	}

	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", response.StatusCode)
	}

	if !strings.Contains(string(body), "<title>sharestream</title>") {
		t.Fatalf("GET / body missing title: %q", string(body))
	}
}

func TestStatusReportsIdleState(t *testing.T) {
	server := NewServer(strings.NewReader(""), log.New(io.Discard, "", 0))
	testServer := httptest.NewServer(server)
	defer testServer.Close()

	status := fetchStatus(t, testServer.URL)
	if status.InUse {
		t.Fatalf("status.in_use = true, want false")
	}
}

func TestStreamForwardsInputBytes(t *testing.T) {
	reader, writer := io.Pipe()
	server := NewServer(reader, log.New(io.Discard, "", 0))
	testServer := httptest.NewServer(server)
	defer testServer.Close()

	response, err := http.Get(testServer.URL + "/stream")
	if err != nil {
		t.Fatalf("GET /stream error = %v", err)
	}
	defer response.Body.Close()

	payload := []byte{0, 0, 0, 1, 0x26, 0x01, 0x02, 0x03}
	go func() {
		_, _ = writer.Write(payload)
		_ = writer.Close()
	}()

	got, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("ReadAll(/stream) error = %v", err)
	}

	if string(got) != string(payload) {
		t.Fatalf("stream bytes = %v, want %v", got, payload)
	}
}

func TestSecondStreamWithoutTakeoverReturnsConflict(t *testing.T) {
	reader, writer := io.Pipe()
	defer writer.Close()

	server := NewServer(reader, log.New(io.Discard, "", 0))
	testServer := httptest.NewServer(server)
	defer testServer.Close()

	firstResponse, err := http.Get(testServer.URL + "/stream")
	if err != nil {
		t.Fatalf("first GET /stream error = %v", err)
	}
	defer firstResponse.Body.Close()

	secondResponse, err := http.Get(testServer.URL + "/stream")
	if err != nil {
		t.Fatalf("second GET /stream error = %v", err)
	}
	defer secondResponse.Body.Close()

	if secondResponse.StatusCode != http.StatusConflict {
		t.Fatalf("second GET /stream status = %d, want 409", secondResponse.StatusCode)
	}
}

func TestTakeoverReplacesActiveViewer(t *testing.T) {
	reader, writer := io.Pipe()
	server := NewServer(reader, log.New(io.Discard, "", 0))
	testServer := httptest.NewServer(server)
	defer testServer.Close()

	firstResponse, err := http.Get(testServer.URL + "/stream")
	if err != nil {
		t.Fatalf("first GET /stream error = %v", err)
	}
	defer firstResponse.Body.Close()

	secondResponse, err := http.Get(testServer.URL + "/stream?takeover=1")
	if err != nil {
		t.Fatalf("takeover GET /stream error = %v", err)
	}
	defer secondResponse.Body.Close()

	payload := []byte{0, 0, 0, 1, 0x40, 0x01}
	go func() {
		_, _ = writer.Write(payload)
		_ = writer.Close()
	}()

	got, err := io.ReadAll(secondResponse.Body)
	if err != nil {
		t.Fatalf("ReadAll(second stream) error = %v", err)
	}

	if string(got) != string(payload) {
		t.Fatalf("second stream bytes = %v, want %v", got, payload)
	}

	firstRead := make(chan error, 1)
	go func() {
		buffer := make([]byte, 1)
		_, readErr := firstResponse.Body.Read(buffer)
		firstRead <- readErr
	}()

	select {
	case err := <-firstRead:
		if err == nil {
			t.Fatalf("first stream stayed open after takeover")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("first stream did not close after takeover")
	}
}

func TestStatusReturnsIdleAfterDisconnect(t *testing.T) {
	reader, writer := io.Pipe()
	defer writer.Close()

	server := NewServer(reader, log.New(io.Discard, "", 0))
	testServer := httptest.NewServer(server)
	defer testServer.Close()

	response, err := http.Get(testServer.URL + "/stream")
	if err != nil {
		t.Fatalf("GET /stream error = %v", err)
	}

	if err := response.Body.Close(); err != nil {
		t.Fatalf("Body.Close() error = %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		status := fetchStatus(t, testServer.URL)
		if !status.InUse {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("status stayed in use after disconnect")
}

func fetchStatus(t *testing.T, baseURL string) streamStatus {
	t.Helper()

	response, err := http.Get(baseURL + "/status")
	if err != nil {
		t.Fatalf("GET /status error = %v", err)
	}
	defer response.Body.Close()

	var status streamStatus
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
		t.Fatalf("Decode(/status) error = %v", err)
	}

	return status
}

type streamStatus struct {
	InUse bool `json:"in_use"`
}
