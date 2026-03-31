package sharestream

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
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
	reader, writer := io.Pipe()
	defer writer.Close()

	server := NewServer(reader, log.New(io.Discard, "", 0))
	testServer := httptest.NewServer(server)
	defer testServer.Close()

	status := fetchStatus(t, testServer.URL)
	if !status.HasInput {
		t.Fatalf("status.has_input = false, want true")
	}
	if status.ViewerCount != 0 {
		t.Fatalf("status.viewer_count = %d, want 0", status.ViewerCount)
	}
	if status.Started {
		t.Fatalf("status.started = true, want false")
	}
}

func TestWebSocketReceivesInitAndAccessUnit(t *testing.T) {
	reader, writer := io.Pipe()
	server := NewServer(reader, log.New(io.Discard, "", 0))
	testServer := httptest.NewServer(server)
	defer testServer.Close()

	conn := dialWebSocket(t, testServer.URL)
	defer conn.Close(websocket.StatusNormalClosure, "")

	go func() {
		stream := packAnnexB([][]byte{
			fakeNAL(32, makeVPSPayload()),
			fakeNAL(33, []byte{0x03, 0x04}),
			fakeNAL(34, []byte{0x05, 0x06}),
			fakeVCLNAL(19, true, []byte{0x07, 0x08}),
		})
		_, _ = writer.Write(stream)
		_ = writer.Close()
	}()

	msgType, payload := readMessage(t, conn)
	if msgType != websocket.MessageText {
		t.Fatalf("first message type = %v, want text", msgType)
	}

	var init initPayload
	if err := json.Unmarshal(payload, &init); err != nil {
		t.Fatalf("unmarshal init: %v", err)
	}
	if init.Type != "init" {
		t.Fatalf("init.Type = %q, want init", init.Type)
	}
	if init.Codec == "" {
		t.Fatalf("init.Codec = empty")
	}

	msgType, payload = readMessage(t, conn)
	if msgType != websocket.MessageBinary {
		t.Fatalf("second message type = %v, want binary", msgType)
	}
	if len(payload) <= 9 {
		t.Fatalf("binary payload too short: %d", len(payload))
	}
}

func TestMultipleClientsReceiveStream(t *testing.T) {
	reader, writer := io.Pipe()
	server := NewServer(reader, log.New(io.Discard, "", 0))
	testServer := httptest.NewServer(server)
	defer testServer.Close()

	conn1 := dialWebSocket(t, testServer.URL)
	defer conn1.Close(websocket.StatusNormalClosure, "")
	conn2 := dialWebSocket(t, testServer.URL)
	defer conn2.Close(websocket.StatusNormalClosure, "")

	go func() {
		stream := packAnnexB([][]byte{
			fakeNAL(32, makeVPSPayload()),
			fakeNAL(33, []byte{0x03, 0x04}),
			fakeNAL(34, []byte{0x05, 0x06}),
			fakeVCLNAL(19, true, []byte{0x07, 0x08}),
		})
		_, _ = writer.Write(stream)
		_ = writer.Close()
	}()

	readInitAndFrame(t, conn1)
	readInitAndFrame(t, conn2)

	status := fetchStatus(t, testServer.URL)
	if status.ViewerCount != 2 {
		t.Fatalf("viewer_count = %d, want 2", status.ViewerCount)
	}
}

func TestStdinIsDrainedWithoutClients(t *testing.T) {
	reader, writer := io.Pipe()
	server := NewServer(reader, log.New(io.Discard, "", 0))
	testServer := httptest.NewServer(server)
	defer testServer.Close()

	done := make(chan struct{})
	go func() {
		stream := packAnnexB([][]byte{
			fakeNAL(32, makeVPSPayload()),
			fakeNAL(33, []byte{0x03, 0x04}),
			fakeNAL(34, []byte{0x05, 0x06}),
			fakeVCLNAL(19, true, []byte{0x07, 0x08}),
		})
		_, _ = writer.Write(stream)
		_ = writer.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("stdin write blocked without clients")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		status := fetchStatus(t, testServer.URL)
		if status.Started {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("status.started stayed false after draining stdin")
}

func fetchStatus(t *testing.T, baseURL string) statusPayload {
	t.Helper()

	response, err := http.Get(baseURL + "/status")
	if err != nil {
		t.Fatalf("GET /status error = %v", err)
	}
	defer response.Body.Close()

	var status statusPayload
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
		t.Fatalf("Decode(/status) error = %v", err)
	}

	return status
}

func dialWebSocket(t *testing.T, baseURL string) *websocket.Conn {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, _, err := websocket.Dial(ctx, strings.Replace(baseURL, "http", "ws", 1)+"/ws", nil)
	if err != nil {
		t.Fatalf("websocket dial failed: %v", err)
	}

	return conn
}

func readMessage(t *testing.T, conn *websocket.Conn) (websocket.MessageType, []byte) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	msgType, payload, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("conn.Read() error = %v", err)
	}

	return msgType, payload
}

func readInitAndFrame(t *testing.T, conn *websocket.Conn) {
	t.Helper()

	msgType, payload := readMessage(t, conn)
	if msgType != websocket.MessageText {
		t.Fatalf("first message type = %v, want text", msgType)
	}
	var init initPayload
	if err := json.Unmarshal(payload, &init); err != nil {
		t.Fatalf("unmarshal init: %v", err)
	}

	msgType, _ = readMessage(t, conn)
	if msgType != websocket.MessageBinary {
		t.Fatalf("second message type = %v, want binary", msgType)
	}
}

func makeVPSPayload() []byte {
	return []byte{
		0x01,
		0x02,
		0x03,
		0x04,
		0x1E,
		0x60,
		0x00,
		0x00,
		0x00,
		0x00,
		0x00,
		0x00,
		0x00,
		0x00,
		0x00,
		0x5D,
	}
}
