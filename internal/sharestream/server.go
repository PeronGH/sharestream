package sharestream

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
)

var (
	errInputClosed = errors.New("input stream is closed")
	errStreamInUse = errors.New("stream already in use")
)

type Server struct {
	stdin  io.Reader
	logger *log.Logger

	mu       sync.Mutex
	cond     *sync.Cond
	active   *streamSession
	reserved bool
	inputErr error
	nextID   uint64
}

type streamSession struct {
	id    uint64
	conn  net.Conn
	rw    *bufio.ReadWriter
	done  chan struct{}
	close sync.Once
}

func NewServer(stdin io.Reader, logger *log.Logger) *Server {
	server := &Server{
		stdin:  stdin,
		logger: logger,
	}
	server.cond = sync.NewCond(&server.mu)

	go server.runPump()

	return server
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/":
		s.serveIndex(w, r)
	case "/status":
		s.serveStatus(w, r)
	case "/stream":
		s.serveStream(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) serveIndex(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(indexHTML)
}

func (s *Server) serveStatus(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	inUse := s.active != nil || s.reserved
	s.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(struct {
		InUse bool `json:"in_use"`
	}{
		InUse: inUse,
	})
}

func (s *Server) serveStream(w http.ResponseWriter, r *http.Request) {
	takeover := r.URL.Query().Get("takeover") == "1"
	oldSession, err := s.reserveStream(takeover)
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, errStreamInUse) {
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		s.cancelReservation()
		http.Error(w, "stream hijacking is not supported", http.StatusInternalServerError)
		return
	}

	conn, rw, err := hijacker.Hijack()
	if err != nil {
		s.cancelReservation()
		http.Error(w, "failed to hijack stream connection", http.StatusInternalServerError)
		return
	}

	session := &streamSession{
		id:   s.nextSessionID(),
		conn: conn,
		rw:   rw,
		done: make(chan struct{}),
	}

	if err := writeStreamHeaders(rw.Writer); err != nil {
		session.closeSession()
		s.cancelReservation()
		return
	}
	if err := rw.Flush(); err != nil {
		session.closeSession()
		s.cancelReservation()
		return
	}

	s.activateSession(session)

	if oldSession != nil {
		if s.logger != nil {
			s.logger.Printf("stream %d took over stream %d", session.id, oldSession.id)
		}
		oldSession.closeSession()
	}

	go func() {
		buffer := make([]byte, 1)
		_, _ = session.conn.Read(buffer)
		session.closeSession()
	}()

	<-session.done
	s.releaseSession(session)
}

func (s *Server) reserveStream(takeover bool) (*streamSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.inputErr != nil {
		return nil, errInputClosed
	}

	if (s.active != nil || s.reserved) && !takeover {
		return nil, errStreamInUse
	}

	oldSession := s.active
	s.active = nil
	s.reserved = true

	return oldSession, nil
}

func (s *Server) activateSession(session *streamSession) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.active = session
	s.reserved = false
	s.cond.Broadcast()
}

func (s *Server) cancelReservation() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.reserved = false
	s.cond.Broadcast()
}

func (s *Server) releaseSession(session *streamSession) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.active == session {
		s.active = nil
		s.cond.Broadcast()
	}
}

func (s *Server) nextSessionID() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextID++
	return s.nextID
}

func (s *Server) runPump() {
	buffer := make([]byte, 64*1024)

	for {
		if s.waitForActiveSession() == nil {
			return
		}

		count, err := s.stdin.Read(buffer)
		if count > 0 {
			s.writeToActive(buffer[:count])
		}

		if err != nil {
			s.failInput(err)
			return
		}
	}
}

func (s *Server) waitForActiveSession() *streamSession {
	s.mu.Lock()
	defer s.mu.Unlock()

	for s.active == nil && s.inputErr == nil {
		s.cond.Wait()
	}

	return s.active
}

func (s *Server) writeToActive(chunk []byte) {
	s.mu.Lock()
	session := s.active
	s.mu.Unlock()

	if session == nil {
		return
	}

	if _, err := session.rw.Write(chunk); err != nil {
		session.closeSession()
		s.releaseSession(session)
		return
	}

	if err := session.rw.Flush(); err != nil {
		session.closeSession()
		s.releaseSession(session)
	}
}

func (s *Server) failInput(err error) {
	if s.logger != nil && !errors.Is(err, io.EOF) {
		s.logger.Printf("stdin read failed: %v", err)
	}

	s.mu.Lock()
	s.inputErr = err
	session := s.active
	s.active = nil
	s.reserved = false
	s.cond.Broadcast()
	s.mu.Unlock()

	if session != nil {
		session.closeSession()
	}
}

func (s *streamSession) closeSession() {
	s.close.Do(func() {
		_ = s.conn.Close()
		close(s.done)
	})
}

func writeStreamHeaders(writer *bufio.Writer) error {
	_, err := writer.WriteString(stringsJoin(
		"HTTP/1.1 200 OK\r\n",
		"Content-Type: application/octet-stream\r\n",
		"Cache-Control: no-store\r\n",
		"Pragma: no-cache\r\n",
		"X-Content-Type-Options: nosniff\r\n",
		"Connection: close\r\n",
		"\r\n",
	))
	return err
}

func stringsJoin(parts ...string) string {
	total := 0
	for _, part := range parts {
		total += len(part)
	}

	builder := make([]byte, 0, total)
	for _, part := range parts {
		builder = append(builder, part...)
	}

	return string(builder)
}
