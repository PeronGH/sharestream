package sharestream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const (
	defaultClientQueue = 64
	writeTimeout       = 3 * time.Second
)

type Server struct {
	stdin  io.Reader
	logger *log.Logger

	mu             sync.RWMutex
	clients        map[uint64]*client
	nextClientID   uint64
	started        bool
	inputClosed    bool
	inputErr       error
	latestInit     *initPayload
	latestRestart  *accessUnit
	state          *hevcState
	maxClientQueue int
}

type statusPayload struct {
	HasInput    bool `json:"has_input"`
	ViewerCount int  `json:"viewer_count"`
	Started     bool `json:"started"`
}

type outboundMessage struct {
	typ  websocket.MessageType
	data []byte
}

type client struct {
	id     uint64
	conn   *websocket.Conn
	server *Server

	mu     sync.Mutex
	cond   *sync.Cond
	queue  []outboundMessage
	closed bool
	ready  bool
}

func NewServer(stdin io.Reader, logger *log.Logger) *Server {
	server := &Server{
		stdin:          stdin,
		logger:         logger,
		clients:        make(map[uint64]*client),
		state:          newHEVCState(),
		maxClientQueue: defaultClientQueue,
	}

	go server.runPump()

	return server
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/":
		s.serveIndex(w)
	case "/status":
		s.serveStatus(w)
	case "/ws":
		s.serveWebSocket(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) serveIndex(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(indexHTML)
}

func (s *Server) serveStatus(w http.ResponseWriter) {
	s.mu.RLock()
	payload := statusPayload{
		HasInput:    !s.inputClosed && s.inputErr == nil,
		ViewerCount: len(s.clients),
		Started:     s.started,
	}
	s.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(payload)
}

func (s *Server) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}

	client := s.addClient(conn)
	go client.run()

	ctx := conn.CloseRead(r.Context())
	<-ctx.Done()
	client.close()
}

func (s *Server) addClient(conn *websocket.Conn) *client {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextClientID++
	client := &client{
		id:     s.nextClientID,
		conn:   conn,
		server: s,
	}
	client.cond = sync.NewCond(&client.mu)
	s.clients[client.id] = client

	snapshot, ready := s.buildSnapshotLocked(false)
	client.queue = append(client.queue, snapshot...)
	client.ready = ready
	if s.inputClosed {
		client.queue = append(client.queue, mustJSONMessage(controlPayload{
			Type:       "eof",
			Generation: s.state.generation,
		}))
		client.closed = true
	}

	return client
}

func (s *Server) removeClient(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.clients, id)
}

func (s *Server) snapshotClients() []*client {
	s.mu.RLock()
	defer s.mu.RUnlock()

	clients := make([]*client, 0, len(s.clients))
	for _, client := range s.clients {
		clients = append(clients, client)
	}
	return clients
}

func (s *Server) runPump() {
	buffer := make([]byte, 64*1024)

	for {
		n, err := s.stdin.Read(buffer)
		if n > 0 {
			if parseErr := s.handleInput(buffer[:n]); parseErr != nil {
				s.failInput(parseErr)
				return
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				if flushErr := s.handleFlush(); flushErr != nil {
					s.failInput(flushErr)
					return
				}
			}
			s.failInput(err)
			return
		}
	}
}

func (s *Server) handleInput(chunk []byte) error {
	units, err := s.state.pushChunk(chunk)
	if err != nil {
		return err
	}

	return s.processAccessUnits(units)
}

func (s *Server) handleFlush() error {
	units, err := s.state.flush()
	if err != nil {
		return err
	}

	return s.processAccessUnits(units)
}

func (s *Server) processAccessUnits(rawUnits []accessUnit) error {
	if len(rawUnits) == 0 {
		return nil
	}

	s.mu.Lock()
	if init := s.state.currentInit(); init != nil {
		s.latestInit = init
	}

	for _, unit := range rawUnits {
		s.started = true
		if unit.key {
			restart := unit
			s.latestRestart = &restart
		}
	}
	s.mu.Unlock()

	s.broadcast(rawUnits)
	return nil
}

func (s *Server) broadcast(units []accessUnit) {
	clients := s.snapshotClients()
	for _, unit := range units {
		message := makeAccessUnitMessage(unit)
		normalSnapshot, normalReady := s.currentSnapshot(false)
		resyncSnapshot, resyncReady := s.currentSnapshot(true)
		for _, client := range clients {
			client.pushAccessUnit(message, unit.key, normalSnapshot, normalReady, resyncSnapshot, resyncReady, s.maxClientQueue)
		}
	}
}

func (s *Server) currentSnapshot(includeReset bool) ([]outboundMessage, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.buildSnapshotLocked(includeReset)
}

func (s *Server) buildSnapshotLocked(includeReset bool) ([]outboundMessage, bool) {
	messages := make([]outboundMessage, 0, 3)
	if includeReset {
		messages = append(messages, mustJSONMessage(controlPayload{
			Type:       "reset",
			Generation: s.state.generation,
		}))
	}
	if s.latestInit != nil {
		messages = append(messages, mustJSONMessage(s.latestInit))
	}
	if s.latestRestart != nil {
		messages = append(messages, makeAccessUnitMessage(*s.latestRestart))
	}
	return messages, s.latestInit != nil && s.latestRestart != nil
}

func (s *Server) failInput(err error) {
	if s.logger != nil && !errors.Is(err, io.EOF) {
		s.logger.Printf("stdin read failed: %v", err)
	}

	s.mu.Lock()
	s.inputClosed = true
	s.inputErr = err
	messageType := "eof"
	messageText := ""
	if !errors.Is(err, io.EOF) {
		messageType = "error"
		messageText = err.Error()
	}
	payload := mustJSONMessage(controlPayload{
		Type:       messageType,
		Generation: s.state.generation,
		Message:    messageText,
	})

	clients := make([]*client, 0, len(s.clients))
	for _, client := range s.clients {
		clients = append(clients, client)
	}
	s.mu.Unlock()

	for _, client := range clients {
		client.enqueueAndClose(payload)
	}
}

func makeAccessUnitMessage(unit accessUnit) outboundMessage {
	return outboundMessage{
		typ:  websocket.MessageBinary,
		data: encodeAccessUnitMessage(unit),
	}
}

func mustJSONMessage(payload any) outboundMessage {
	data, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}

	return outboundMessage{
		typ:  websocket.MessageText,
		data: data,
	}
}

func (c *client) run() {
	defer func() {
		c.conn.Close(websocket.StatusNormalClosure, "")
		c.server.removeClient(c.id)
	}()

	for {
		message, ok := c.waitMessage()
		if !ok {
			return
		}

		ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
		err := c.conn.Write(ctx, message.typ, message.data)
		cancel()
		if err != nil {
			return
		}
	}
}

func (c *client) waitMessage() (outboundMessage, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for len(c.queue) == 0 && !c.closed {
		c.cond.Wait()
	}

	if len(c.queue) == 0 && c.closed {
		return outboundMessage{}, false
	}

	message := c.queue[0]
	copy(c.queue, c.queue[1:])
	c.queue = c.queue[:len(c.queue)-1]
	return message, true
}

func (c *client) pushAccessUnit(
	message outboundMessage,
	key bool,
	normalSnapshot []outboundMessage,
	normalReady bool,
	resyncSnapshot []outboundMessage,
	resyncReady bool,
	maxQueue int,
) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return
	}

	if !c.ready {
		if !key {
			return
		}

		c.queue = append(c.queue[:0], normalSnapshot...)
		c.ready = normalReady
		c.cond.Signal()
		return
	}

	if len(c.queue) >= maxQueue {
		c.queue = append(c.queue[:0], resyncSnapshot...)
		c.ready = resyncReady
		c.cond.Signal()
		return
	}

	c.queue = append(c.queue, message)
	c.cond.Signal()
}

func (c *client) enqueueAndClose(message outboundMessage) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return
	}

	c.queue = append(c.queue, message)
	c.closed = true
	c.cond.Broadcast()
}

func (c *client) close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return
	}

	c.closed = true
	c.cond.Broadcast()
}
