package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Wire protocol: all integers big-endian, matching Xbox 360 convention.
//
// Packet format:
//   u8  type
//   u16 length  (payload bytes following)
//   [payload]
//
// Client → Server:
//   HELLO       0x01  title_id(4) xnaddr(36) name(≤32, null-term)
//   REGISTER    0x03  xnkid(8) max_players(1) qos_len(2) qos_data(N)
//   UNREGISTER  0x04  (empty)
//   SEARCH      0x05  title_id(4)
//   JOIN        0x06  xnkid(8)
//   LEAVE       0x07  xnkid(8)
//   HEARTBEAT   0x08  (empty)
//
// Server → Client:
//   HELLO_ACK      0x81  client_id(4)
//   SESSION_LIST   0x85  count(2) [xnkid(8) xnaddr(36) cur(1) max(1) qos_len(2) qos(N) ...]
//   JOIN_ACK       0x86  xnkid(8) host_xnaddr(36)
//   PLAYER_JOINED  0x87  xnkid(8) peer_xnaddr(36) peer_id(4)   -- pushed to host
//   PLAYER_LEFT    0x88  xnkid(8) peer_id(4)                   -- pushed to host
//   ERROR          0x8F  code(4) msg(≤64, null-term)

const (
	msgHello      = 0x01
	msgRegister   = 0x03
	msgUnregister = 0x04
	msgSearch     = 0x05
	msgJoin       = 0x06
	msgLeave      = 0x07
	msgHeartbeat  = 0x08

	msgHelloAck     = 0x81
	msgSessionList  = 0x85
	msgJoinAck      = 0x86
	msgPlayerJoined = 0x87
	msgPlayerLeft   = 0x88
	msgError        = 0x8F

	heartbeatInterval = 30 * time.Second
	clientTimeout     = 90 * time.Second
	reapInterval      = 60 * time.Second
)

type Server struct {
	addr     string
	reg      *SessionRegistry
	verbose  bool
	listener net.Listener

	mu      sync.RWMutex
	clients map[uint32]*client

	nextID  uint32
	stopped chan struct{}

	totalConnections uint64
}

func NewServer(addr string, reg *SessionRegistry, verbose bool) *Server {
	return &Server{
		addr:    addr,
		reg:     reg,
		verbose: verbose,
		clients: make(map[uint32]*client),
		stopped: make(chan struct{}),
	}
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.addr, err)
	}
	s.listener = ln
	log.Printf("TCP listening on %s", s.addr)

	go s.reaper()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.stopped:
				return nil
			default:
				return err
			}
		}
		id := atomic.AddUint32(&s.nextID, 1)
		atomic.AddUint64(&s.totalConnections, 1)
		c := newClient(id, conn, s)
		s.mu.Lock()
		s.clients[id] = c
		s.mu.Unlock()
		go c.run()
	}
}

func (s *Server) Stop() {
	close(s.stopped)
	if s.listener != nil {
		s.listener.Close()
	}
}

func (s *Server) removeClient(id uint32) {
	s.mu.Lock()
	delete(s.clients, id)
	s.mu.Unlock()
	s.reg.UnregisterByClient(id)
	s.reg.RemovePlayer(id)
}

// pushToClient sends a packet to a specific client by ID.
// Returns false if the client is not found.
func (s *Server) pushToClient(clientID uint32, msgType uint8, payload []byte) bool {
	s.mu.RLock()
	c, ok := s.clients[clientID]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	c.send(msgType, payload)
	return true
}

func (s *Server) ClientCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.clients)
}

func (s *Server) TotalConnections() uint64 {
	return atomic.LoadUint64(&s.totalConnections)
}

func (s *Server) reaper() {
	t := time.NewTicker(reapInterval)
	defer t.Stop()
	for {
		select {
		case <-s.stopped:
			return
		case <-t.C:
			n := s.reg.Reap(clientTimeout)
			if n > 0 {
				log.Printf("reaped %d expired sessions", n)
			}
		}
	}
}

// ---- per-client handler ----

type client struct {
	id      uint32
	conn    net.Conn
	srv     *Server
	titleID uint32
	name    string
	xnaddr  [36]byte

	sendMu sync.Mutex // serialises writes to conn
}

func newClient(id uint32, conn net.Conn, srv *Server) *client {
	return &client{id: id, conn: conn, srv: srv}
}

func (c *client) logf(f string, a ...any) {
	if c.srv.verbose {
		log.Printf("[client %d %s] "+f, append([]any{c.id, c.conn.RemoteAddr()}, a...)...)
	}
}

// send writes a packet to this client, safe to call from any goroutine.
func (c *client) send(msgType uint8, payload []byte) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	return writePacket(c.conn, msgType, payload)
}

func (c *client) run() {
	defer func() {
		c.conn.Close()
		c.srv.removeClient(c.id)
		c.logf("disconnected")
	}()
	c.logf("connected")

	for {
		c.conn.SetReadDeadline(time.Now().Add(clientTimeout))
		msgType, payload, err := readPacket(c.conn)
		if err != nil {
			if err != io.EOF {
				c.logf("read error: %v", err)
			}
			return
		}

		if err := c.handle(msgType, payload); err != nil {
			c.logf("handle error: %v", err)
			c.sendError(0x80004005, err.Error())
			return
		}
	}
}

func (c *client) handle(msgType uint8, payload []byte) error {
	switch msgType {
	case msgHello:
		return c.handleHello(payload)
	case msgRegister:
		return c.handleRegister(payload)
	case msgUnregister:
		c.srv.reg.UnregisterByClient(c.id)
		c.logf("unregistered session")
		return nil
	case msgSearch:
		return c.handleSearch(payload)
	case msgJoin:
		return c.handleJoin(payload)
	case msgLeave:
		return c.handleLeave(payload)
	case msgHeartbeat:
		c.srv.reg.Heartbeat(c.id)
		return nil
	default:
		return fmt.Errorf("unknown message type 0x%02X", msgType)
	}
}

func (c *client) handleHello(p []byte) error {
	if len(p) < 4+36 {
		return fmt.Errorf("HELLO too short (%d bytes)", len(p))
	}
	c.titleID = binary.BigEndian.Uint32(p[0:4])
	copy(c.xnaddr[:], p[4:40])
	if len(p) > 40 {
		name := p[40:]
		for i, b := range name {
			if b == 0 {
				name = name[:i]
				break
			}
		}
		c.name = string(name)
	}
	if c.name == "" {
		c.name = fmt.Sprintf("Player%d", c.id)
	}
	c.logf("HELLO title=0x%08X name=%q", c.titleID, c.name)

	ack := make([]byte, 4)
	binary.BigEndian.PutUint32(ack, c.id)
	return c.send(msgHelloAck, ack)
}

func (c *client) handleRegister(p []byte) error {
	if len(p) < 8+1+2 {
		return fmt.Errorf("REGISTER too short (%d bytes)", len(p))
	}
	var xnkid [8]byte
	copy(xnkid[:], p[0:8])
	maxPlayers := p[8]
	qosLen := binary.BigEndian.Uint16(p[9:11])
	var qosData []byte
	if qosLen > 0 {
		if int(11+qosLen) > len(p) {
			return fmt.Errorf("REGISTER qos truncated")
		}
		qosData = make([]byte, qosLen)
		copy(qosData, p[11:11+qosLen])
	}

	c.srv.reg.UnregisterByClient(c.id)

	sess := &Session{
		XNKID:        xnkid,
		HostXNADDR:   c.xnaddr,
		HostClientID: c.id,
		TitleID:      c.titleID,
		MaxPlayers:   maxPlayers,
		QoSData:      qosData,
	}
	if err := c.srv.reg.Register(sess); err != nil {
		return fmt.Errorf("register: %w", err)
	}
	log.Printf("[client %d] registered session %s title=0x%08X maxPlayers=%d",
		c.id, sess.XNKIDHex(), c.titleID, maxPlayers)
	return nil
}

func (c *client) handleSearch(p []byte) error {
	if len(p) < 4 {
		return fmt.Errorf("SEARCH too short")
	}
	titleID := binary.BigEndian.Uint32(p[0:4])
	if titleID == 0 {
		titleID = c.titleID
	}
	sessions := c.srv.reg.Search(titleID)
	c.logf("SEARCH title=0x%08X found=%d", titleID, len(sessions))
	return c.sendSessionList(sessions)
}

func (c *client) handleJoin(p []byte) error {
	if len(p) < 8 {
		return fmt.Errorf("JOIN too short")
	}
	var xnkid [8]byte
	copy(xnkid[:], p[0:8])

	sess, ok := c.srv.reg.Get(xnkid)
	if !ok {
		return fmt.Errorf("session not found")
	}
	if !c.srv.reg.AddPlayer(xnkid, c.id) {
		return fmt.Errorf("session full or not found")
	}

	c.logf("JOIN session %s", sess.XNKIDHex())
	log.Printf("[client %d] joined session %s (host=%d)", c.id, sess.XNKIDHex(), sess.HostClientID)

	// Send JOIN_ACK to joining client: xnkid(8) + host_xnaddr(36)
	ack := make([]byte, 8+36)
	copy(ack[0:8], xnkid[:])
	copy(ack[8:44], sess.HostXNADDR[:])
	if err := c.send(msgJoinAck, ack); err != nil {
		return err
	}

	// Push PLAYER_JOINED to host: xnkid(8) + peer_xnaddr(36) + peer_id(4)
	notif := make([]byte, 8+36+4)
	copy(notif[0:8], xnkid[:])
	copy(notif[8:44], c.xnaddr[:])
	binary.BigEndian.PutUint32(notif[44:48], c.id)
	c.srv.pushToClient(sess.HostClientID, msgPlayerJoined, notif)

	return nil
}

func (c *client) handleLeave(p []byte) error {
	if len(p) < 8 {
		return fmt.Errorf("LEAVE too short")
	}
	var xnkid [8]byte
	copy(xnkid[:], p[0:8])

	sess, ok := c.srv.reg.Get(xnkid)
	if !ok {
		return nil // already gone, fine
	}
	c.srv.reg.RemovePlayer(c.id)
	c.logf("LEAVE session %s", sess.XNKIDHex())

	// Push PLAYER_LEFT to host: xnkid(8) + peer_id(4)
	notif := make([]byte, 8+4)
	copy(notif[0:8], xnkid[:])
	binary.BigEndian.PutUint32(notif[8:12], c.id)
	c.srv.pushToClient(sess.HostClientID, msgPlayerLeft, notif)

	return nil
}

func (c *client) sendSessionList(sessions []*Session) error {
	size := 2
	for _, s := range sessions {
		size += 8 + 36 + 1 + 1 + 2 + len(s.QoSData)
	}
	buf := make([]byte, size)
	off := 0
	binary.BigEndian.PutUint16(buf[off:], uint16(len(sessions)))
	off += 2
	for _, s := range sessions {
		copy(buf[off:], s.XNKID[:])
		off += 8
		copy(buf[off:], s.HostXNADDR[:])
		off += 36
		buf[off] = uint8(s.CurrentPlayers())
		off++
		buf[off] = s.MaxPlayers
		off++
		binary.BigEndian.PutUint16(buf[off:], uint16(len(s.QoSData)))
		off += 2
		copy(buf[off:], s.QoSData)
		off += len(s.QoSData)
	}
	return c.send(msgSessionList, buf)
}

func (c *client) sendError(code uint32, msg string) {
	if len(msg) > 63 {
		msg = msg[:63]
	}
	buf := make([]byte, 4+len(msg)+1)
	binary.BigEndian.PutUint32(buf[0:4], code)
	copy(buf[4:], msg)
	c.send(msgError, buf)
}

// ---- wire helpers ----

func readPacket(r io.Reader) (uint8, []byte, error) {
	hdr := make([]byte, 3)
	if _, err := io.ReadFull(r, hdr); err != nil {
		return 0, nil, err
	}
	msgType := hdr[0]
	length := binary.BigEndian.Uint16(hdr[1:3])
	if length == 0 {
		return msgType, nil, nil
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	return msgType, payload, nil
}

func writePacket(w io.Writer, msgType uint8, payload []byte) error {
	buf := make([]byte, 3+len(payload))
	buf[0] = msgType
	binary.BigEndian.PutUint16(buf[1:3], uint16(len(payload)))
	copy(buf[3:], payload)
	_, err := w.Write(buf)
	return err
}
