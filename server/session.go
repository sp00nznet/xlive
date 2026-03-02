package main

import (
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

// Session represents a registered multiplayer session.
type Session struct {
	XNKID        [8]byte
	HostXNADDR   [36]byte
	HostClientID uint32
	TitleID      uint32
	MaxPlayers   uint8
	QoSData      []byte

	// Mutable — guarded by registry mu
	PlayerIDs     []uint32
	CreatedAt     time.Time
	LastHeartbeat time.Time
}

func (s *Session) XNKIDHex() string { return hex.EncodeToString(s.XNKID[:]) }
func (s *Session) CurrentPlayers() int { return len(s.PlayerIDs) }

// SessionRegistry is a thread-safe store of active sessions.
type SessionRegistry struct {
	mu       sync.RWMutex
	sessions map[[8]byte]*Session
	max      int
	// stats
	totalCreated uint64
}

func NewSessionRegistry(max int) *SessionRegistry {
	return &SessionRegistry{
		sessions: make(map[[8]byte]*Session),
		max:      max,
	}
}

func (r *SessionRegistry) Register(s *Session) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.sessions) >= r.max {
		return fmt.Errorf("session limit (%d) reached", r.max)
	}
	s.CreatedAt = time.Now()
	s.LastHeartbeat = time.Now()
	r.sessions[s.XNKID] = s
	r.totalCreated++
	return nil
}

func (r *SessionRegistry) Unregister(xnkid [8]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.sessions, xnkid)
}

// UnregisterByClient removes all sessions owned by the given client.
func (r *SessionRegistry) UnregisterByClient(clientID uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for k, s := range r.sessions {
		if s.HostClientID == clientID {
			delete(r.sessions, k)
		}
	}
}

// AddPlayer adds a player to a session. Returns false if session not found or full.
func (r *SessionRegistry) AddPlayer(xnkid [8]byte, clientID uint32) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.sessions[xnkid]
	if !ok {
		return false
	}
	if len(s.PlayerIDs) >= int(s.MaxPlayers) {
		return false
	}
	s.PlayerIDs = append(s.PlayerIDs, clientID)
	return true
}

// RemovePlayer removes a player from all sessions they are in.
func (r *SessionRegistry) RemovePlayer(clientID uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.sessions {
		for i, id := range s.PlayerIDs {
			if id == clientID {
				s.PlayerIDs = append(s.PlayerIDs[:i], s.PlayerIDs[i+1:]...)
				break
			}
		}
	}
}

// Search returns sessions for a given title.
func (r *SessionRegistry) Search(titleID uint32) []*Session {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*Session
	for _, s := range r.sessions {
		if s.TitleID == titleID {
			out = append(out, s)
		}
	}
	return out
}

// Get returns a single session by XNKID.
func (r *SessionRegistry) Get(xnkid [8]byte) (*Session, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.sessions[xnkid]
	return s, ok
}

// All returns a snapshot of all sessions.
func (r *SessionRegistry) All() []*Session {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*Session, 0, len(r.sessions))
	for _, s := range r.sessions {
		out = append(out, s)
	}
	return out
}

// Stats returns aggregate counters.
func (r *SessionRegistry) Stats() (active int, total uint64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.sessions), r.totalCreated
}

// Heartbeat updates the last-seen time for a session owned by client.
func (r *SessionRegistry) Heartbeat(clientID uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.sessions {
		if s.HostClientID == clientID {
			s.LastHeartbeat = time.Now()
		}
	}
}

// Reap removes sessions that haven't had a heartbeat in the given duration.
func (r *SessionRegistry) Reap(timeout time.Duration) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	removed := 0
	for k, s := range r.sessions {
		if now.Sub(s.LastHeartbeat) > timeout {
			delete(r.sessions, k)
			removed++
		}
	}
	return removed
}
