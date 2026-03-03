package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"
)

type API struct {
	addr string
	reg  *SessionRegistry
	srv  *Server
	mux  *http.ServeMux
}

func NewAPI(addr string, reg *SessionRegistry, srv *Server) *API {
	a := &API{addr: addr, reg: reg, srv: srv, mux: http.NewServeMux()}
	a.mux.HandleFunc("/api/sessions", a.handleSessions)
	a.mux.HandleFunc("/api/stats", a.handleStats)
	a.mux.HandleFunc("/dashboard", a.handleDashboard)
	a.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/dashboard", http.StatusFound)
			return
		}
		http.NotFound(w, r)
	})
	return a
}

func (a *API) Start() error {
	log.Printf("HTTP API listening on %s", a.addr)
	return http.ListenAndServe(a.addr, a.mux)
}

// GET /api/sessions
func (a *API) handleSessions(w http.ResponseWriter, r *http.Request) {
	// DELETE /api/sessions?xnkid=AABBCCDD...
	if r.Method == http.MethodDelete {
		xnkidHex := r.URL.Query().Get("xnkid")
		if xnkidHex == "" {
			http.Error(w, "missing xnkid", http.StatusBadRequest)
			return
		}
		all := a.reg.All()
		for _, s := range all {
			if s.XNKIDHex() == xnkidHex {
				a.reg.Unregister(s.XNKID)
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		http.Error(w, "session not found", http.StatusNotFound)
		return
	}

	type sessionJSON struct {
		XNKID          string    `json:"xnkid"`
		TitleID        string    `json:"title_id"`
		HostClientID   uint32    `json:"host_client_id"`
		CurrentPlayers int       `json:"current_players"`
		MaxPlayers     uint8     `json:"max_players"`
		QoSLen         int       `json:"qos_len"`
		CreatedAt      time.Time `json:"created_at"`
		LastHeartbeat  time.Time `json:"last_heartbeat"`
		AgeSec         float64   `json:"age_sec"`
	}

	sessions := a.reg.All()
	out := make([]sessionJSON, 0, len(sessions))
	for _, s := range sessions {
		out = append(out, sessionJSON{
			XNKID:          s.XNKIDHex(),
			TitleID:        fmt.Sprintf("0x%08X", s.TitleID),
			HostClientID:   s.HostClientID,
			CurrentPlayers: s.CurrentPlayers(),
			MaxPlayers:     s.MaxPlayers,
			QoSLen:         len(s.QoSData),
			CreatedAt:      s.CreatedAt,
			LastHeartbeat:  s.LastHeartbeat,
			AgeSec:         time.Since(s.CreatedAt).Seconds(),
		})
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}

// GET /api/stats
func (a *API) handleStats(w http.ResponseWriter, r *http.Request) {
	active, total := a.reg.Stats()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"active_sessions":   active,
		"total_sessions":    total,
		"connected_clients": a.srv.ClientCount(),
		"total_connections": a.srv.TotalConnections(),
	})
}

// GET /dashboard
func (a *API) handleDashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, dashboardHTML)
}

const dashboardHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>xlive relay</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:monospace;background:#0f0f0f;color:#e0e0e0;padding:20px}
h1{color:#5af;margin-bottom:16px;font-size:1.4em}
h2{color:#8cf;margin:20px 0 8px;font-size:1em;text-transform:uppercase;letter-spacing:.1em}
.stats{display:flex;gap:16px;flex-wrap:wrap;margin-bottom:20px}
.stat{background:#1a1a1a;border:1px solid #333;padding:12px 20px;border-radius:4px}
.stat .val{font-size:2em;color:#5af}
.stat .lbl{font-size:.75em;color:#888;margin-top:4px}
table{width:100%;border-collapse:collapse;font-size:.85em}
th{text-align:left;padding:8px;border-bottom:2px solid #333;color:#888;font-weight:normal}
td{padding:7px 8px;border-bottom:1px solid #222}
tr:hover td{background:#1a1a1a}
.mono{font-family:monospace}
.btn{background:#c33;color:#fff;border:none;padding:4px 10px;cursor:pointer;border-radius:3px;font-size:.8em}
.btn:hover{background:#e44}
.empty{color:#555;padding:20px;text-align:center}
.tag{display:inline-block;background:#1e3a4a;color:#5af;padding:1px 6px;border-radius:3px;font-size:.8em}
</style>
</head>
<body>
<h1>xlive relay</h1>
<div class="stats" id="stats"></div>
<h2>Active Sessions</h2>
<div id="sessions"></div>
<script>
const KNOWN_TITLES = {
  '0x584109A8': 'Vigilante 8 Arcade',
  '0x584108A2': 'Bomberman Live',
  '0x5841058A': 'Geometry Wars 2',
  '0x58410900': 'Uno',
};
const fmt = {
  titleID: v => {
    const name = KNOWN_TITLES[v.toUpperCase()] || KNOWN_TITLES[v];
    return name
      ? '<span class="tag" title="'+v+'">'+name+'</span>'
      : '<span class="tag">'+v+'</span>';
  },
  age: s => s<60 ? s.toFixed(0)+'s' : (s/60).toFixed(1)+'m',
};
async function load() {
  const [stats, sessions] = await Promise.all([
    fetch('/api/stats').then(r=>r.json()),
    fetch('/api/sessions').then(r=>r.json()),
  ]);
  document.getElementById('stats').innerHTML = [
    ['active_sessions','Sessions'],
    ['connected_clients','Clients'],
    ['total_connections','Total Conn'],
    ['total_sessions','Total Sessions'],
  ].map(([k,l])=>'<div class="stat"><div class="val">'+stats[k]+'</div><div class="lbl">'+l+'</div></div>').join('');

  if (!sessions || sessions.length === 0) {
    document.getElementById('sessions').innerHTML='<div class="empty">No active sessions</div>';
    return;
  }
  let html = '<table><thead><tr><th>XNKID</th><th>Title</th><th>Players</th><th>Age</th><th>Last Beat</th><th></th></tr></thead><tbody>';
  for (const s of sessions) {
    const beat = new Date(s.last_heartbeat);
    const beatAgo = ((Date.now() - beat)/1000).toFixed(0)+'s ago';
    html += '<tr>';
    html += '<td class="mono">'+s.xnkid+'</td>';
    html += '<td>'+fmt.titleID(s.title_id)+'</td>';
    html += '<td>'+s.current_players+'/'+s.max_players+'</td>';
    html += '<td>'+fmt.age(s.age_sec)+'</td>';
    html += '<td>'+beatAgo+'</td>';
    html += '<td><button class="btn" onclick="kick(\''+s.xnkid+'\')">kick</button></td>';
    html += '</tr>';
  }
  html += '</tbody></table>';
  document.getElementById('sessions').innerHTML = html;
}
async function kick(xnkid) {
  if (!confirm('Kick session '+xnkid+'?')) return;
  await fetch('/api/sessions?xnkid='+xnkid, {method:'DELETE'});
  load();
}
load();
setInterval(load, 5000);
</script>
</body>
</html>`
