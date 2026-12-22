// Command raftnode runs a single Raft consensus node and HTTP KV API server
// backed by durable FilePersister storage.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"raft-kv-store/pkg/kv"
	"raft-kv-store/pkg/raft"
	"raft-kv-store/pkg/transport"
)

type writeRequest struct {
	Value    string `json:"value"`
	ClientID int64  `json:"client_id"`
	SeqNum   int64  `json:"seq_num"`
}

type statusResponse struct {
	ID          int    `json:"id"`
	Role        string `json:"role"`
	Term        int    `json:"term"`
	LeaderID    int    `json:"leader_id"`
	LeaderAddr  string `json:"leader_addr"`
	CommitIndex int    `json:"commit_index"`
	LastApplied int    `json:"last_applied"`
	LogLen      int    `json:"log_len"`
}

type errorResponse struct {
	Error      string `json:"error"`
	LeaderID   int    `json:"leader_id"`
	LeaderAddr string `json:"leader_addr"`
}

func parsePeers(raw string) (map[int]string, []int, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil, errors.New("empty --peers list")
	}
	peers := make(map[int]string)
	ids := make([]int, 0)
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.SplitN(item, "=", 2)
		if len(parts) != 2 {
			return nil, nil, fmt.Errorf("invalid peer entry %q (expected id=url)", item)
		}
		id, err := strconv.Atoi(strings.TrimSpace(parts[0]))
		if err != nil {
			return nil, nil, fmt.Errorf("invalid peer id in %q: %w", item, err)
		}
		url := strings.TrimRight(strings.TrimSpace(parts[1]), "/")
		if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
			url = "http://" + url
		}
		peers[id] = url
		ids = append(ids, id)
	}
	if len(peers) == 0 {
		return nil, nil, errors.New("no peers parsed from --peers")
	}
	return peers, ids, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func registerClientHandlers(mux *http.ServeMux, srv *kv.KVServer, peerURLs map[int]string) {
	leaderAddr := func(id int) string {
		if id < 0 {
			return ""
		}
		return peerURLs[id]
	}

	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		rf := srv.Raft()
		term, _ := rf.GetState()
		lid := rf.LeaderID()
		writeJSON(w, http.StatusOK, statusResponse{
			ID:          srv.ID(),
			Role:        rf.Role().String(),
			Term:        term,
			LeaderID:    lid,
			LeaderAddr:  leaderAddr(lid),
			CommitIndex: rf.CommitIndex(),
			LastApplied: rf.LastApplied(),
			LogLen:      rf.LogLen(),
		})
	})

	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		res := srv.Execute(r.Context(), kv.Command{
			Type: kv.OpGet,
			Key:  key,
		})
		switch res.Err {
		case kv.ErrOK:
			writeJSON(w, http.StatusOK, map[string]any{"key": key, "value": res.Value, "found": true})
		case kv.ErrNotFound:
			writeJSON(w, http.StatusNotFound, map[string]any{"key": key, "found": false})
		case kv.ErrWrongLeader:
			writeJSON(w, http.StatusMisdirectedRequest, errorResponse{
				Error:      "wrong_leader",
				LeaderID:   res.LeaderHint,
				LeaderAddr: leaderAddr(res.LeaderHint),
			})
		default:
			writeJSON(w, http.StatusGatewayTimeout, errorResponse{
				Error:      string(res.Err),
				LeaderID:   res.LeaderHint,
				LeaderAddr: leaderAddr(res.LeaderHint),
			})
		}
	})

	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		var req writeRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
			return
		}
		res := srv.Execute(r.Context(), kv.Command{
			Type:     kv.OpPut,
			Key:      key,
			Value:    req.Value,
			ClientID: req.ClientID,
			SeqNum:   req.SeqNum,
		})
		switch res.Err {
		case kv.ErrOK:
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "key": key, "value": req.Value})
		case kv.ErrWrongLeader:
			writeJSON(w, http.StatusMisdirectedRequest, errorResponse{
				Error:      "wrong_leader",
				LeaderID:   res.LeaderHint,
				LeaderAddr: leaderAddr(res.LeaderHint),
			})
		default:
			writeJSON(w, http.StatusGatewayTimeout, errorResponse{
				Error:      string(res.Err),
				LeaderID:   res.LeaderHint,
				LeaderAddr: leaderAddr(res.LeaderHint),
			})
		}
	})

	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		var clientID, seqNum int64
		if v := r.URL.Query().Get("client_id"); v != "" {
			clientID, _ = strconv.ParseInt(v, 10, 64)
		}
		if v := r.URL.Query().Get("seq_num"); v != "" {
			seqNum, _ = strconv.ParseInt(v, 10, 64)
		}
		if clientID == 0 && r.Body != nil && r.ContentLength > 0 {
			var req writeRequest
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err == nil {
				clientID = req.ClientID
				seqNum = req.SeqNum
			}
		}

		res := srv.Execute(r.Context(), kv.Command{
			Type:     kv.OpDelete,
			Key:      key,
			ClientID: clientID,
			SeqNum:   seqNum,
		})
		switch res.Err {
		case kv.ErrOK, kv.ErrNotFound:
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "key": key})
		case kv.ErrWrongLeader:
			writeJSON(w, http.StatusMisdirectedRequest, errorResponse{
				Error:      "wrong_leader",
				LeaderID:   res.LeaderHint,
				LeaderAddr: leaderAddr(res.LeaderHint),
			})
		default:
			writeJSON(w, http.StatusGatewayTimeout, errorResponse{
				Error:      string(res.Err),
				LeaderID:   res.LeaderHint,
				LeaderAddr: leaderAddr(res.LeaderHint),
			})
		}
	})
}

func main() {
	id := flag.Int("id", -1, "unique integer node ID (>= 0)")
	addr := flag.String("addr", "", "listen address for Raft HTTP RPCs (and client API if --client-addr is empty)")
	clientAddr := flag.String("client-addr", "", "optional separate listen address for client KV & /status HTTP API")
	peersFlag := flag.String("peers", "", "comma-separated id=url map of all cluster nodes")
	dataDir := flag.String("data-dir", "", "directory for durable Raft state persistence")
	flag.Parse()

	if *id < 0 {
		log.Fatal("--id must be >= 0")
	}
	if *addr == "" {
		log.Fatal("--addr is required")
	}
	if *dataDir == "" {
		log.Fatal("--data-dir is required")
	}

	peerURLs, peerIDs, err := parsePeers(*peersFlag)
	if err != nil {
		log.Fatalf("invalid --peers: %v", err)
	}

	persister, err := raft.NewFilePersister(*dataDir)
	if err != nil {
		log.Fatalf("init FilePersister: %v", err)
	}

	httpTr := transport.NewHTTPTransport(peerURLs)
	srv := kv.NewKVServer(raft.Config{
		ID:        *id,
		Peers:     peerIDs,
		Transport: httpTr,
		Persister: persister,
	})

	mainMux := http.NewServeMux()
	transport.RegisterRaftHandlers(mainMux, srv.Raft())

	var servers []*http.Server
	if *clientAddr == "" || *clientAddr == *addr {
		registerClientHandlers(mainMux, srv, peerURLs)
	} else {
		clientMux := http.NewServeMux()
		registerClientHandlers(clientMux, srv, peerURLs)
		cs := &http.Server{
			Addr:              *clientAddr,
			Handler:           clientMux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		servers = append(servers, cs)
	}

	rs := &http.Server{
		Addr:              *addr,
		Handler:           mainMux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	servers = append(servers, rs)

	errCh := make(chan error, len(servers))
	for _, s := range servers {
		go func(hs *http.Server) {
			log.Printf("raftnode S=%d listening on %s", *id, hs.Addr)
			if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}(s)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		log.Printf("raftnode S=%d shutting down on signal %v", *id, sig)
	case err := <-errCh:
		log.Printf("raftnode S=%d server error: %v", *id, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, s := range servers {
		_ = s.Shutdown(ctx)
	}
	srv.Close()
}
