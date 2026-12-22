// Command kvctl is a CLI client for the Raft-backed HTTP KV cluster supporting
// put, get, delete, and status with automatic leader redirect following.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"text/tabwriter"
	"time"
)

type statusResp struct {
	ID          int    `json:"id"`
	Role        string `json:"role"`
	Term        int    `json:"term"`
	LeaderID    int    `json:"leader_id"`
	LeaderAddr  string `json:"leader_addr"`
	CommitIndex int    `json:"commit_index"`
	LastApplied int    `json:"last_applied"`
	LogLen      int    `json:"log_len"`
}

type getResp struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	Found bool   `json:"found"`
}

type errResp struct {
	Error      string `json:"error"`
	LeaderID   int    `json:"leader_id"`
	LeaderAddr string `json:"leader_addr"`
}

type writeBody struct {
	Value    string `json:"value,omitempty"`
	ClientID int64  `json:"client_id"`
	SeqNum   int64  `json:"seq_num"`
}

func parsePeerURLs(raw string) []string {
	out := make([]string, 0)
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if parts := strings.SplitN(item, "=", 2); len(parts) == 2 {
			item = strings.TrimSpace(parts[1])
		}
		if !strings.HasPrefix(item, "http://") && !strings.HasPrefix(item, "https://") {
			item = "http://" + item
		}
		out = append(out, strings.TrimRight(item, "/"))
	}
	return out
}

func randClientID() int64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		if id := int64(binary.LittleEndian.Uint64(b[:]) & 0x7fffffffffffffff); id != 0 {
			return id
		}
	}
	return time.Now().UnixNano()
}

func doWithRedirect(ctx context.Context, client *http.Client, peers []string, method, key string, body *writeBody) (int, []byte, string, error) {
	if len(peers) == 0 {
		return 0, nil, "", fmt.Errorf("no peers configured")
	}

	var rawBody []byte
	if body != nil {
		rawBody, _ = json.Marshal(body)
	}

	idx := 0
	target := peers[0]
	for {
		if err := ctx.Err(); err != nil {
			return 0, nil, "", err
		}

		endpoint := target + "/kv/" + url.PathEscape(key)
		if method == http.MethodDelete && body != nil {
			endpoint += fmt.Sprintf("?client_id=%d&seq_num=%d", body.ClientID, body.SeqNum)
		}

		var reader io.Reader
		if method == http.MethodPut && len(rawBody) > 0 {
			reader = bytes.NewReader(rawBody)
		}
		req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
		if err != nil {
			return 0, nil, "", err
		}
		if method == http.MethodPut {
			req.Header.Set("Content-Type", "application/json")
		}

		resp, err := client.Do(req)
		if err != nil {
			idx = (idx + 1) % len(peers)
			target = peers[idx]
			select {
			case <-ctx.Done():
				return 0, nil, "", ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()

		if resp.StatusCode == http.StatusMisdirectedRequest {
			var er errResp
			if json.Unmarshal(respBytes, &er) == nil && er.LeaderAddr != "" && er.LeaderAddr != target {
				target = strings.TrimRight(er.LeaderAddr, "/")
				continue
			}
			idx = (idx + 1) % len(peers)
			target = peers[idx]
			select {
			case <-ctx.Done():
				return 0, nil, "", ctx.Err()
			case <-time.After(80 * time.Millisecond):
			}
			continue
		}
		if resp.StatusCode == http.StatusGatewayTimeout {
			idx = (idx + 1) % len(peers)
			target = peers[idx]
			select {
			case <-ctx.Done():
				return 0, nil, "", ctx.Err()
			case <-time.After(80 * time.Millisecond):
			}
			continue
		}
		return resp.StatusCode, respBytes, target, nil
	}
}

func runStatus(ctx context.Context, client *http.Client, peers []string) error {
	type row struct {
		addr string
		st   statusResp
		err  error
	}
	results := make([]row, len(peers))
	var wg sync.WaitGroup
	for i, p := range peers {
		wg.Add(1)
		go func(idx int, addr string) {
			defer wg.Done()
			reqCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, addr+"/status", nil)
			if err != nil {
				results[idx] = row{addr: addr, err: err}
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				results[idx] = row{addr: addr, err: err}
				return
			}
			defer resp.Body.Close()
			var st statusResp
			if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
				results[idx] = row{addr: addr, err: err}
				return
			}
			results[idx] = row{addr: addr, st: st}
		}(i, p)
	}
	wg.Wait()

	sort.Slice(results, func(i, j int) bool {
		if results[i].err != nil && results[j].err == nil {
			return false
		}
		if results[i].err == nil && results[j].err != nil {
			return true
		}
		return results[i].st.ID < results[j].st.ID
	})

	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tLOG_LEN\tADDR")
	for _, r := range results {
		if r.err != nil {
			fmt.Fprintf(tw, "?\tUNREACHABLE\t-\t-\t-\t-\t-\t%s\n", r.addr)
			continue
		}
		fmt.Fprintf(tw, "%d\t%s\t%d\t%d\t%d\t%d\t%d\t%s\n",
			r.st.ID, r.st.Role, r.st.Term, r.st.LeaderID,
			r.st.CommitIndex, r.st.LastApplied, r.st.LogLen, r.addr)
	}
	return tw.Flush()
}

func main() {
	peersFlag := flag.String("peers", "", "comma-separated node URLs (or id=url entries)")
	timeout := flag.Duration("timeout", 8*time.Second, "overall request timeout")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: kvctl --peers <url1,url2,...> <put|get|delete|status> [args...]")
		os.Exit(2)
	}
	peers := parsePeerURLs(*peersFlag)
	if len(peers) == 0 {
		fmt.Fprintln(os.Stderr, "error: --peers is required")
		os.Exit(2)
	}

	client := &http.Client{Timeout: 3 * time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	cmd := args[0]
	switch cmd {
	case "status":
		if err := runStatus(ctx, client, peers); err != nil {
			fmt.Fprintf(os.Stderr, "status error: %v\n", err)
			os.Exit(1)
		}
	case "get":
		if len(args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: kvctl --peers ... get <key>")
			os.Exit(2)
		}
		code, body, servedBy, err := doWithRedirect(ctx, client, peers, http.MethodGet, args[1], nil)
		if err != nil {
			fmt.Fprintf(os.Stderr, "get failed: %v\n", err)
			os.Exit(1)
		}
		if code == http.StatusNotFound {
			fmt.Fprintf(os.Stderr, "NOT_FOUND (served by %s)\n", servedBy)
			os.Exit(1)
		}
		if code != http.StatusOK {
			fmt.Fprintf(os.Stderr, "get failed (%d): %s\n", code, string(body))
			os.Exit(1)
		}
		var gr getResp
		if err := json.Unmarshal(body, &gr); err != nil {
			fmt.Fprintf(os.Stderr, "decode error: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(gr.Value)
	case "put":
		if len(args) != 3 {
			fmt.Fprintln(os.Stderr, "usage: kvctl --peers ... put <key> <value>")
			os.Exit(2)
		}
		wb := &writeBody{
			Value:    args[2],
			ClientID: randClientID(),
			SeqNum:   1,
		}
		code, body, servedBy, err := doWithRedirect(ctx, client, peers, http.MethodPut, args[1], wb)
		if err != nil {
			fmt.Fprintf(os.Stderr, "put failed: %v\n", err)
			os.Exit(1)
		}
		if code != http.StatusOK {
			fmt.Fprintf(os.Stderr, "put failed (%d): %s\n", code, string(body))
			os.Exit(1)
		}
		fmt.Printf("OK (served by %s)\n", servedBy)
	case "delete":
		if len(args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: kvctl --peers ... delete <key>")
			os.Exit(2)
		}
		wb := &writeBody{
			ClientID: randClientID(),
			SeqNum:   1,
		}
		code, body, servedBy, err := doWithRedirect(ctx, client, peers, http.MethodDelete, args[1], wb)
		if err != nil {
			fmt.Fprintf(os.Stderr, "delete failed: %v\n", err)
			os.Exit(1)
		}
		if code != http.StatusOK {
			fmt.Fprintf(os.Stderr, "delete failed (%d): %s\n", code, string(body))
			os.Exit(1)
		}
		fmt.Printf("OK (served by %s)\n", servedBy)
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q (expected put|get|delete|status)\n", cmd)
		os.Exit(2)
	}
}
