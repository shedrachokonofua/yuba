package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

// Server implements a strictly read-only JSON-RPC 2.0 MCP server over stdio.
// Zero mutating tools are registered by design.
type Server struct {
	Cfg   *config.Config
	Store ledger.Store
	Repo  *gitx.Repo
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	enc := json.NewEncoder(w)

	for sc.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			_ = enc.Encode(rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: -32700, Message: "parse error"},
			})
			continue
		}
		resp := s.handle(ctx, req)
		if resp != nil {
			if err := enc.Encode(resp); err != nil {
				return err
			}
		}
	}
	return sc.Err()
}

func (s *Server) handle(ctx context.Context, req rpcRequest) *rpcResponse {
	switch req.Method {
	case "initialize":
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2024-11-05",
				"serverInfo":      map[string]string{"name": "yuba", "version": "0.1.0"},
				"capabilities":    map[string]any{"tools": map[string]any{}},
			},
		}
	case "notifications/initialized":
		return nil
	case "tools/list":
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": toolDefinitions()},
		}
	case "tools/call":
		var params struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return &rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: &rpcError{Code: -32602, Message: err.Error()}}
		}
		out, err := s.callTool(ctx, params.Name, params.Arguments)
		if err != nil {
			return &rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Result: map[string]any{
					"isError": true,
					"content": []map[string]string{{"type": "text", "text": err.Error()}},
				},
			}
		}
		raw, _ := json.MarshalIndent(out, "", "  ")
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"content": []map[string]string{{"type": "text", "text": string(raw)}},
			},
		}
	default:
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)},
		}
	}
}

func toolDefinitions() []map[string]any {
	return []map[string]any{
		{
			"name":        "yuba_status",
			"description": "Read-only overview of all stacks: last mainline SHA, active leases, WIP owner/age, targeted debt, and drift.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			"name":        "yuba_provenance",
			"description": "Read-only lookup of who last mutated a specific resource address in a stack.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"stack", "address"},
				"properties": map[string]any{
					"stack":   map[string]string{"type": "string"},
					"address": map[string]string{"type": "string"},
				},
			},
		},
		{
			"name":        "yuba_check_branch",
			"description": "Check whether applying a given commit SHA on a stack would revert live mainline work or collide with an active WIP lease.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"stack", "head_sha"},
				"properties": map[string]any{
					"stack":    map[string]string{"type": "string"},
					"head_sha": map[string]string{"type": "string"},
				},
			},
		},
		{
			"name":        "yuba_runs",
			"description": "List recent immutable redacted run records for a stack.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"stack"},
				"properties": map[string]any{
					"stack": map[string]string{"type": "string"},
					"limit": map[string]string{"type": "integer"},
				},
			},
		},
	}
}

func (s *Server) callTool(ctx context.Context, name string, args map[string]any) (any, error) {
	str := func(k string) string {
		if v, ok := args[k].(string); ok {
			return v
		}
		return ""
	}
	switch name {
	case "yuba_status":
		rows := make([]map[string]any, 0, len(s.Cfg.Stacks))
		for _, stName := range s.Cfg.StackNames() {
			head, _, err := s.Store.GetHead(ctx, stName)
			if errors.Is(err, ledger.ErrNotFound) {
				head = &ledger.Head{Stack: stName}
			} else if err != nil {
				return nil, err
			}
			lease, _, lerr := s.Store.GetLease(ctx, stName)
			if errors.Is(lerr, ledger.ErrNotFound) || (lease != nil && !time.Now().UTC().Before(lease.ExpiresAt)) {
				lease = nil
			}
			stCfg := s.Cfg.Stacks[stName]
			drift := false
			if stCfg.StateKey != "" && head.StateFingerprint != "" {
				sb := stCfg.StateBucket
				if sb == "" {
					sb = s.Cfg.Ledger.Bucket
				}
				if liveFP, ferr := s.Store.HeadObjectFingerprint(ctx, sb, stCfg.StateKey); ferr == nil && liveFP != "" && liveFP != head.StateFingerprint {
					drift = true
				}
			}
			rows = append(rows, map[string]any{
				"stack":             stName,
				"engine":            stCfg.Engine,
				"last_mainline_sha": head.LastMainlineSHA,
				"last_applied_sha":  head.LastAppliedSHA,
				"state_fingerprint": head.StateFingerprint,
				"out_of_band_drift": drift,
				"targeted_debt":     head.Targeted,
				"wip":               head.WIP,
				"active_lease":      lease,
				"intent":            head.Intent,
			})
		}
		return map[string]any{"repo_id": s.Cfg.RepoID, "stacks": rows}, nil

	case "yuba_provenance":
		stack := str("stack")
		addr := str("address")
		head, _, err := s.Store.GetHead(ctx, stack)
		if err != nil {
			return nil, err
		}
		prov, ok := head.Resources[addr]
		if !ok {
			return map[string]any{"found": false, "stack": stack, "address": addr}, nil
		}
		return map[string]any{"found": true, "stack": stack, "address": addr, "provenance": prov}, nil

	case "yuba_check_branch":
		stack := str("stack")
		headSHA := str("head_sha")
		head, _, err := s.Store.GetHead(ctx, stack)
		if errors.Is(err, ledger.ErrNotFound) {
			return map[string]any{"safe": true, "reason": "no ledger entries yet"}, nil
		}
		if err != nil {
			return nil, err
		}
		safe := true
		var reasons []string
		if head.LastMainlineSHA != "" && s.Repo != nil {
			ok, aerr := s.Repo.IsAncestor(ctx, head.LastMainlineSHA, headSHA)
			if aerr != nil {
				safe = false
				reasons = append(reasons, fmt.Sprintf("unable to verify ancestry of %s: %v", head.LastMainlineSHA, aerr))
			} else if !ok {
				safe = false
				reasons = append(reasons, fmt.Sprintf("HEAD %s does not contain last mainline commit %s", headSHA, head.LastMainlineSHA))
			}
		}
		if head.WIP != nil {
			safe = false
			reasons = append(reasons, fmt.Sprintf("active WIP lease held by %s/%s since %s",
				head.WIP.Holder.Host, head.WIP.Holder.Worktree, head.WIP.Since.Format("2006-01-02T15:04:05Z")))
		}
		return map[string]any{
			"safe":              safe,
			"stack":             stack,
			"head_sha":          headSHA,
			"last_mainline_sha": head.LastMainlineSHA,
			"wip":               head.WIP,
			"reasons":           reasons,
		}, nil

	case "yuba_runs":
		stack := str("stack")
		limit := 10
		if v, ok := args["limit"].(float64); ok && int(v) > 0 {
			limit = int(v)
		}
		runs, err := s.Store.ListRuns(ctx, stack, limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{"stack": stack, "runs": runs}, nil

	default:
		return nil, fmt.Errorf("unknown tool %q (yuba mcp is strictly read-only)", name)
	}
}
