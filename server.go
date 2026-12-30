package coordination

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

const protocolVersion = "2025-06-18"

type Server struct {
	Service *Service
	Auth    Authenticator
	Name    string
	Version string
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func (sv *Server) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	enc := json.NewEncoder(out)
	client, arrived := "", false
	defer func() {
		if !arrived {
			return
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if who, err := sv.Auth.Identify(ctx, map[string]string{"client": client}); err == nil {
			_ = sv.Service.Leave(ctx, who)
		}
	}()
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			if err := enc.Encode(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error"}}); err != nil {
				return err
			}
			continue
		}
		if len(req.ID) == 0 {
			continue
		}
		resp := rpcResponse{JSONRPC: "2.0", ID: req.ID}
		switch req.Method {
		case "initialize":
			var p struct {
				ClientInfo struct {
					Name string `json:"name"`
				} `json:"clientInfo"`
			}
			_ = json.Unmarshal(req.Params, &p)
			client, arrived = p.ClientInfo.Name, true
			resp.Result = map[string]any{
				"protocolVersion": protocolVersion,
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": sv.Name, "version": sv.Version},
				"instructions":    sv.arrive(ctx, client),
			}
		case "ping":
			resp.Result = map[string]any{}
		case "tools/list":
			resp.Result = map[string]any{"tools": sv.Service.Tools()}
		case "tools/call":
			resp.Result = sv.call(ctx, req.Params, client)
		default:
			resp.Error = &rpcError{Code: -32601, Message: "method not found: " + req.Method}
		}
		if err := enc.Encode(resp); err != nil {
			return err
		}
	}
	return sc.Err()
}

func (sv *Server) arrive(ctx context.Context, client string) string {
	who, err := sv.Auth.Identify(ctx, map[string]string{"client": client})
	if err == nil {
		err = sv.Service.Arrive(ctx, who)
	}
	if err != nil {
		return "Messaging other agent sessions is not working on this connection: " + err.Error()
	}
	return sv.Service.instructions()
}

func (sv *Server) call(ctx context.Context, params json.RawMessage, client string) map[string]any {
	fail := func(err error) map[string]any {
		return map[string]any{"isError": true, "content": []map[string]any{{"type": "text", "text": err.Error()}}}
	}
	var p struct {
		Name      string         `json:"name"`
		Arguments map[string]any `json:"arguments"`
	}
	if err := json.Unmarshal(params, &p); err != nil {
		return fail(fmt.Errorf("%w: %v", ErrBadInput, err))
	}
	who, err := sv.Auth.Identify(ctx, map[string]string{"client": client})
	if err != nil {
		return fail(err)
	}
	res, err := sv.Service.Call(ctx, who, p.Name, p.Arguments)
	if err != nil {
		return fail(err)
	}
	text, err := json.Marshal(res)
	if err != nil {
		return fail(err)
	}
	return map[string]any{"content": []map[string]any{{"type": "text", "text": string(text)}}}
}

type HTTPUplink struct {
	URL    string
	Token  string
	Client *http.Client
}

func (u HTTPUplink) Publish(ctx context.Context, events []Event) error {
	body, err := json.Marshal(map[string]any{"events": events})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+u.Token)
	c := u.Client
	if c == nil {
		c = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("uplink returned status %d", resp.StatusCode)
	}
	return nil
}
