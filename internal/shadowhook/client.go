package shadowhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
)

// Limits on what the hook forwards from the job ad.
const (
	maxMachineAttrs     = 64
	maxMachineAttrBytes = 4 << 10
)

// RequestFromJobAd builds a Request from the shadow's job ad: the job id,
// and the MachineAttr*0 attributes, StartdIpAddr and RemoteHost. Only
// literal values are read -- the shadow and schedd write these as literals
// -- and no expression is evaluated, so a job ad cannot make the hook spend
// time evaluating.
func RequestFromJobAd(ad *classad.ClassAd) (Request, error) {
	cluster, ok1 := literalInt(ad, "ClusterId")
	proc, ok2 := literalInt(ad, "ProcId")
	if !ok1 || !ok2 {
		return Request{}, errors.New("job ad has no literal ClusterId/ProcId")
	}
	req := Request{Cluster: cluster, Proc: proc}
	for _, name := range ad.GetAttributes() {
		lower := strings.ToLower(name)
		if !strings.HasPrefix(lower, "machineattr") || !strings.HasSuffix(lower, "0") {
			continue
		}
		v, ok := literalString(ad, name)
		if !ok || len(v) > maxMachineAttrBytes {
			continue
		}
		if req.EP.MachineAttrs == nil {
			req.EP.MachineAttrs = map[string]string{}
		}
		if len(req.EP.MachineAttrs) >= maxMachineAttrs {
			break
		}
		req.EP.MachineAttrs[name] = v
	}
	req.EP.StartdIPAddr, _ = literalString(ad, "StartdIpAddr")
	req.EP.RemoteHost, _ = literalString(ad, "RemoteHost")
	return req, nil
}

// literalString returns attr's value when it is a string literal.
func literalString(ad *classad.ClassAd, attr string) (string, bool) {
	e, ok := ad.Lookup(attr)
	if !ok {
		return "", false
	}
	if lit, ok := e.AST().(*ast.StringLiteral); ok {
		return lit.Value, true
	}
	return "", false
}

// literalInt returns attr's value when it is an integer literal.
func literalInt(ad *classad.ClassAd, attr string) (int64, bool) {
	e, ok := ad.Lookup(attr)
	if !ok {
		return 0, false
	}
	if lit, ok := e.AST().(*ast.IntegerLiteral); ok {
		return lit.Value, true
	}
	return 0, false
}

// Call posts req to pelican-man's hook API on the Unix socket at path.
func Call(ctx context.Context, path string, req Request) (Response, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return Response{}, err
	}
	client := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", path)
		},
		DisableKeepAlives: true,
	}}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://pelican-man"+PreparePath, bytes.NewReader(body))
	if err != nil {
		return Response{}, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(hreq)
	if err != nil {
		return Response{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out Response
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return Response{}, fmt.Errorf("unreadable response (HTTP %d): %w", resp.StatusCode, err)
	}
	return out, nil
}
