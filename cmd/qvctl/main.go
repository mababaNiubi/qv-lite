// qvctl sends a single authenticated HTTPS request. It never retries a write.
package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
)

type connection struct {
	localapi.Profile
	token string
}

func main() {
	if err := execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func call(addr string, p connection, args []string, in io.Reader, out io.Writer) error {
	action := args[0]
	payload := map[string]any{"db": p.DB, "table": p.Table}
	count := 0
	switch action {
	case "latest":
		if len(args) < 2 || len(args) > 1+localapi.MaxTags {
			return errors.New("expected 1 to 256 tags")
		}
		payload["tags"] = args[1:]
	case "write":
		if len(args) != 4 {
			return errors.New("expected tag time value")
		}
		var value any = args[3]
		if p.Kind == "float" || p.Kind == "bool" {
			value = json.RawMessage(args[3])
		}
		payload["points"] = []any{map[string]any{"tag": args[1], "time": args[2], "value": value}}
		count = 1
	case "batch":
		if len(args) != 1 {
			return errors.New("read a JSON array from stdin")
		}
		b, err := io.ReadAll(io.LimitReader(in, localapi.MaxBody+1))
		if err != nil {
			return err
		}
		var points []json.RawMessage
		if len(b) > localapi.MaxBody || json.Unmarshal(b, &points) != nil || len(points) == 0 || len(points) > localapi.MaxPoints {
			return errors.New("invalid points array or batch too large")
		}
		count = len(points)
		payload["points"] = points
		action = "write"
	default:
		return errors.New("expected write, batch or latest")
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if len(body) > localapi.MaxBody {
		return errors.New("request exceeds 1 MiB")
	}
	b, status, err := exchange(addr, p, "POST", "/api/v2/"+action, body)
	if err != nil {
		return uncertain(count, err)
	}
	var receipt struct {
		ID      string `json:"request_id"`
		Outcome string
		Written int
		Items   []json.RawMessage
	}
	if json.Unmarshal(b, &receipt) != nil || receipt.ID == "" {
		return uncertain(count, errors.New("invalid response"))
	}
	if status != 200 {
		e := fmt.Errorf("HTTP %d: %s", status, b)
		if receipt.Outcome != "rejected" || status < 400 {
			return uncertain(count, e)
		}
		return e
	}
	if count > 0 && (receipt.Outcome != "durable" || receipt.Written != count) {
		return uncertain(count, errors.New("invalid receipt"))
	}
	if count == 0 && len(receipt.Items) != len(args)-1 {
		return errors.New("incomplete latest response")
	}
	_, err = out.Write(b)
	return err
}

func uncertain(count int, err error) error {
	if count > 0 {
		return fmt.Errorf("write outcome unknown, do not retry blindly: %w", err)
	}
	return err
}

func exchange(addr string, p connection, method, path string, body []byte) ([]byte, int, error) {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(p.Certificate)) {
		return nil, 0, errors.New("invalid server certificate")
	}
	tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}
	defer tr.CloseIdleConnections()
	client := http.Client{Transport: tr, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequest(method, "https://"+addr+path, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if p.token != "" {
		req.Header.Set("Authorization", "Bearer "+p.token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
	if err != nil {
		return nil, 0, err
	}

	if len(b) > 8<<20 {
		return nil, 0, errors.New("response too large")
	}
	if resp.StatusCode != 204 {
		var id struct {
			ID string `json:"request_id"`
		}
		if json.Unmarshal(b, &id) != nil || id.ID == "" || id.ID != resp.Header.Get("X-Request-ID") {
			return nil, 0, errors.New("invalid response")
		}
	}
	return b, resp.StatusCode, nil
}
