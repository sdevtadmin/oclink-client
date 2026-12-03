package client_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"oclink/internal/client"
)

func TestEndpointSession(t *testing.T) {
	e := startEnv(t)
	e.sim("test", "555555555")
	l := e.link(t)
	e.waitOnline(t, l, "test", "555555555", true)
	m, err := l.Attach(context.Background(), "test", "555555555")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := client.ListenEndpoint(m, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	conn, err := net.Dial("tcp", ep.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	br := bufio.NewReader(conn)
	readMsg := func() map[string]any {
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		line, err := br.ReadString('\n')
		if err != nil {
			t.Logf("read: %v", err)
			return nil
		}
		t.Logf("<< %s", strings.TrimSpace(line))
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) != nil {
			return nil
		}
		return m
	}
	readMsg() // hello
	fmt.Fprintf(conn, "%s\n", `{"i":"b","m":"shell","a":{}}`)
	sid := ""
	for i := 0; i < 10 && sid == ""; i++ {
		mm := readMsg()
		if mm == nil {
			break
		}
		if mm["t"] == "res" {
			if r, ok := mm["r"].(map[string]any); ok {
				sid, _ = r["s"].(string)
			}
		}
	}
	if sid == "" {
		t.Fatal("no sid")
	}
	// дочитываем prompt
	for i := 0; i < 5; i++ {
		if mm := readMsg(); mm == nil {
			break
		} else if mm["t"] == "out" {
			break
		}
	}
	fmt.Fprintf(conn, "{\"i\":\"%s\",\"m\":\"in\",\"a\":{\"d\":\"ZWNobyBlcC1vawo=\"}}\n", sid)
	found := false
	for i := 0; i < 10 && !found; i++ {
		mm := readMsg()
		if mm == nil {
			break
		}
		if mm["i"] == sid && mm["t"] == "out" && strings.Contains(fmt.Sprint(mm["d"]), "ZXAtb2sK") {
			found = true
		}
	}
	if !found {
		t.Fatal("no pwd output")
	}
}
