// Command remote initializes an ACP client through either remote transport.
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"time"

	acpagent "github.com/metalagman/go-adk-acpagent/v3"
	"github.com/metalagman/go-adk-acpagent/v3/remote"
)

type bearer struct{ base http.RoundTripper }

func (b bearer) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	if token := os.Getenv("ACP_TOKEN"); token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	return b.base.RoundTrip(r)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	u, err := url.Parse(os.Getenv("ACP_URL"))
	if err != nil || u.Scheme != "https" || u.Hostname() == "" {
		return fmt.Errorf("set ACP_URL to a trusted HTTPS endpoint")
	}
	life, cancel := context.WithCancel(context.Background())
	defer cancel()
	ep := remote.Endpoint{
		URL:    u.String(),
		Client: &http.Client{Transport: bearer{base: http.DefaultTransport}},
	}
	var dial acpagent.DialFunc = ep.DialWebSocket
	switch os.Getenv("ACP_TRANSPORT") {
	case "http":
		dial = ep.DialHTTP
	case "", "ws":
	default:
		return fmt.Errorf("set ACP_TRANSPORT to ws or http")
	}
	setup, stop := context.WithTimeout(life, 15*time.Second)
	defer stop()
	stream, err := dial(setup)
	if err != nil {
		return err
	}
	client, err := acpagent.NewClient(life, stream, acpagent.ClientConfig{})
	if err != nil {
		_ = stream.Close()
		return err
	}
	defer func() { _ = client.Close() }()
	stopClose := context.AfterFunc(setup, func() { _ = client.Close() })
	defer stopClose()
	hello, err := client.Initialize(setup)
	if err != nil {
		return err
	}
	fmt.Println("ACP protocol version", hello.ProtocolVersion)
	return nil
}
