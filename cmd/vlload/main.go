/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

// Command vlload is the Virtual Ledger's distributed load generator.
//
//	vlload run    -gateways host:port[,host:port] -msp-id Org1MSP -cert c.pem -key k.pem \
//	              -tls-ca ca.pem -clients 64 -hot 2 -duration 60s -worker host-a -out a.json
//	vlload merge  a.json b.json ... > summary.json
//	vlload verify -gateways peer0.org1:7051=host1:7051,peer0.org2:9051=host2:9051 ... a.json b.json
//
// Run one `run` per load host with the same -prefix, -hot and -start-at, and a
// distinct -worker and -seed; then merge their results and verify the peers.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/internal/vlload"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "run":
		err = runCmd(os.Args[2:])
	case "merge":
		err = mergeCmd(os.Args[2:])
	case "verify":
		err = verifyCmd(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "vlload:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: vlload run|merge|verify [flags] (vlload <command> -h for flags)")
	os.Exit(2)
}

// connection flags shared by run and verify
type connFlags struct {
	gateways, mspID, cert, key, tlsCA, tlsCert, tlsKey, serverName, channel, chaincode string
}

func (c *connFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&c.gateways, "gateways", "", "gateway endpoints, comma-separated host:port (verify: name=host:port)")
	fs.StringVar(&c.mspID, "msp-id", "", "client MSP ID")
	fs.StringVar(&c.cert, "cert", "", "client signing certificate (PEM)")
	fs.StringVar(&c.key, "key", "", "client signing key (PEM)")
	fs.StringVar(&c.tlsCA, "tls-ca", "", "TLS root CA of the peers (PEM); empty means no TLS")
	fs.StringVar(&c.tlsCert, "tls-cert", "", "client TLS certificate, for mutual TLS")
	fs.StringVar(&c.tlsKey, "tls-key", "", "client TLS key, for mutual TLS")
	fs.StringVar(&c.serverName, "server-name", "", "TLS server name override")
	fs.StringVar(&c.channel, "channel", "mychannel", "channel")
	fs.StringVar(&c.chaincode, "chaincode", "bank", "the bank chaincode's name")
}

func (c *connFlags) dial(endpoint string) (*grpc.ClientConn, error) {
	creds := insecure.NewCredentials()
	if c.tlsCA != "" {
		pemCA, err := os.ReadFile(c.tlsCA)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemCA) {
			return nil, fmt.Errorf("%s holds no certificate", c.tlsCA)
		}
		conf := &tls.Config{RootCAs: pool, ServerName: c.serverName, MinVersion: tls.VersionTLS12}
		if c.tlsCert != "" {
			pair, err := tls.LoadX509KeyPair(c.tlsCert, c.tlsKey)
			if err != nil {
				return nil, err
			}
			conf.Certificates = []tls.Certificate{pair}
		}
		creds = credentials.NewTLS(conf)
	}
	return grpc.NewClient(endpoint, grpc.WithTransportCredentials(creds))
}

func (c *connFlags) client(endpoint string) (*vlload.Client, error) {
	id, err := vlload.LoadIdentity(c.mspID, c.cert, c.key)
	if err != nil {
		return nil, err
	}
	conn, err := c.dial(endpoint)
	if err != nil {
		return nil, err
	}
	return &vlload.Client{GW: gateway.NewGatewayClient(conn), Endorser: peer.NewEndorserClient(conn), ID: id, Channel: c.channel, Chaincode: c.chaincode}, nil
}

func runCmd(argv []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	var conn connFlags
	conn.register(fs)
	var cfg vlload.Config
	var startAt, out string
	fs.StringVar(&cfg.Worker, "worker", hostname(), "this worker's name, distinct per load host")
	fs.IntVar(&cfg.Clients, "clients", 64, "concurrent clients")
	fs.Float64Var(&cfg.Rate, "rate", 0, "open loop: transfers started per second; 0 = closed loop")
	fs.IntVar(&cfg.Hot, "hot", 2, "hot accounts shared by all workers")
	fs.StringVar(&cfg.Prefix, "prefix", "", "account name prefix, the same on every worker and fresh per run")
	fs.DurationVar(&cfg.Duration, "duration", time.Minute, "measured window")
	fs.IntVar(&cfg.MaxAttempts, "max-attempts", vlload.DefaultMaxAttempts, "attempts per transfer before giving up")
	fs.Uint64Var(&cfg.Seed, "seed", uint64(time.Now().UnixNano()), "random seed; distinct per worker")
	fs.StringVar(&startAt, "start-at", "", "RFC 3339 time at which every worker starts")
	fs.StringVar(&out, "out", "", "result file (JSON); default stdout")
	_ = fs.Parse(argv)
	if cfg.Prefix == "" {
		return fmt.Errorf("-prefix is required: every run needs fresh accounts")
	}
	if startAt != "" {
		t, err := time.Parse(time.RFC3339, startAt)
		if err != nil {
			return fmt.Errorf("-start-at: %w", err)
		}
		cfg.StartAt = t
	}
	var clients []*vlload.Client
	for _, ep := range split(conn.gateways) {
		c, err := conn.client(ep)
		if err != nil {
			return fmt.Errorf("gateway %s: %w", ep, err)
		}
		clients = append(clients, c)
	}
	res, err := vlload.Run(context.Background(), cfg, clients)
	if err != nil {
		return err
	}
	return write(out, res)
}

func mergeCmd(argv []string) error {
	fs := flag.NewFlagSet("merge", flag.ExitOnError)
	_ = fs.Parse(argv)
	results, err := readResults(fs.Args())
	if err != nil {
		return err
	}
	s, err := vlload.Merge(results...)
	if err != nil {
		return err
	}
	return write("", s)
}

func verifyCmd(argv []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	var conn connFlags
	conn.register(fs)
	_ = fs.Parse(argv)
	results, err := readResults(fs.Args())
	if err != nil {
		return err
	}
	peers := map[string]*vlload.Client{}
	for _, entry := range split(conn.gateways) {
		name, ep, ok := strings.Cut(entry, "=")
		if !ok {
			name, ep = entry, entry
		}
		c, err := conn.client(ep)
		if err != nil {
			return fmt.Errorf("gateway %s: %w", ep, err)
		}
		peers[name] = c
	}
	rep, err := vlload.Verify(context.Background(), results, peers)
	if err != nil {
		return err
	}
	if err := write("", rep); err != nil {
		return err
	}
	if !rep.OK {
		return fmt.Errorf("verification failed")
	}
	return nil
}

func readResults(files []string) ([]*vlload.Result, error) {
	if len(files) == 0 {
		return nil, fmt.Errorf("no result files given")
	}
	var results []*vlload.Result
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		r := &vlload.Result{}
		if err := json.Unmarshal(b, r); err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		results = append(results, r)
	}
	return results, nil
}

func write(file string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if file == "" {
		_, err = fmt.Println(string(b))
		return err
	}
	return os.WriteFile(file, append(b, '\n'), 0o644)
}

func split(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "worker"
	}
	return h
}
