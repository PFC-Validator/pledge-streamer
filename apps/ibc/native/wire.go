// Package native links a Streamer host to a separately built IBC worker.
// It deliberately imports neither the chain SDK nor the relay SDK.
package native

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
)

const (
	Server = "pledge-2-native"
	Client = "testnet-relay"
	Port   = "8875"
	Prefix = "/v1/pledge2/"
)

type Request struct {
	Height     int64
	Page, Size int
	Path       string
	Data       []byte
	Prove      bool
}

func TLS(dir string, server bool) (*tls.Config, error) {
	pem, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("missing relay CA")
	}
	// cert-manager rotates leaf certificates in the mounted volume.
	load := func() (*tls.Certificate, error) {
		c, e := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
		return &c, e
	}
	if _, err := load(); err != nil {
		return nil, err
	}
	c := &tls.Config{MinVersion: tls.VersionTLS13}
	if server {
		c.ClientAuth = tls.RequireAndVerifyClientCert
		c.ClientCAs = pool
		c.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return load() }
		c.VerifyConnection = func(s tls.ConnectionState) error {
			if len(s.VerifiedChains) == 0 {
				return errors.New("unverified worker")
			}
			return s.VerifiedChains[0][0].VerifyHostname(Client)
		}
	} else {
		c.ServerName = Server
		c.RootCAs = pool
		c.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return load() }
	}
	return c, nil
}
