// Command tla-snapshot stages a validated, versioned import. It has no database access.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/internal/tla"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	dest := flag.String("dir", "", "local snapshot directory")
	input := flag.String("input", "", "optional directory of published JSON files for offline validation")
	flag.Parse()
	if *dest == "" || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*dest, *input); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run(dest, input string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	read := func(name string) (json.RawMessage, error) {
		var r io.ReadCloser
		if input != "" {
			f, err := os.Open(filepath.Join(input, name))
			if err != nil {
				return nil, err
			}
			r = f
		} else {
			req, err := http.NewRequestWithContext(ctx, "GET", tla.Source+name, nil)
			if err != nil {
				return nil, err
			}
			res, err := client.Do(req)
			if err != nil {
				return nil, err
			}
			if res.StatusCode != 200 {
				res.Body.Close()
				return nil, fmt.Errorf("%s HTTP %d", name, res.StatusCode)
			}
			r = res.Body
		}
		defer r.Close()
		data, err := io.ReadAll(io.LimitReader(r, tla.MaxSize+1))
		if err != nil || len(data) > tla.MaxSize || !json.Valid(data) {
			return nil, errors.New("invalid file " + name)
		}
		return data, nil
	}
	var b tla.Bundle
	var err error
	if b.ThenNow, err = read("then-now.json"); err != nil {
		return err
	}
	if b.Current, err = read("current.json"); err != nil {
		return err
	}
	if b.Earning, err = read("earning.json"); err != nil {
		return err
	}
	v, err := b.Validate()
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(b)
	if err != nil || len(encoded) > tla.MaxSize {
		return errors.New("invalid bundle")
	}
	if err := os.MkdirAll(dest, 0750); err != nil {
		return err
	}
	// Lock a stable inode: latest.json is replaced by rename.
	lock, err := os.OpenFile(filepath.Join(dest, ".import.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("cannot lock snapshot directory: %w", err)
	}
	path := filepath.Join(dest, "latest.json")
	cache := tla.Cache{Path: path}
	if last := cache.Load(); last != nil && v.AsOf < last.AsOf {
		return errors.New("refusing to roll back snapshot")
	}
	f, err := os.CreateTemp(dest, ".tla-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(encoded)
	if e := f.Close(); e != nil {
		return e
	}
	if err != nil {
		return err
	}
	history := filepath.Join(dest, v.AsOf+"-"+v.Digest+".json")
	if err := os.Link(f.Name(), history); err != nil && !os.IsExist(err) {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	fmt.Println(v.Coverage, v.Digest, v.Gaps)
	return nil
}
