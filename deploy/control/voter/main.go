//go:build ignore

// Build explicitly with build-voter.sh inside an archive of the pinned Raft module.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"time"

	"github.com/HarkeZ12/raft-kv/kv"
	"github.com/HarkeZ12/raft-kv/raft"
)

type member struct {
	Peer netip.AddrPort `json:"peer"`
	API  netip.AddrPort `json:"api"`
}
type inventory struct {
	Manager netip.Addr     `json:"manager"`
	Members map[int]member `json:"members"`
}

// Check source addresses before passing a connection to either protocol.
type restricted struct {
	net.Listener
	allow map[netip.Addr]bool
}

func (l restricted) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if l.allow[conn.RemoteAddr().(*net.TCPAddr).AddrPort().Addr().Unmap()] {
			return conn, nil
		}
		conn.Close()
	}
}
func private(ip netip.Addr) bool { return ip.Is4() && (ip.IsLoopback() || ip.IsPrivate()) }

func main() {
	file := flag.String("inventory", "", "three-member JSON inventory")
	id := flag.Int("id", 0, "local voter ID")
	data := flag.String("data", "", "persistent storage directory")
	flag.Parse()
	raw, err := os.ReadFile(*file)
	if err != nil {
		log.Fatal(err)
	}
	var cfg inventory
	if err = json.Unmarshal(raw, &cfg); err != nil {
		log.Fatal(err)
	}
	own, ok := cfg.Members[*id]
	if !ok || len(cfg.Members) != 3 || !private(cfg.Manager) || *data == "" {
		log.Fatal("invalid membership or data path")
	}
	peers, apis := map[int]string{}, map[int]string{}
	allowed := map[netip.Addr]bool{}
	used := map[netip.AddrPort]bool{}
	for n, m := range cfg.Members {
		if n < 1 || !private(m.Peer.Addr()) || m.Peer.Addr() != m.API.Addr() {
			log.Fatal("invalid voter address")
		}
		for _, a := range []netip.AddrPort{m.Peer, m.API} {
			if a.Port() == 0 || used[a] {
				log.Fatal("invalid or duplicate address")
			}
			used[a] = true
		}
		apis[n] = m.API.String()
		if n != *id {
			peers[n] = m.Peer.String()
			allowed[m.Peer.Addr()] = true
		}
	}
	peer, err := net.Listen("tcp4", own.Peer.String())
	if err != nil {
		log.Fatal(err)
	}
	api, err := net.Listen("tcp4", own.API.String())
	if err != nil {
		log.Fatal(err)
	}
	store := kv.NewStore()
	node, err := raft.NewNode(raft.Options{ID: *id, Peers: peers, Listener: restricted{peer, allowed}, Config: raft.DefaultConfig(), DataDir: *data, Apply: store.Apply})
	if err != nil {
		log.Fatal(err)
	}
	store.Attach(node)
	node.Start()
	fmt.Printf("voter %d peer %s API %s\n", *id, peer.Addr(), api.Addr())
	server := http.Server{Handler: kv.NewHandler(*id, store, node, apis), ReadTimeout: 5 * time.Second, WriteTimeout: 6 * time.Second, IdleTimeout: 15 * time.Second}
	log.Fatal(server.Serve(restricted{api, map[netip.Addr]bool{cfg.Manager: true}}))
}
