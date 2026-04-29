// raftd is a single Raft node running a KV store over HTTP.
//
//	raftd -id n1 -listen :7001 \
//	      -peers n2=http://127.0.0.1:7002,n3=http://127.0.0.1:7003
//
// Spin up three of them on :7001/:7002/:7003 to get a working cluster.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/sahnia3/raft-go/internal/raft"
	"github.com/sahnia3/raft-go/internal/server"
	"github.com/sahnia3/raft-go/internal/store"
	"github.com/sahnia3/raft-go/internal/transport"
)

func main() {
	var (
		id     = flag.String("id", "", "node ID (e.g. n1)")
		listen = flag.String("listen", ":7001", "HTTP listen address")
		peers  = flag.String("peers", "", "comma-separated peer list: id=url,id=url")
	)
	flag.Parse()

	if *id == "" {
		slog.Error("missing -id")
		os.Exit(2)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	peerMap := parsePeers(*peers)
	peerIDs := make([]string, 0, len(peerMap))
	for k := range peerMap {
		peerIDs = append(peerIDs, k)
	}

	cfg := raft.DefaultConfig(*id, peerIDs)
	t := transport.NewHTTPTransport(peerMap)
	node := raft.New(cfg, t, logger)

	kv := store.New()
	api := &server.Server{Node: node, Store: kv, PeerURL: peerMap}

	mux := http.NewServeMux()
	transport.RegisterHandlers(mux, node)
	api.Routes(mux)

	httpSrv := &http.Server{
		Addr:              *listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go node.Run(ctx)
	go api.RunApplyLoop(ctx)
	go func() {
		logger.Info("listening", "addr", *listen, "id", *id)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	logger.Info("shutting down")
	cancel()
	node.Stop()
	shutCtx, cancelShut := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShut()
	_ = httpSrv.Shutdown(shutCtx)
}

func parsePeers(s string) map[string]string {
	out := make(map[string]string)
	if s == "" {
		return out
	}
	for _, kv := range strings.Split(s, ",") {
		parts := strings.SplitN(kv, "=", 2)
		if len(parts) == 2 {
			out[parts[0]] = parts[1]
		}
	}
	return out
}
