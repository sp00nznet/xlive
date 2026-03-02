package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
)

var version = "0.1.0"

func main() {
	var (
		tcpAddr  = flag.String("addr", ":36000", "TCP control listen address (host:port)")
		httpAddr = flag.String("http", ":36001", "HTTP management API address (host:port)")
		maxSess  = flag.Int("max-sessions", 1000, "Maximum concurrent sessions")
		verbose  = flag.Bool("v", false, "Verbose logging")
	)
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "xlive relay server %s\n\nUsage:\n", version)
		flag.PrintDefaults()
	}
	flag.Parse()

	log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)

	reg := NewSessionRegistry(*maxSess)
	srv := NewServer(*tcpAddr, reg, *verbose)
	api := NewAPI(*httpAddr, reg, srv)

	go func() {
		if err := api.Start(); err != nil {
			log.Printf("HTTP API stopped: %v", err)
		}
	}()

	go func() {
		if err := srv.Start(); err != nil {
			log.Printf("TCP server stopped: %v", err)
			os.Exit(1)
		}
	}()

	fmt.Printf("xlive relay %s\n", version)
	fmt.Printf("  Control  tcp://%s\n", *tcpAddr)
	fmt.Printf("  API      http://localhost%s/api\n", *httpAddr)
	fmt.Printf("  Dashboard http://localhost%s/dashboard\n", *httpAddr)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	fmt.Println("\nshutting down...")
	srv.Stop()
}
