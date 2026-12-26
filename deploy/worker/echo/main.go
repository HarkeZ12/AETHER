// Command echo is the smallest useful service for the lab: it says which replica
// answered. deploy/control/cluster.example.json runs it as echo-v1.
package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
)

func main() {
	replica := os.Getenv("AETHER_REPLICA_ID")
	http.HandleFunc("GET /readyz", func(http.ResponseWriter, *http.Request) {})
	http.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Replica-ID", replica)
		fmt.Fprintln(w, replica)
	})
	log.Fatal(http.ListenAndServe(":"+os.Getenv("PORT"), nil))
}
