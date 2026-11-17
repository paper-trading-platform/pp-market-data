// Command ingestion replays tick datasets into Kafka. This first version only prints its
// version: the reader (internal/reader) is a library until the replay scheduler (E2.2) and the
// producer (E2.3) are wired in.
package main

import (
	"fmt"
	"os"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	_, _ = fmt.Fprintf(os.Stdout, "ingestion %s\n", version)
	os.Exit(0)
}
