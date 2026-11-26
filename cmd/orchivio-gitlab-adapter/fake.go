//go:build conformance

package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/orchivio/adapter-gitlab/internal/conformancefake"
)

// init runs only in a build with -tags conformance and ORCHIVIO_CONFORMANCE_FAKE=1:
// it points the adapter at an in-process GitLab fake and prints the
// orchivio-conformance target (-target-file) as one JSON line on stdout.
// The published binary is built without the tag and holds no fake.
func init() {
	if os.Getenv("ORCHIVIO_CONFORMANCE_FAKE") != "1" {
		return
	}
	fake := conformancefake.Start()
	_ = os.Setenv("GITLAB_URL", fake.URL)
	secret, body, headers := fake.Webhook()
	line, _ := json.Marshal(map[string]any{"addr": env("ORCHIVIO_GRPC_ADDR", defaultGRPCAddr), "kind": "codehost",
		"credential": fake.Credential(), "repo": conformancefake.Repo, "expectEvent": true,
		"webhookSecret": secret, "webhookBody": body, "webhookHeaders": headers})
	fmt.Println(string(line))
}
