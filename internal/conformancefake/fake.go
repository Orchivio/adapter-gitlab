//go:build conformance

// Package conformancefake stands in for the GitLab REST API with exactly what
// orchivio-conformance needs: one repo with one open orchivio/ merge request,
// one valid token and, on request, one note. It is built only with
// -tags conformance.
package conformancefake

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"time"
)

const (
	Token         = "conformance-token"
	Repo          = "acme/app"
	WebhookSecret = "conformance-webhook-secret"
	projectID     = 7
	projectToken  = "conformance-project-token"
	tokenID       = 101
	noteID        = 501
	mrIID         = 1
	branch        = "orchivio/ORC-1"
)

// Fake is the running stand-in; URL is the GitLab base URL.
type Fake struct {
	*httptest.Server
	mu     sync.Mutex
	noteAt time.Time // zero until the first merge request read creates the one event
}

// Start serves the fake on a local port until Close.
func Start() *Fake {
	f := &Fake{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v4/projects/{repo}", f.project)
	mux.HandleFunc("GET /api/v4/projects/{repo}/merge_requests", f.mergeRequests)
	mux.HandleFunc("GET /api/v4/projects/{repo}/merge_requests/{iid}/notes", f.notes)
	mux.HandleFunc("POST /api/v4/projects/{id}/access_tokens", f.createToken)
	mux.HandleFunc("DELETE /api/v4/projects/{id}/access_tokens/{token}", f.revokeToken)
	f.Server = httptest.NewServer(f.auth(mux))
	return f
}

// Credential is the stored group connection for Token.
func (f *Fake) Credential() []byte {
	data, _ := json.Marshal(map[string]any{"path": "acme", "id": 3, "kind": "group", "token": Token, "botId": 99, "botUsername": "orchivio-bot"})
	return data
}

// Webhook returns a note webhook on the merge request, carrying WebhookSecret as token.
func (f *Fake) Webhook() (secret string, body []byte, headers map[string]string) {
	body, _ = json.Marshal(map[string]any{"object_kind": "note",
		"user":              map[string]any{"id": 42, "username": "human", "name": "Human"},
		"project":           map[string]string{"path_with_namespace": Repo},
		"object_attributes": map[string]any{"id": noteID, "noteable_type": "MergeRequest", "note": "conformance note"},
		"merge_request": map[string]any{"iid": mrIID, "state": "opened", "source_branch": branch,
			"source_project_id": projectID, "target_project_id": projectID, "url": f.URL + "/" + Repo + "/-/merge_requests/1"}})
	return WebhookSecret, body, map[string]string{"x-gitlab-token": WebhookSecret}
}

func (f *Fake) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("PRIVATE-TOKEN") != Token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		next.ServeHTTP(w, r)
	})
}

// eventAt is when the one note was written: at the first read, a second
// ahead, so it is newer than any cursor the adapter set before asking.
func (f *Fake) eventAt() time.Time {
	if f.noteAt.IsZero() {
		f.noteAt = time.Now().Add(time.Second)
	}
	return f.noteAt
}

func reply(w http.ResponseWriter, v any) { _ = json.NewEncoder(w).Encode(v) }

func known(w http.ResponseWriter, r *http.Request, name, want string) bool {
	if r.PathValue(name) != want {
		w.WriteHeader(http.StatusNotFound)
		return false
	}
	return true
}

func (f *Fake) project(w http.ResponseWriter, r *http.Request) {
	if known(w, r, "repo", Repo) {
		reply(w, map[string]any{"id": projectID, "path_with_namespace": Repo})
	}
}

func (f *Fake) mergeRequests(w http.ResponseWriter, r *http.Request) {
	if known(w, r, "repo", Repo) {
		reply(w, []any{map[string]any{"iid": mrIID, "source_branch": branch, "source_project_id": projectID,
			"target_project_id": projectID, "web_url": f.URL + "/" + Repo + "/-/merge_requests/1", "updated_at": f.eventAt()}})
	}
}

func (f *Fake) notes(w http.ResponseWriter, r *http.Request) {
	if known(w, r, "repo", Repo) && known(w, r, "iid", strconv.Itoa(mrIID)) {
		reply(w, []any{map[string]any{"id": noteID, "body": "conformance note", "system": false, "updated_at": f.eventAt(),
			"author": map[string]any{"id": 42, "username": "human", "name": "Human"}}})
	}
}

func (f *Fake) createToken(w http.ResponseWriter, r *http.Request) {
	if known(w, r, "id", strconv.Itoa(projectID)) {
		w.WriteHeader(http.StatusCreated)
		reply(w, map[string]any{"id": tokenID, "token": projectToken, "username": "project_7_bot"})
	}
}

func (f *Fake) revokeToken(w http.ResponseWriter, r *http.Request) {
	if known(w, r, "id", strconv.Itoa(projectID)) && known(w, r, "token", strconv.Itoa(tokenID)) {
		w.WriteHeader(http.StatusNoContent)
	}
}
