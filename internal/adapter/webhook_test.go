package adapter

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const webhookSecret = "webhook-secret-123"

// noteHook is a GitLab note event on MR 7 of g/p; the arguments override
// the note author, system flag, source project, branch and project path.
func noteHook(authorID int, system bool, sourceProject int, branch, project string) []byte {
	return fmt.Appendf(nil, `{"object_kind":"note","user":{"id":%d,"username":"dev","name":"Dev One"},
		"project":{"id":42,"path_with_namespace":%q},
		"object_attributes":{"id":104,"noteable_type":"MergeRequest","note":"@orchivio-bot bitte X","system":%v},
		"merge_request":{"iid":7,"state":"opened","source_branch":%q,"source_project_id":%d,"target_project_id":42,"url":"https://gitlab.example.test/g/p/-/merge_requests/7"}}`,
		authorID, project, system, branch, sourceProject)
}

func validHook() []byte { return noteHook(6, false, 42, "orchivio/abc-1-fix", "g/p") }

func hookRequest(t *testing.T, secret string, headers map[string]string, body []byte) *pb.HandleWebhookRequest {
	return &pb.HandleWebhookRequest{Credential: groupCredential(t, "g", fakeToken), Secret: secret, Headers: headers, Body: body}
}

func TestGitLabWebhookToken(t *testing.T) {
	s := newServer(t, "https://gitlab.example.test")

	resp, err := s.HandleWebhook(t.Context(), hookRequest(t, webhookSecret, map[string]string{"x-gitlab-token": webhookSecret}, validHook()))
	if err != nil || len(resp.GetEvents()) != 1 || resp.GetEvents()[0].GetExternalId() != "note:104" || resp.GetExternalId() != "group:9" {
		t.Fatalf("valid token = %v, %v", resp, err)
	}
	for name, r := range map[string]*pb.HandleWebhookRequest{
		"wrong token":  hookRequest(t, webhookSecret, map[string]string{"x-gitlab-token": webhookSecret + "x"}, validHook()),
		"no header":    hookRequest(t, webhookSecret, nil, validHook()),
		"empty secret": hookRequest(t, "", map[string]string{"x-gitlab-token": ""}, validHook()),
	} {
		_, err := s.HandleWebhook(t.Context(), r)
		if status.Code(err) != codes.Unauthenticated || strings.Contains(err.Error(), webhookSecret) {
			t.Errorf("%s: %v; want Unauthenticated without secret", name, err)
		}
	}
}

func TestGitLabWebhookSkipsSystemOwnAndFork(t *testing.T) {
	s := newServer(t, "https://gitlab.example.test")
	headers := map[string]string{"x-gitlab-token": webhookSecret}
	issueNote := strings.Replace(string(validHook()), `"MergeRequest"`, `"Issue"`, 1)
	closedMR := strings.Replace(string(validHook()), `"opened"`, `"merged"`, 1)

	for name, body := range map[string][]byte{
		"system note":       noteHook(6, true, 42, "orchivio/abc-1-fix", "g/p"),
		"own note":          noteHook(5, false, 42, "orchivio/abc-1-fix", "g/p"),
		"fork":              noteHook(6, false, 99, "orchivio/abc-1-fix", "g/p"),
		"foreign branch":    noteHook(6, false, 42, "feature/x", "g/p"),
		"other group":       noteHook(6, false, 42, "orchivio/abc-1-fix", "other/p"),
		"issue note":        []byte(issueNote),
		"merged MR":         []byte(closedMR),
		"pipeline, no note": []byte(`{"object_kind":"pipeline"}`),
	} {
		resp, err := s.HandleWebhook(t.Context(), hookRequest(t, webhookSecret, headers, body))
		if err != nil || len(resp.GetEvents()) != 0 || resp.GetExternalId() != "group:9" {
			t.Errorf("%s = %v, %v; want no events", name, resp, err)
		}
	}
}

func TestGitLabWebhookSameExternalIDAsPoll(t *testing.T) {
	f := newPollFake(t, "["+ourMR+"]", map[string]string{"7": humanNote(104, "@orchivio-bot bitte X", recent)})
	s := newServer(t, f.URL)
	polled := streamCycles(t, s, []string{"g/p"}, 1)
	if len(polled) != 1 {
		t.Fatalf("polled = %v", polled)
	}

	resp, err := s.HandleWebhook(t.Context(), hookRequest(t, webhookSecret, map[string]string{"x-gitlab-token": webhookSecret}, validHook()))

	if err != nil || len(resp.GetEvents()) != 1 || !proto.Equal(resp.GetEvents()[0], polled[0]) {
		t.Fatalf("webhook = %v, %v; want %v", resp, err, polled[0])
	}
}

func TestPollIntervalOverride(t *testing.T) {
	f := newPollFake(t, "[]", nil)
	s := newServer(t, f.URL)
	waits := make(chan time.Duration, 1)
	s.after = func(d time.Duration) <-chan time.Time {
		waits <- d
		return make(chan time.Time)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() {
		done <- s.StreamEvents(&pb.StreamCodeHostEventsRequest{Repos: []string{"g/p"}, Credentials: []*pb.Credential{groupCredential(t, "g", fakeToken)},
			PollIntervalSeconds: 300}, &fakeStream{ctx: ctx})
	}()
	got := <-waits
	cancel()

	if err := <-done; err != nil || got != 300*time.Second {
		t.Fatalf("StreamEvents = %v, wait %v; want 5m", err, got)
	}
}

func TestGitLabWebhookSkipsOtherConnectionsBot(t *testing.T) {
	s := newServer(t, "https://gitlab.example.test")
	group := groupCredential(t, "g", fakeToken)
	project := credentialOf(t, credential{Path: "g/p", ID: 42, Kind: "project", Token: "glpat-other", BotID: 8, BotUsername: "project-bot"})
	req := &pb.HandleWebhookRequest{Credential: group, Credentials: []*pb.Credential{group, project}, Secret: webhookSecret,
		Headers: map[string]string{"x-gitlab-token": webhookSecret}, Body: noteHook(8, false, 42, "orchivio/abc-1-fix", "g/p")}

	resp, err := s.HandleWebhook(t.Context(), req)

	if err != nil || len(resp.GetEvents()) != 0 {
		t.Fatalf("note by the project connection's bot = %v, %v; want no events", resp, err)
	}
}

func TestGitLabWebhookInvalidJSONIsInvalidArgument(t *testing.T) {
	s := newServer(t, "https://gitlab.example.test")

	_, err := s.HandleWebhook(t.Context(), hookRequest(t, webhookSecret, map[string]string{"x-gitlab-token": webhookSecret}, []byte("{")))

	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("HandleWebhook = %v; want InvalidArgument", err)
	}
}

func TestGitLabWebhookMentionUsesCoveringConnectionsBot(t *testing.T) {
	s := newServer(t, "https://gitlab.example.test")
	group := groupCredential(t, "g", fakeToken)
	project := credentialOf(t, credential{Path: "g/p", ID: 42, Kind: "project", Token: "glpat-other", BotID: 8, BotUsername: "project-bot"})
	body := strings.Replace(string(validHook()), "@orchivio-bot", "@project-bot", 1)
	req := &pb.HandleWebhookRequest{Credential: group, Credentials: []*pb.Credential{group, project}, Secret: webhookSecret,
		Headers: map[string]string{"x-gitlab-token": webhookSecret}, Body: []byte(body)}

	resp, err := s.HandleWebhook(t.Context(), req)

	if err != nil || len(resp.GetEvents()) != 1 || !resp.GetEvents()[0].GetMentionsBot() {
		t.Fatalf("note on g/p mentioning the g/p bot via the group hook = %v, %v; want MentionsBot", resp, err)
	}
}

func TestGitLabWebhookSkipsMalformedSiblingCredential(t *testing.T) {
	s := newServer(t, "https://gitlab.example.test")
	group := groupCredential(t, "g", fakeToken)
	req := &pb.HandleWebhookRequest{Credential: group, Credentials: []*pb.Credential{group, {Data: []byte("{")}},
		Secret: webhookSecret, Headers: map[string]string{"x-gitlab-token": webhookSecret}, Body: validHook()}

	resp, err := s.HandleWebhook(t.Context(), req)

	if err != nil || len(resp.GetEvents()) != 1 || !resp.GetEvents()[0].GetMentionsBot() {
		t.Fatalf("delivery with a malformed sibling = %v, %v; want the event", resp, err)
	}
}

func TestGitLabWebhookMalformedReceivingCredentialIsInvalidArgument(t *testing.T) {
	s := newServer(t, "https://gitlab.example.test")
	group := groupCredential(t, "g", fakeToken)
	req := &pb.HandleWebhookRequest{Credential: &pb.Credential{Data: []byte("{")}, Credentials: []*pb.Credential{group},
		Secret: webhookSecret, Headers: map[string]string{"x-gitlab-token": webhookSecret}, Body: validHook()}

	_, err := s.HandleWebhook(t.Context(), req)

	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("HandleWebhook = %v; want InvalidArgument", err)
	}
}

func TestGitLabExplicitTokenAuthEqualsMissing(t *testing.T) {
	s := newServer(t, "https://gitlab.example.test")
	cred := credentialOf(t, credential{Path: "g", ID: 9, Kind: "group", Auth: "token", Token: fakeToken, BotID: 5, BotUsername: "orchivio-bot"})
	req := &pb.HandleWebhookRequest{Credential: cred, Secret: webhookSecret, Headers: map[string]string{"x-gitlab-token": webhookSecret}, Body: validHook()}

	resp, err := s.HandleWebhook(t.Context(), req)

	if err != nil || len(resp.GetEvents()) != 1 {
		t.Fatalf("auth token credential = %v, %v; want the event", resp, err)
	}
}
