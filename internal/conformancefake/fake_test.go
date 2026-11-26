//go:build conformance

package conformancefake

import (
	"context"
	"testing"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/orchivio/adapter-gitlab/internal/adapter"
)

func newAdapter(t *testing.T, fake *Fake) *adapter.Server {
	t.Helper()
	srv, err := adapter.New(adapter.Config{URL: fake.URL, PollInterval: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	return srv
}

func TestConformanceFakeServesRepo(t *testing.T) {
	fake := Start()
	t.Cleanup(fake.Close)

	creds, err := newAdapter(t, fake).IssueRepoCredentials(context.Background(), &pb.IssueRepoCredentialsRequest{
		Repos: []string{Repo}, Credentials: []*pb.Credential{{Data: fake.Credential()}}})

	if err != nil || creds.GetTokens()[Repo].GetToken() != projectToken {
		t.Fatalf("IssueRepoCredentials(%s) = %v, %v", Repo, creds, err)
	}
}

func TestConformanceFakeRejectsOtherToken(t *testing.T) {
	fake := Start()
	t.Cleanup(fake.Close)
	cred := []byte(`{"path":"acme","id":3,"kind":"group","token":"other","botId":99,"botUsername":"orchivio-bot"}`)

	_, err := newAdapter(t, fake).IssueRepoCredentials(context.Background(), &pb.IssueRepoCredentialsRequest{
		Repos: []string{Repo}, Credentials: []*pb.Credential{{Data: cred}}})

	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("err = %v, want Unauthenticated", err)
	}
}

func TestConformanceFakeSignsWebhook(t *testing.T) {
	fake := Start()
	t.Cleanup(fake.Close)
	secret, body, headers := fake.Webhook()

	resp, err := newAdapter(t, fake).HandleWebhook(context.Background(), &pb.HandleWebhookRequest{
		Credential: &pb.Credential{Data: fake.Credential()}, Secret: secret, Body: body, Headers: headers})

	if err != nil || len(resp.GetEvents()) != 1 || resp.GetEvents()[0].GetExternalId() != "note:501" {
		t.Fatalf("HandleWebhook = %v, %v", resp, err)
	}
}
