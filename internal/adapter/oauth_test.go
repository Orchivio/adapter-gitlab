package adapter

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	clientID     = "app-id"
	clientSecret = "app-secret-value"
	redirectURI  = "https://orchivio.example.test/oauth/callback/gitlab"
)

func newOAuthServer(t *testing.T, base string) *Server {
	t.Helper()
	s, err := New(Config{URL: base, PollInterval: 30 * time.Second, ClientID: clientID, ClientSecret: clientSecret})
	if err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return fixedNow }
	t.Cleanup(s.Close)
	return s
}

// oauthFake is a GitLab with an OAuth app: /oauth/token trades "the-code"
// for access-1/refresh-1 and refresh-1 for access-2/refresh-2; anything else
// is invalid_grant. The API accepts the current Bearer token; user 5 is
// Maintainer on g/p (42) and Developer on g/dev (43). Revoked tokens are recorded.
type oauthFake struct {
	*httptest.Server
	mu      sync.Mutex
	revoked []string
}

func newOAuthFake(t *testing.T) *oauthFake {
	t.Helper()
	f := &oauthFake{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth/token":
			f.token(t, w, r)
			return
		case "/oauth/revoke":
			_ = r.ParseForm()
			f.mu.Lock()
			f.revoked = append(f.revoked, r.PostForm.Get("token"))
			f.mu.Unlock()
			return
		}
		if auth := r.Header.Get("Authorization"); auth != "Bearer access-1" && auth != "Bearer access-2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.EscapedPath() {
		case "/api/v4/user":
			fmt.Fprint(w, `{"id":5,"username":"orchivio-bot"}`)
		case "/api/v4/projects/g%2Fp":
			fmt.Fprint(w, `{"id":42,"path_with_namespace":"g/p"}`)
		case "/api/v4/projects/g%2Fdev":
			fmt.Fprint(w, `{"id":43,"path_with_namespace":"g/dev"}`)
		case "/api/v4/projects/42/members/all/5":
			fmt.Fprint(w, `{"id":5,"access_level":40}`)
		case "/api/v4/projects/43/members/all/5":
			fmt.Fprint(w, `{"id":5,"access_level":30}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *oauthFake) token(t *testing.T, w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	form := r.PostForm
	if form.Get("client_id") != clientID || form.Get("client_secret") != clientSecret {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	switch {
	case form.Get("grant_type") == "authorization_code" && form.Get("code") == "the-code":
		if form.Get("redirect_uri") != redirectURI {
			t.Errorf("redirect_uri = %q", form.Get("redirect_uri"))
		}
		fmt.Fprint(w, `{"access_token":"access-1","refresh_token":"refresh-1","expires_in":7200,"token_type":"Bearer"}`)
	case form.Get("grant_type") == "refresh_token" && form.Get("refresh_token") == "refresh-1":
		fmt.Fprint(w, `{"access_token":"access-2","refresh_token":"refresh-2","expires_in":7200,"token_type":"Bearer"}`)
	default:
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":"invalid_grant","error_description":"echo `+form.Get("code")+form.Get("refresh_token")+`"}`)
	}
}

func completeOAuth(t *testing.T, s *Server, code string) (*pb.CompleteConnectResponse, error) {
	t.Helper()
	return s.CompleteConnect(t.Context(), &pb.CompleteConnectRequest{RedirectUri: redirectURI, Query: map[string]string{"code": code, "state": "st"}})
}

func decodeCredential(t *testing.T, c *pb.Credential) credential {
	t.Helper()
	var got credential
	if err := json.Unmarshal(c.GetData(), &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestGitLabOAuthBeginURL(t *testing.T) {
	s := newOAuthServer(t, "https://gitlab.example.test/sub")

	caps, _ := s.GetCapabilities(t.Context(), &pb.GetCapabilitiesRequest{})
	resp, err := s.BeginConnect(t.Context(), &pb.BeginConnectRequest{Tenant: "acme", RedirectUri: redirectURI, State: "st-1"})

	if err != nil || !caps.GetSupportsOauthConnect() {
		t.Fatalf("BeginConnect = %v, %v; oauth offered %v", resp, err, caps.GetSupportsOauthConnect())
	}
	u, _ := url.Parse(resp.GetUrl())
	q := u.Query()
	if u.Host != "gitlab.example.test" || u.Path != "/sub/oauth/authorize" || q.Get("client_id") != clientID ||
		q.Get("redirect_uri") != redirectURI || q.Get("state") != "st-1" || q.Get("response_type") != "code" ||
		q.Get("scope") != "api" || strings.Contains(resp.GetUrl(), clientSecret) {
		t.Fatalf("authorize URL = %s", resp.GetUrl())
	}
}

func TestGitLabOAuthNotOfferedWithoutClientID(t *testing.T) {
	s := newServer(t, "https://gitlab.example.test")

	caps, _ := s.GetCapabilities(t.Context(), &pb.GetCapabilitiesRequest{})
	_, err := s.BeginConnect(t.Context(), &pb.BeginConnectRequest{RedirectUri: redirectURI, State: "st"})

	if caps.GetSupportsOauthConnect() || status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("oauth offered %v, BeginConnect = %v", caps.GetSupportsOauthConnect(), err)
	}
}

func TestGitLabOAuthCompleteAndRefresh(t *testing.T) {
	s := newOAuthServer(t, newOAuthFake(t).URL)

	resp, err := completeOAuth(t, s, "the-code")
	if err != nil {
		t.Fatal(err)
	}
	refreshed, refreshErr := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: resp.GetCredential()})

	expiry := fixedNow.Add(2 * time.Hour)
	got := decodeCredential(t, resp.GetCredential())
	want := credential{Auth: "oauth", Access: "access-1", Refresh: "refresh-1", Expiry: expiry, BotID: 5, BotUsername: "orchivio-bot"}
	if resp.GetExternalId() != "user:5" || resp.GetLabel() != "@orchivio-bot" || got != want ||
		!resp.GetCredential().GetRefreshAfter().AsTime().Equal(expiry.Add(-10*time.Minute)) {
		t.Fatalf("CompleteConnect = %v, credential %+v", resp, got)
	}
	want.Access, want.Refresh = "access-2", "refresh-2"
	if refreshErr != nil || decodeCredential(t, refreshed) != want {
		t.Fatalf("RefreshCredential = %v, %v", refreshed, refreshErr)
	}
}

func TestGitLabOAuthUserConnectionCoversMaintainerRepos(t *testing.T) {
	fake := newOAuthFake(t)
	s := newOAuthServer(t, fake.URL)
	resp, err := completeOAuth(t, s, "the-code")
	if err != nil {
		t.Fatal(err)
	}

	access, err := s.CheckAccess(t.Context(), &pb.CheckAccessRequest{
		Credentials: []*pb.Credential{resp.GetCredential()}, Items: []string{"g/p", "g/dev", "g/missing"}})

	if err != nil || strings.Join(access.GetDenied(), ",") != "g/dev,g/missing" {
		t.Fatalf("CheckAccess = %v, %v", access, err)
	}
}

func TestGitLabPathConnectionWinsOverUserConnection(t *testing.T) {
	user := credentialOf(t, credential{Auth: "oauth", Access: "a", Refresh: "r", BotID: 5, BotUsername: "u"})
	group := groupCredential(t, "g", fakeToken)
	s := newServer(t, "https://gitlab.example.test")
	conns, err := s.connections([]*pb.Credential{user, group})
	if err != nil {
		t.Fatal(err)
	}

	inGroup, groupErr := pick(conns, "g/p")
	elsewhere, userErr := pick(conns, "other/p")

	if groupErr != nil || inGroup.cred.Path != "g" || userErr != nil || elsewhere.externalID() != "user:5" {
		t.Fatalf("pick = %+v, %v / %+v, %v", inGroup.cred, groupErr, elsewhere.cred, userErr)
	}
}

func TestGitLabOAuthInvalidGrantIsUnauthenticated(t *testing.T) {
	s := newOAuthServer(t, newOAuthFake(t).URL)
	stale := credentialOf(t, credential{Auth: "oauth", Access: "access-0", Refresh: "refresh-revoked", BotID: 5, BotUsername: "orchivio-bot"})

	_, completeErr := completeOAuth(t, s, "used-code")
	_, refreshErr := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: stale})

	for _, err := range []error{completeErr, refreshErr} {
		if status.Code(err) != codes.Unauthenticated || strings.Contains(err.Error(), "used-code") ||
			strings.Contains(err.Error(), "refresh-revoked") || strings.Contains(err.Error(), clientSecret) {
			t.Errorf("err = %v; want Unauthenticated without secrets", err)
		}
	}
}

func TestGitLabOAuthDisconnectRevokesToken(t *testing.T) {
	fake := newOAuthFake(t)
	s := newOAuthServer(t, fake.URL)
	cred := credentialOf(t, credential{Auth: "oauth", Access: "access-1", Refresh: "refresh-1", BotID: 5, BotUsername: "orchivio-bot"})

	_, err := s.Disconnect(t.Context(), &pb.DisconnectRequest{Credential: cred})

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if err != nil || strings.Join(fake.revoked, ",") != "access-1" {
		t.Fatalf("Disconnect = %v; revoked %v", err, fake.revoked)
	}
}

func TestGitLabFormCredentialStillWorks(t *testing.T) {
	var sawPrivateToken atomic.Bool
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawPrivateToken.Store(r.Header.Get("PRIVATE-TOKEN") == fakeToken && r.Header.Get("Authorization") == "")
		fmt.Fprint(w, `{"id":42}`)
	}))
	t.Cleanup(fake.Close)
	s := newOAuthServer(t, fake.URL)
	cred := groupCredential(t, "g", fakeToken)

	access, accessErr := s.CheckAccess(t.Context(), &pb.CheckAccessRequest{Credentials: []*pb.Credential{cred}, Items: []string{"g/p"}})
	refreshed, refreshErr := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: cred})

	if accessErr != nil || len(access.GetDenied()) != 0 || !sawPrivateToken.Load() {
		t.Errorf("CheckAccess = %v, %v; PRIVATE-TOKEN %v", access, accessErr, sawPrivateToken.Load())
	}
	if refreshErr != nil || string(refreshed.GetData()) != string(cred.GetData()) || refreshed.GetRefreshAfter() != nil {
		t.Errorf("RefreshCredential = %v, %v", refreshed, refreshErr)
	}
}

func TestGitLabOAuthRefreshWithoutConfigIsUnavailable(t *testing.T) {
	s := newServer(t, newOAuthFake(t).URL) // restarted without GITLAB_CLIENT_ID
	cred := credentialOf(t, credential{Auth: "oauth", Access: "access-1", Refresh: "refresh-1", BotID: 5, BotUsername: "orchivio-bot"})

	_, err := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: cred})

	if status.Code(err) != codes.Unavailable {
		t.Fatalf("RefreshCredential = %v; want Unavailable", err)
	}
}

func TestGitLabOAuthCompleteWithoutClientIDIsFailedPrecondition(t *testing.T) {
	s := newServer(t, newOAuthFake(t).URL)

	_, err := completeOAuth(t, s, "the-code")

	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CompleteConnect = %v; want FailedPrecondition", err)
	}
}

func TestGitLabOAuthCompleteRequiresState(t *testing.T) {
	s := newOAuthServer(t, newOAuthFake(t).URL)

	_, err := s.CompleteConnect(t.Context(), &pb.CompleteConnectRequest{RedirectUri: redirectURI, Query: map[string]string{"code": "the-code"}})

	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "state") {
		t.Fatalf("CompleteConnect = %v; want InvalidArgument state", err)
	}
}

func TestGitLabOAuthMissingExpiresInDefaultsToTwoHours(t *testing.T) {
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"access_token":"access-2","refresh_token":"refresh-2"}`)
	}))
	t.Cleanup(fake.Close)
	s := newOAuthServer(t, fake.URL)
	cred := credentialOf(t, credential{Auth: "oauth", Access: "access-1", Refresh: "refresh-1", BotID: 5, BotUsername: "orchivio-bot"})

	got, err := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: cred})

	if err != nil || !got.GetRefreshAfter().AsTime().Equal(fixedNow.Add(110*time.Minute)) {
		t.Fatalf("RefreshCredential = %v, %v", got, err)
	}
}
