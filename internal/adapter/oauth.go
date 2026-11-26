package adapter

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	authOAuth  = "oauth"
	authToken  = "token" // same as a missing auth, per spec
	oauthScope = "api"
	// refreshMargin renews the 2 h access token well before it expires.
	refreshMargin = 10 * time.Minute
	// defaultTokenLife applies when the token response omits expires_in
	// (GitLab access tokens live 2 h), so refresh_after is always set.
	defaultTokenLife = 2 * time.Hour
)

func (s *Server) oauthEnabled() bool { return s.clientID != "" && s.clientSecret != "" }

// BeginConnect returns the instance's OAuth consent page. The consenting user
// becomes the bot, so operators should consent with a technical user.
func (s *Server) BeginConnect(_ context.Context, req *pb.BeginConnectRequest) (*pb.BeginConnectResponse, error) {
	if !s.oauthEnabled() {
		return nil, status.Error(codes.FailedPrecondition, "GitLab OAuth is not configured; connect by form")
	}
	if req.GetRedirectUri() == "" || req.GetState() == "" {
		return nil, status.Error(codes.InvalidArgument, "redirect_uri and state are required")
	}
	q := url.Values{
		"client_id":     {s.clientID},
		"redirect_uri":  {req.GetRedirectUri()},
		"response_type": {"code"},
		"scope":         {oauthScope},
		"state":         {req.GetState()},
	}
	return &pb.BeginConnectResponse{Url: strings.TrimRight(s.base.String(), "/") + "/oauth/authorize?" + q.Encode()}, nil
}

// completeOAuth trades the callback's code for tokens; the token's user is
// the bot and the connection is user:<id>.
func (s *Server) completeOAuth(ctx context.Context, req *pb.CompleteConnectRequest) (*pb.CompleteConnectResponse, error) {
	if !s.oauthEnabled() {
		return nil, status.Error(codes.FailedPrecondition, "GitLab OAuth is not configured; connect by form")
	}
	code := req.GetQuery()["code"]
	if code == "" {
		return nil, status.Error(codes.InvalidArgument, "authorization code missing (consent denied?)")
	}
	if req.GetQuery()["state"] == "" { // the orchestrator checked it; refuse a callback without one anyway
		return nil, status.Error(codes.InvalidArgument, "state missing")
	}
	cred, err := s.token(ctx, url.Values{"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {req.GetRedirectUri()}})
	if err != nil {
		return nil, err
	}
	c := conn{http: s.http, base: s.base, cred: cred}
	var me struct {
		ID       int64
		Username string
	}
	if err := c.request(ctx, http.MethodGet, "/user", nil, nil, &me); err != nil {
		return nil, grpcError(err)
	}
	if me.ID <= 0 || me.Username == "" {
		return nil, status.Error(codes.Unavailable, "GitLab did not return the token's user")
	}
	c.cred.BotID, c.cred.BotUsername = me.ID, me.Username
	return &pb.CompleteConnectResponse{Credential: oauthCredential(c.cred), Label: "@" + me.Username, ExternalId: c.externalID()}, nil
}

func oauthCredential(cred credential) *pb.Credential {
	data, _ := json.Marshal(cred) // plain struct: cannot fail
	out := &pb.Credential{Data: data}
	if !cred.Expiry.IsZero() {
		out.RefreshAfter = timestamppb.New(cred.Expiry.Add(-refreshMargin))
	}
	return out
}

// RefreshCredential renews an OAuth grant; a form credential's static token
// comes back unchanged (a revoked one shows up as UNAUTHENTICATED on use).
func (s *Server) RefreshCredential(ctx context.Context, req *pb.RefreshCredentialRequest) (*pb.Credential, error) {
	conns, err := s.connections([]*pb.Credential{req.GetCredential()})
	if err != nil {
		return nil, err
	}
	old := conns[0].cred
	if old.Auth != authOAuth {
		return req.GetCredential(), nil
	}
	if old.Refresh == "" {
		return nil, status.Error(codes.Unauthenticated, "GitLab OAuth credential has no refresh token")
	}
	if !s.oauthEnabled() { // operator config lost: retry later, do not force re-consent
		return nil, status.Error(codes.Unavailable, "GitLab OAuth is not configured; cannot refresh")
	}
	next, err := s.token(ctx, url.Values{"grant_type": {"refresh_token"}, "refresh_token": {old.Refresh}})
	if err != nil {
		return nil, err
	}
	if next.Refresh == "" { // not rotated
		next.Refresh = old.Refresh
	}
	next.BotID, next.BotUsername = old.BotID, old.BotUsername
	return oauthCredential(next), nil
}

// Disconnect revokes an OAuth token at GitLab, best effort: the orchestrator
// drops the credential either way. A form token belongs to the tenant.
func (s *Server) Disconnect(ctx context.Context, req *pb.DisconnectRequest) (*pb.DisconnectResponse, error) {
	conns, err := s.connections([]*pb.Credential{req.GetCredential()})
	if err != nil || conns[0].cred.Auth != authOAuth || !s.oauthEnabled() {
		return &pb.DisconnectResponse{}, nil
	}
	resp, err := s.postForm(ctx, "/oauth/revoke", url.Values{"token": {conns[0].cred.Access}})
	if err != nil {
		slog.Warn("GitLab token revoke failed", "error", err)
		return &pb.DisconnectResponse{}, nil
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		slog.Warn("GitLab token revoke failed", "status", resp.StatusCode)
	}
	return &pb.DisconnectResponse{}, nil
}

// token calls the token endpoint. Errors carry the HTTP status and OAuth
// error code only: the body may echo the grant.
func (s *Server) token(ctx context.Context, form url.Values) (credential, error) {
	issued := s.now()
	resp, err := s.postForm(ctx, "/oauth/token", form)
	if err != nil {
		return credential{}, grpcError(err)
	}
	defer resp.Body.Close()
	var body struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int64  `json:"expires_in"`
		Error        string `json:"error"`
	}
	decodeErr := json.NewDecoder(resp.Body).Decode(&body)
	switch {
	case body.Error == "invalid_grant":
		return credential{}, status.Error(codes.Unauthenticated, "GitLab rejected the OAuth grant (invalid_grant)")
	case resp.StatusCode != http.StatusOK:
		return credential{}, status.Error(codes.Unavailable, "GitLab token endpoint returned HTTP "+strconv.Itoa(resp.StatusCode)+" "+oauthCode(body.Error))
	case decodeErr != nil || body.AccessToken == "":
		return credential{}, status.Error(codes.Unavailable, "GitLab token response without access_token")
	}
	life := defaultTokenLife
	if body.ExpiresIn > 0 {
		life = time.Duration(body.ExpiresIn) * time.Second
	}
	return credential{Auth: authOAuth, Access: body.AccessToken, Refresh: body.RefreshToken, Expiry: issued.Add(life)}, nil
}

// oauthCode keeps only a well-formed OAuth error code (RFC 6749: [a-z_]).
func oauthCode(code string) string {
	if strings.Trim(code, "abcdefghijklmnopqrstuvwxyz_") != "" {
		return ""
	}
	return code
}

// postForm posts the app's client credentials plus form to path on the instance.
func (s *Server) postForm(ctx context.Context, path string, form url.Values) (*http.Response, error) {
	form.Set("client_id", s.clientID)
	form.Set("client_secret", s.clientSecret)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(s.base.String(), "/")+path, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	return s.http.Do(req)
}
