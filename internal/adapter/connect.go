package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// maintainerAccess is GitLab's Maintainer access level; creating project
// access tokens needs it.
const maintainerAccess = 40

// credential is what the orchestrator stores per tenant connection: either
// one GitLab group or project and the token of its technical user (form,
// Auth empty), or the OAuth grant of a user (Auth "oauth", no path).
type credential struct {
	Path        string    `json:"path,omitempty"`
	ID          int64     `json:"id,omitempty"`
	Kind        string    `json:"kind,omitempty"` // "group" or "project"
	Token       string    `json:"token,omitempty"`
	Auth        string    `json:"auth,omitempty"` // "" or "token" (token), or "oauth"
	Access      string    `json:"access,omitempty"`
	Refresh     string    `json:"refresh,omitempty"`
	Expiry      time.Time `json:"expiry,omitzero"`
	BotID       int64     `json:"botId"`
	BotUsername string    `json:"botUsername"`
}

var connectFields = []*pb.ConnectField{
	{Name: "path", Label: "Group or project path", Required: true},
	{Name: "token", Label: "Access token (scope api, Maintainer role)", Secret: true, Required: true},
}

// conn is one tenant connection, rebuilt from the credential on every call.
type conn struct {
	http *http.Client
	base *url.URL
	cred credential
}

func (c conn) request(ctx context.Context, method, path string, query url.Values, in, out any) error {
	return request(ctx, c.http, c.base, "/api/v4"+path, method, query, func(r *http.Request) {
		if c.isUser() {
			r.Header.Set("Authorization", "Bearer "+c.cred.Access)
		} else {
			r.Header.Set("PRIVATE-TOKEN", c.cred.Token)
		}
	}, in, out)
}

// isUser reports an OAuth connection: a user, not a group or project.
func (c conn) isUser() bool { return c.cred.Auth == authOAuth }

// covers reports whether repo is the connection's project or lies below its group.
func (c conn) covers(repo string) bool {
	return repo == c.cred.Path || strings.HasPrefix(repo, c.cred.Path+"/")
}

// externalID names the connected group, project or OAuth user, e.g. group:42.
func (c conn) externalID() string {
	if c.isUser() {
		return "user:" + strconv.FormatInt(c.cred.BotID, 10)
	}
	return c.cred.Kind + ":" + strconv.FormatInt(c.cred.ID, 10)
}

// connections decodes stored credentials; errors never echo their data.
func (s *Server) connections(creds []*pb.Credential) ([]conn, error) {
	if len(creds) == 0 {
		return nil, status.Error(codes.InvalidArgument, "credentials required")
	}
	conns := make([]conn, 0, len(creds))
	for _, pc := range creds {
		var cred credential
		if json.Unmarshal(pc.GetData(), &cred) != nil || cred.BotID <= 0 || !validCredential(cred) {
			return nil, status.Error(codes.InvalidArgument, "credential malformed")
		}
		conns = append(conns, conn{http: s.http, base: s.base, cred: cred})
	}
	return conns, nil
}

func validCredential(cred credential) bool {
	if cred.Auth == authOAuth {
		return cred.Access != ""
	}
	return (cred.Auth == "" || cred.Auth == authToken) && cred.Token != "" && ValidPath(cred.Path)
}

// pick returns the connection with the longest path prefix covering repo,
// else the first OAuth user connection. A user connection has no path to
// compare, and an explicit group or project is the tenant's narrower choice;
// whether the user may act on repo (Maintainer) is checked by CheckAccess.
// ponytail: first user connection wins; per-repo probing if tenants connect several users.
func pick(conns []conn, repo string) (conn, error) {
	if !ValidPath(repo) || !strings.Contains(repo, "/") {
		return conn{}, status.Error(codes.InvalidArgument, "expected a full GitLab project path")
	}
	var best, user conn
	for _, c := range conns {
		switch {
		case c.isUser():
			if !user.isUser() {
				user = c
			}
		case c.covers(repo) && len(c.cred.Path) > len(best.cred.Path):
			best = c
		}
	}
	if best.cred.Token == "" {
		best = user
	}
	if best.cred.BotID == 0 {
		return conn{}, status.Errorf(codes.FailedPrecondition, "no GitLab connection covers %s", repo)
	}
	return best, nil
}

func (s *Server) connectionFor(creds []*pb.Credential, repo string) (conn, error) {
	conns, err := s.connections(creds)
	if err != nil {
		return conn{}, err
	}
	return pick(conns, repo)
}

// CompleteConnect finishes the OAuth flow when the callback query is set.
// Otherwise (form) it checks that the token's user is at least Maintainer on
// the group or project and returns the stored credential. Errors name the
// field, never its value.
func (s *Server) CompleteConnect(ctx context.Context, req *pb.CompleteConnectRequest) (*pb.CompleteConnectResponse, error) {
	if len(req.GetQuery()) != 0 {
		return s.completeOAuth(ctx, req)
	}
	fields := req.GetFields()
	for _, f := range connectFields {
		if strings.TrimSpace(fields[f.GetName()]) == "" {
			return nil, status.Errorf(codes.InvalidArgument, "field %s is required", f.GetName())
		}
	}
	path := strings.Trim(strings.TrimSpace(fields["path"]), "/")
	if !ValidPath(path) {
		return nil, status.Error(codes.InvalidArgument, "field path: expected a GitLab group or project path")
	}
	c := conn{http: s.http, base: s.base, cred: credential{Token: strings.TrimSpace(fields["token"])}}

	var me struct {
		ID       int64
		Username string
	}
	if err := c.request(ctx, http.MethodGet, "/user", nil, nil, &me); err != nil {
		if errors.Is(err, apiError(http.StatusUnauthorized)) || errors.Is(err, apiError(http.StatusForbidden)) {
			return nil, status.Error(codes.InvalidArgument, "field token: token rejected")
		}
		return nil, grpcError(err)
	}
	if me.ID <= 0 || me.Username == "" {
		return nil, status.Error(codes.Unavailable, "GitLab did not return the token's user")
	}
	c.cred.BotID, c.cred.BotUsername = me.ID, me.Username
	if err := c.checkAPIScope(ctx); err != nil {
		return nil, err
	}

	if err := c.resolve(ctx, path); err != nil {
		return nil, err
	}
	if err := c.requireMaintainer(ctx, c.cred.Kind, c.cred.ID, c.cred.Path); err != nil {
		return nil, err
	}
	data, _ := json.Marshal(c.cred) // plain struct: cannot fail
	return &pb.CompleteConnectResponse{
		Credential: &pb.Credential{Data: data},
		Label:      c.cred.Path,
		ExternalId: c.externalID(),
	}, nil
}

// requireMaintainer is PERMISSION_DENIED unless the connection's bot has at
// least Maintainer access on the group or project (kind) id, named path.
func (c conn) requireMaintainer(ctx context.Context, kind string, id int64, path string) error {
	var member struct {
		AccessLevel int `json:"access_level"`
	}
	err := c.request(ctx, http.MethodGet, "/"+kind+"s/"+strconv.FormatInt(id, 10)+"/members/all/"+strconv.FormatInt(c.cred.BotID, 10), nil, nil, &member)
	if err != nil && !errors.Is(err, apiError(http.StatusNotFound)) {
		return grpcError(err)
	}
	if member.AccessLevel < maintainerAccess {
		return status.Errorf(codes.PermissionDenied, "maintainer role required on %s", path)
	}
	return nil
}

// checkAPIScope refuses a token without the api scope. Personal, group and
// project access tokens report their scopes at /personal_access_tokens/self
// on recent GitLab; where that endpoint is missing (404) the check is skipped.
// A 403 there means the token lacks the scope to read itself, which api grants.
func (c conn) checkAPIScope(ctx context.Context) error {
	var self struct{ Scopes []string }
	err := c.request(ctx, http.MethodGet, "/personal_access_tokens/self", nil, nil, &self)
	switch {
	case errors.Is(err, apiError(http.StatusNotFound)):
		return nil
	case errors.Is(err, apiError(http.StatusForbidden)), err == nil && !slices.Contains(self.Scopes, "api"):
		return status.Error(codes.InvalidArgument, "field token: api scope required")
	case err != nil:
		return grpcError(err)
	}
	return nil
}

// resolve finds path as a group, else as a project, and fills the
// credential's kind, id and canonical full path.
func (c *conn) resolve(ctx context.Context, path string) error {
	var group struct {
		ID       int64
		FullPath string `json:"full_path"`
	}
	err := c.request(ctx, http.MethodGet, "/groups/"+url.PathEscape(path), url.Values{"with_projects": {"false"}}, nil, &group)
	switch {
	case err == nil && (group.ID <= 0 || !ValidPath(group.FullPath)):
		return status.Error(codes.Unavailable, "GitLab returned an incomplete group")
	case err == nil:
		c.cred.Kind, c.cred.ID, c.cred.Path = "group", group.ID, group.FullPath
		return nil
	case !errors.Is(err, apiError(http.StatusNotFound)):
		return grpcError(err)
	}
	var project struct {
		ID       int64
		FullPath string `json:"path_with_namespace"`
	}
	err = c.request(ctx, http.MethodGet, projectPath(path), nil, nil, &project)
	if errors.Is(err, apiError(http.StatusNotFound)) {
		return status.Error(codes.InvalidArgument, "field path: no group or project with this path is visible to the token")
	}
	if err != nil {
		return grpcError(err)
	}
	if project.ID <= 0 || !ValidPath(project.FullPath) {
		return status.Error(codes.Unavailable, "GitLab returned an incomplete project")
	}
	c.cred.Kind, c.cred.ID, c.cred.Path = "project", project.ID, project.FullPath
	return nil
}
