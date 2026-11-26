package adapter

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"log/slog"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type noteWebhook struct {
	Kind string `json:"object_kind"`
	User struct {
		ID             int64
		Username, Name string
	}
	Project struct {
		Path string `json:"path_with_namespace"`
	}
	Note struct {
		ID     int64
		Type   string `json:"noteable_type"`
		Body   string `json:"note"`
		System bool
	} `json:"object_attributes"`
	MR struct {
		IID             int64
		State           string
		SourceBranch    string `json:"source_branch"`
		SourceProjectID int64  `json:"source_project_id"`
		TargetProjectID int64  `json:"target_project_id"`
		URL             string
	} `json:"merge_request"`
}

// HandleWebhook verifies a GitLab project or group webhook with the
// connection's secret and turns a note on one of our open MRs into the event
// polling emits, built by the same function and so with the same external id;
// the orchestrator dedups.
func (s *Server) HandleWebhook(_ context.Context, req *pb.HandleWebhookRequest) (*pb.CodeHostWebhookResponse, error) {
	token, ok := req.GetHeaders()["x-gitlab-token"]
	got, want := sha256.Sum256([]byte(token)), sha256.Sum256([]byte(req.GetSecret()))
	if !ok || req.GetSecret() == "" || subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
		return nil, status.Error(codes.Unauthenticated, "invalid webhook token")
	}
	conns, err := s.connections([]*pb.Credential{req.GetCredential()})
	if err != nil {
		return nil, err
	}
	c := conns[0]
	// All of the tenant's connections, as polling sees them: overlapping
	// connections (group g, project g/p) must not echo each other's notes,
	// and the mention is of the bot of the connection that covers the repo.
	all := s.siblings(req.GetCredentials())
	if len(all) == 0 {
		all = conns
	}
	bots := map[int64]bool{c.cred.BotID: true}
	for _, other := range all {
		bots[other.cred.BotID] = true
	}
	var msg noteWebhook
	if json.Unmarshal(req.GetBody(), &msg) != nil {
		return nil, status.Error(codes.InvalidArgument, "webhook body is not JSON")
	}
	resp := &pb.CodeHostWebhookResponse{ExternalId: c.externalID()}
	repo := msg.Project.Path
	mr := mergeRequest{IID: msg.MR.IID, SourceBranch: msg.MR.SourceBranch, SourceProjectID: msg.MR.SourceProjectID,
		TargetProjectID: msg.MR.TargetProjectID, WebURL: msg.MR.URL}
	if _, err := pick(conns, repo); err != nil || msg.Kind != "note" || msg.Note.Type != "MergeRequest" ||
		msg.MR.State != "opened" || !ownMR(mr) {
		return resp, nil
	}
	n := note{ID: msg.Note.ID, Body: msg.Note.Body, System: msg.Note.System}
	n.Author.ID, n.Author.Username, n.Author.Name = msg.User.ID, msg.User.Username, msg.User.Name
	covering, err := pick(all, repo)
	if err != nil {
		covering = c
	}
	if event := noteEvent(repo, mr, n, bots, mentionPattern(covering.cred.BotUsername)); event != nil {
		resp.Events = []*pb.CodeHostEvent{event}
	}
	return resp, nil
}

// siblings decodes the tenant's other credentials one by one: a malformed
// one is logged and skipped, so it cannot fail a delivery that its
// connection is not the receiver of.
func (s *Server) siblings(creds []*pb.Credential) []conn {
	all := make([]conn, 0, len(creds))
	for i, pc := range creds {
		one, err := s.connections([]*pb.Credential{pc})
		if err != nil {
			slog.Warn("GitLab sibling credential skipped: malformed", "index", i)
			continue
		}
		all = append(all, one[0])
	}
	return all
}
