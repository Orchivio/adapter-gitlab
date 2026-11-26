package adapter

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"github.com/orchivio/orchestrator/contract/redact"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// overlap covers clock skew between GitLab and the adapter and late writes.
	overlap      = 2 * time.Minute
	branchPrefix = "orchivio/"
	pageSize     = 100
	maxPage      = 50 // stops a misbehaving server from paging forever
	// cursorTTL drops the read state of a repo no stream polled for this long;
	// a stream that reconnects sooner resumes where the old one stopped.
	// After a longer gap the cursor starts at now: events from the gap are not
	// replayed.
	cursorTTL = time.Hour
)

// cursorKey keeps read state per connection and repo. The connection is
// named by a hash of its credential (an OAuth user by its external id, which
// survives token refresh): tenants may share a bot user, and must not share
// what they have seen.
type cursorKey struct {
	cred [sha256.Size]byte
	repo string
}

func newCursorKey(c conn, repo string) cursorKey {
	return cursorKey{sha256.Sum256([]byte(c.cred.Token + "\x00" + c.cred.Path + "\x00" + c.externalID())), repo}
}

type pollCursor struct {
	started, watermark, polled time.Time
	seen                       map[string]time.Time
}

type mergeRequest struct {
	IID             int64     `json:"iid"`
	SourceBranch    string    `json:"source_branch"`
	SourceProjectID int64     `json:"source_project_id"`
	TargetProjectID int64     `json:"target_project_id"`
	WebURL          string    `json:"web_url"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type note struct {
	ID        int64
	Body      string
	System    bool
	UpdatedAt time.Time `json:"updated_at"`
	Author    struct {
		ID             int64
		Username, Name string
	}
}

// target is one stream repo and the connection that covers it. authFatal
// ends the stream on HTTP 401 so the orchestrator marks the connection
// needs_reauth; with several connections it cannot tell which one, so the
// repo is only logged and skipped.
type target struct {
	repo      string
	conn      conn
	authFatal bool
}

// StreamEvents polls the requested repos' merge request notes until the
// client or the server goes away. A repo without a covering connection or
// with a failing fetch is logged and skipped; the others keep flowing. No
// covered repo at all is FAILED_PRECONDITION.
func (s *Server) StreamEvents(req *pb.StreamCodeHostEventsRequest, stream pb.CodeHostAdapter_StreamEventsServer) error {
	if len(req.GetRepos()) == 0 {
		return status.Error(codes.InvalidArgument, "repos must not be empty")
	}
	conns, err := s.connections(req.GetCredentials())
	if err != nil {
		return err
	}
	bots := make(map[int64]bool, len(conns))
	for _, c := range conns {
		bots[c.cred.BotID] = true
	}
	var targets []target
	for _, repo := range req.GetRepos() {
		c, err := pick(conns, repo)
		if err != nil {
			slog.Warn("GitLab repo not polled", "repo", repo, "error", err)
			continue
		}
		targets = append(targets, target{repo, c, len(conns) == 1})
	}
	if len(targets) == 0 {
		return status.Error(codes.FailedPrecondition, "no GitLab connection covers the requested repos")
	}
	interval := s.interval
	if seconds := req.GetPollIntervalSeconds(); seconds > 0 {
		interval = time.Duration(seconds) * time.Second
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	for {
		for _, t := range targets {
			if err := s.poll(ctx, t, bots, s.now(), stream.Send); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-s.after(interval):
		}
	}
}

// poll sends the repo's unseen notes since its watermark minus overlap. A
// failed fetch is logged and retried on the next tick; a failed send, or a
// 401 with a single connection, ends the stream.
func (s *Server) poll(ctx context.Context, t target, bots map[int64]bool, now time.Time, send func(*pb.CodeHostEvent) error) error {
	s.mu.Lock()
	for k, c := range s.cursors {
		if c.polled.Before(now.Add(-cursorTTL)) {
			delete(s.cursors, k)
		}
	}
	key := newCursorKey(t.conn, t.repo)
	cur := s.cursors[key]
	if cur == nil {
		cur = &pollCursor{started: now, watermark: now, seen: make(map[string]time.Time)}
		s.cursors[key] = cur
	}
	cur.polled = now
	window := cur.watermark.Add(-overlap)
	if cur.started.After(window) {
		window = cur.started
	}
	s.mu.Unlock()

	events, err := s.fetch(ctx, t, bots, window)
	if t.authFatal && errors.Is(err, apiError(http.StatusUnauthorized)) {
		return grpcError(err)
	}
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("GitLab polling failed", "repo", t.repo, "error", err)
		}
		return nil
	}
	for _, item := range events {
		id := item.event.GetExternalId()
		s.mu.Lock()
		_, seen := cur.seen[id]
		s.mu.Unlock()
		if seen {
			continue
		}
		// Marked only once delivered: a parallel stream of the same repo may send
		// it too, which the orchestrator's inbound dedup absorbs; marking first
		// could lose it when this send fails after the other stream skipped it.
		if err := send(item.event); err != nil {
			return err
		}
		s.mu.Lock()
		cur.seen[id] = item.at
		s.mu.Unlock()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.After(cur.watermark) {
		cur.watermark = now
	}
	for id, at := range cur.seen {
		if at.Before(cur.watermark.Add(-overlap)) {
			delete(cur.seen, id)
		}
	}
	return nil
}

type datedEvent struct {
	event *pb.CodeHostEvent
	at    time.Time
}

func (s *Server) fetch(ctx context.Context, t target, bots map[int64]bool, since time.Time) ([]datedEvent, error) {
	mrs, err := t.conn.mergeRequestsSince(ctx, t.repo, since)
	if err != nil {
		return nil, err
	}
	mention := mentionPattern(t.conn.cred.BotUsername)
	var events []datedEvent
	for _, mr := range mrs {
		if !ownMR(mr) {
			continue
		}
		notes, err := t.conn.notesSince(ctx, t.repo, mr.IID, since)
		if errors.Is(err, apiError(http.StatusNotFound)) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, n := range notes {
			if n.UpdatedAt.Before(since) {
				continue
			}
			if event := noteEvent(t.repo, mr, n, bots, mention); event != nil {
				events = append(events, datedEvent{event, n.UpdatedAt})
			}
		}
	}
	slices.SortStableFunc(events, func(a, b datedEvent) int { return a.at.Compare(b.at) })
	return events, nil
}

// ownMR keeps orchivio's own branches only, and no forks: a fork's branch is
// not ours to push.
func ownMR(mr mergeRequest) bool {
	return strings.HasPrefix(mr.SourceBranch, branchPrefix) && mr.SourceProjectID == mr.TargetProjectID && mr.IID > 0
}

// noteEvent turns a note on one of our MRs into an event, for polling and
// webhooks alike; system notes, the bots' own and incomplete ones give nil.
func noteEvent(repo string, mr mergeRequest, n note, bots map[int64]bool, mention *regexp.Regexp) *pb.CodeHostEvent {
	if n.System || bots[n.Author.ID] {
		return nil
	}
	if n.ID <= 0 || n.Author.ID <= 0 || n.Author.Username == "" {
		slog.Warn("GitLab note skipped: incomplete", "repo", repo, "merge_request", mr.IID, "note", n.ID)
		return nil
	}
	return &pb.CodeHostEvent{
		ExternalId: "note:" + strconv.FormatInt(n.ID, 10), Kind: pb.CodeHostEvent_REVIEW_COMMENTED,
		Repo: repo, Branch: mr.SourceBranch, PrUrl: mr.WebURL,
		Actor: &pb.Actor{Id: strconv.FormatInt(n.Author.ID, 10), Username: n.Author.Username, Name: n.Author.Name},
		Body:  redact.String(n.Body), MentionsBot: mention.MatchString(n.Body),
	}
}

// mergeRequestsSince reads the repo's open MRs newest first until a page
// reaches MRs updated before since.
func (c conn) mergeRequestsSince(ctx context.Context, repo string, since time.Time) ([]mergeRequest, error) {
	var all []mergeRequest
	for page := 1; page <= maxPage; page++ {
		var mrs []mergeRequest
		query := url.Values{"updated_after": {since.UTC().Format(time.RFC3339)}, "state": {"opened"}, "order_by": {"updated_at"},
			"sort": {"desc"}, "per_page": {strconv.Itoa(pageSize)}, "page": {strconv.Itoa(page)}}
		if err := c.request(ctx, http.MethodGet, projectPath(repo)+"/merge_requests", query, nil, &mrs); err != nil {
			return nil, err
		}
		all = append(all, mrs...)
		if len(mrs) < pageSize || mrs[len(mrs)-1].UpdatedAt.Before(since) {
			return all, nil
		}
	}
	slog.Warn("GitLab merge request page cap reached, older merge requests skipped", "repo", repo)
	return all, nil
}

// notesSince reads an MR's notes newest first until a page reaches notes
// older than since; the caller sorts ascending.
func (c conn) notesSince(ctx context.Context, repo string, iid int64, since time.Time) ([]note, error) {
	path := projectPath(repo) + "/merge_requests/" + strconv.FormatInt(iid, 10) + "/notes"
	var all []note
	for page := 1; page <= maxPage; page++ {
		var notes []note
		query := url.Values{"sort": {"desc"}, "order_by": {"updated_at"}, "per_page": {strconv.Itoa(pageSize)}, "page": {strconv.Itoa(page)}}
		if err := c.request(ctx, http.MethodGet, path, query, nil, &notes); err != nil {
			return nil, err
		}
		all = append(all, notes...)
		if len(notes) < pageSize || notes[len(notes)-1].UpdatedAt.Before(since) {
			return all, nil
		}
	}
	slog.Warn("GitLab note page cap reached, older notes skipped", "repo", repo, "merge_request", iid)
	return all, nil
}

// mentionPattern matches @username as a whole GitLab mention: not inside an
// e-mail address and not as the prefix of a longer username.
func mentionPattern(username string) *regexp.Regexp {
	return regexp.MustCompile(`(?i)(^|[^a-z0-9_.@-])@` + regexp.QuoteMeta(username) + `(?:$|[^a-z0-9_.-]|[.-](?:$|[^a-z0-9_.-]))`)
}
