package coordination

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type feedRecorder struct{ got []Summary }

func (f *feedRecorder) Promote(_ context.Context, s Summary) error {
	f.got = append(f.got, s)
	return nil
}

type fixture struct {
	t     *testing.T
	svc   *Service
	clk   *clock
	feed  *feedRecorder
	path  string
	sealr *KeySealer
}

func newFixture(t *testing.T, policy Policy, mutate func(*Options)) *fixture {
	t.Helper()
	dir := t.TempDir()
	sealr, err := LoadKeySealer(filepath.Join(dir, "key"))
	if err != nil {
		t.Fatal(err)
	}
	clk := &clock{t: time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)}
	feed := &feedRecorder{}
	opts := Options{Path: filepath.Join(dir, "c.db"), Policy: policy, Sealer: sealr, Feed: feed, Clock: clk.now}
	if mutate != nil {
		mutate(&opts)
	}
	svc, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { svc.Close() })
	return &fixture{t: t, svc: svc, clk: clk, feed: feed, path: opts.Path, sealr: sealr}
}

func who(user, team, session string) Identity {
	return Identity{Workspace: "w1", User: user, Team: team, Session: session, Client: "test"}
}

func reachByUser(levels map[string]Reach) Policy {
	return PolicyFunc(func(_ context.Context, w Identity) (Reach, error) {
		if r, ok := levels[w.User]; ok {
			return r, nil
		}
		return ReachOwn, nil
	})
}

func chk[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func noerr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestResourceKeyNormalizes(t *testing.T) {
	cases := map[string]string{
		"teng-4607":                        "ticket:TENG-4607",
		"TENG-4607":                        "ticket:TENG-4607",
		"src/a/../b.go":                    "path:src/b.go",
		"HTTPS://GitLab.com/x/y/?a=1#frag": "url:https://gitlab.com/x/y",
		"https://gitlab.com/x/y/":          "url:https://gitlab.com/x/y",
	}
	for in, want := range cases {
		got, err := ResourceKey(in)
		if err != nil || got != want {
			t.Errorf("ResourceKey(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := ResourceKey("  "); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty resource error = %v", err)
	}
}

func TestClaimOverlapNoteOncePerPeer(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u1", "", "b")
	_, notes := func() (Claim, []string) {
		c, n, err := f.svc.Claim(ctx, a, "src/x.go", "refactor", 0)
		if err != nil {
			t.Fatal(err)
		}
		return c, n
	}()
	if len(notes) != 0 {
		t.Fatalf("first claimant got notes %v", notes)
	}
	_, notes, err := f.svc.Claim(ctx, b, "src/x.go", "", 0)
	if err != nil || len(notes) != 1 || !strings.Contains(notes[0], "session a") || !strings.Contains(notes[0], "refactor") {
		t.Fatalf("overlap notes = %v, %v", notes, err)
	}
	_, notes, err = f.svc.Claim(ctx, b, "src/x.go", "", 0)
	if err != nil || len(notes) != 0 {
		t.Fatalf("repeat claim notes = %v, %v", notes, err)
	}
}

func TestReachScopesSessionsAndClaims(t *testing.T) {
	policy := reachByUser(map[string]Reach{"u1": ReachOwn, "u2": ReachTeam, "u3": ReachWorkspace, "u4": ReachTeam})
	f := newFixture(t, policy, nil)
	ctx := context.Background()
	s1, s2, s3, s4 := who("u1", "red", "s1"), who("u2", "red", "s2"), who("u3", "blue", "s3"), who("u4", "blue", "s4")
	for _, w := range []Identity{s1, s2, s3, s4} {
		{
			_, _, err := f.svc.Claim(ctx, w, "ticket-1", "", 0)
			noerr(t, err)
		}
	}
	names := func(w Identity) string {
		list, err := f.svc.SessionList(ctx, w, "")
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, s := range list {
			out = append(out, s.Session)
		}
		return strings.Join(sortStrings(out), ",")
	}
	if got := names(s1); got != "s1" {
		t.Errorf("own reach sees %q", got)
	}
	if got := names(s2); got != "s1,s2" {
		t.Errorf("team reach sees %q", got)
	}
	if got := names(s3); got != "s1,s2,s3,s4" {
		t.Errorf("workspace reach sees %q", got)
	}
	if got := names(s4); got != "s3,s4" {
		t.Errorf("blue team reach sees %q", got)
	}
	other := Identity{Workspace: "w2", User: "u1", Session: "z"}
	if list, err := f.svc.SessionList(ctx, other, ""); err != nil || len(list) != 1 {
		t.Errorf("other workspace sees %v, %v", list, err)
	}
}

func sortStrings(in []string) []string {
	out := append([]string{}, in...)
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

func TestPolicyOffRefusesEverything(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOff}, nil)
	ctx := context.Background()
	w := who("u1", "", "a")
	if _, err := f.svc.SessionList(ctx, w, ""); !errors.Is(err, ErrDisabled) {
		t.Errorf("session list error = %v", err)
	}
	if _, _, err := f.svc.Claim(ctx, w, "x", "", 0); !errors.Is(err, ErrDisabled) {
		t.Errorf("claim error = %v", err)
	}
	if _, err := f.svc.OpenChannel(ctx, w, KindResource, "x", "", ""); !errors.Is(err, ErrDisabled) {
		t.Errorf("open channel error = %v", err)
	}
}

func TestClaimExpiresWithoutTicker(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u1", "", "b")
	{
		_, _, err := f.svc.Claim(ctx, a, "x.go", "", time.Minute)
		noerr(t, err)
	}
	f.clk.advance(2 * time.Minute)
	list, err := f.svc.SessionList(ctx, b, "x.go")
	if err != nil || len(list) != 0 {
		t.Fatalf("expired claim still listed %v, %v", list, err)
	}
	f.clk.advance(presenceTTL)
	list, err = f.svc.SessionList(ctx, b, "")
	if err != nil || len(list) != 1 || list[0].Session != "b" {
		t.Fatalf("stale presence listed %v, %v", list, err)
	}
	if _, _, err := f.svc.Claim(ctx, a, "x.go", "", 48*time.Hour); !errors.Is(err, ErrBadInput) {
		t.Fatalf("over-long claim error = %v", err)
	}
}

func TestReleaseRequiresHeldClaim(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a := who("u1", "", "a")
	if _, err := f.svc.Release(ctx, a, "x.go"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("release without claim error = %v", err)
	}
	{
		_, _, err := f.svc.Claim(ctx, a, "x.go", "", 0)
		noerr(t, err)
	}
	if _, err := f.svc.Release(ctx, a, "x.go"); err != nil {
		t.Fatal(err)
	}
}

func TestChannelMessagesUnreadAndSealedAtRest(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u1", "", "b")
	ca := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "src/x.go", "", ""))
	cb := chk[Channel](t)(f.svc.OpenChannel(ctx, b, KindResource, "src/x.go", "", ""))
	if ca.ID != cb.ID {
		t.Fatalf("same resource gave channels %s and %s", ca.ID, cb.ID)
	}
	secret := "plain text marker 12345"
	if _, err := f.svc.Send(ctx, a, ca.ID, MsgNote, secret); err != nil {
		t.Fatal(err)
	}
	var stored []byte
	if err := f.svc.db.QueryRow(`SELECT body FROM messages LIMIT 1`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(stored, []byte("marker")) {
		t.Fatal("message body is stored in plain text")
	}
	unread, err := f.svc.Unread(ctx, b)
	if err != nil || len(unread) != 1 || unread[0].Count != 1 {
		t.Fatalf("recipient unread = %v, %v", unread, err)
	}
	if own, _ := f.svc.Unread(ctx, a); len(own) != 0 {
		t.Fatalf("sender sees own message as unread %v", own)
	}
	msgs, err := f.svc.Read(ctx, b, cb.ID, false)
	if err != nil || len(msgs) != 1 || msgs[0].Body != secret || msgs[0].Session != "a" {
		t.Fatalf("read = %v, %v", msgs, err)
	}
	again, err := f.svc.Read(ctx, b, cb.ID, false)
	if err != nil || len(again) != 0 {
		t.Fatalf("second read returned %v, %v", again, err)
	}
	all, err := f.svc.Read(ctx, b, cb.ID, true)
	if err != nil || len(all) != 1 {
		t.Fatalf("read all = %v, %v", all, err)
	}
}

func TestReadingAllMarksOnlyWhatWasReadInOrder(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u1", "", "b")
	id := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindTask, "ABC-12", "", "")).ID
	chk[Channel](t)(f.svc.JoinChannel(ctx, b, id))
	var sent []int64
	for i := range PageSize + 2 {
		sent = append(sent, chk[int64](t)(f.svc.Send(ctx, a, id, MsgNote, "note "+strconv.Itoa(i))))
	}
	left := func(want int) {
		t.Helper()
		got := 0
		for _, u := range chk[[]Unread](t)(f.svc.Unread(ctx, b)) {
			got += u.Count
		}
		if got != want {
			t.Fatalf("unread = %d, want %d", got, want)
		}
	}
	chk[Page](t)(f.svc.ReadPage(ctx, b, id, true, sent[len(sent)-2]))
	left(len(sent))
	first := chk[Page](t)(f.svc.ReadPage(ctx, b, id, true, 0))
	left(2)
	chk[Page](t)(f.svc.ReadPage(ctx, b, id, true, first.Next))
	left(0)
}

func TestTaskChannelWithoutAResourceSaysWhatIsMissing(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	for _, kind := range []Kind{KindTask, KindResource} {
		_, err := f.svc.OpenChannel(context.Background(), who("u1", "", "a"), kind, " ", "ABC-12", "")
		if !errors.Is(err, ErrBadInput) || !strings.Contains(err.Error(), "needs a resource") {
			t.Errorf("%s without a resource = %v", kind, err)
		}
	}
}

func TestSealerBindsMessageToChannel(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	sealed, err := f.sealr.Seal("channel-1", []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.sealr.Open("channel-2", sealed); err == nil {
		t.Fatal("sealed value opened under another channel")
	}
	if got, err := f.sealr.Open("channel-1", sealed); err != nil || string(got) != "hello" {
		t.Fatalf("open = %q, %v", got, err)
	}
}

func TestSendRefusals(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u1", "", "b")
	c := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	if _, err := f.svc.Send(ctx, b, c.ID, MsgNote, "hi"); !errors.Is(err, ErrNotMember) {
		t.Errorf("non member send error = %v", err)
	}
	if _, err := f.svc.Send(ctx, a, c.ID, MsgNote, strings.Repeat("x", MaxBodyBytes+1)); !errors.Is(err, ErrBodyTooLong) {
		t.Errorf("long body error = %v", err)
	}
	if _, err := f.svc.Send(ctx, a, c.ID, "shout", "hi"); !errors.Is(err, ErrBadKind) {
		t.Errorf("bad kind error = %v", err)
	}
	if _, err := f.svc.Send(ctx, a, c.ID, MsgNote, "  "); !errors.Is(err, ErrBadInput) {
		t.Errorf("empty body error = %v", err)
	}
	if _, err := f.svc.Send(ctx, a, "missing", MsgNote, "hi"); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing channel error = %v", err)
	}
	other := Identity{Workspace: "w2", User: "u1", Session: "a"}
	if _, err := f.svc.Send(ctx, other, c.ID, MsgNote, "hi"); !errors.Is(err, ErrNotVisible) {
		t.Errorf("cross workspace send error = %v", err)
	}
}

func TestChannelFullIsRefusedNotDropped(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a := who("u1", "", "a")
	c := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	for i := 0; i < MaxChannelMsgs; i++ {
		if _, err := f.svc.Send(ctx, a, c.ID, MsgNote, "m"); err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
	}
	if _, err := f.svc.Send(ctx, a, c.ID, MsgNote, "overflow"); !errors.Is(err, ErrChannelFull) {
		t.Fatalf("overflow error = %v", err)
	}
}

func TestDirectChannelOnlyForThePair(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachWorkspace}, nil)
	ctx := context.Background()
	a, b, c := who("u1", "", "a"), who("u2", "", "b"), who("u3", "", "c")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindDirect, "", "", "b"))
	if _, err := f.svc.JoinChannel(ctx, c, ch.ID); !errors.Is(err, ErrNotVisible) {
		t.Fatalf("third session join error = %v", err)
	}
	if _, err := f.svc.JoinChannel(ctx, b, ch.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Send(ctx, a, ch.ID, MsgQuestion, "ready?"); err != nil {
		t.Fatal(err)
	}
	cl, err := f.svc.ListChannels(ctx, c)
	if err != nil || len(cl) != 0 {
		t.Fatalf("third session lists %v, %v", cl, err)
	}
	bl, err := f.svc.ListChannels(ctx, b)
	if err != nil || len(bl) != 1 || bl[0].Unread != 1 {
		t.Fatalf("peer lists %v, %v", bl, err)
	}
	if _, err := f.svc.OpenChannel(ctx, a, KindDirect, "", "", "a"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("self direct error = %v", err)
	}
}

func TestChannelVisibilityFollowsReach(t *testing.T) {
	policy := reachByUser(map[string]Reach{"u1": ReachTeam, "u2": ReachTeam, "u3": ReachTeam, "u4": ReachOwn})
	f := newFixture(t, policy, nil)
	ctx := context.Background()
	a, b, c, d := who("u1", "red", "a"), who("u2", "red", "b"), who("u3", "blue", "c"), who("u4", "red", "d")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	if _, err := f.svc.JoinChannel(ctx, b, ch.ID); err != nil {
		t.Errorf("same team join error = %v", err)
	}
	if _, err := f.svc.JoinChannel(ctx, c, ch.ID); !errors.Is(err, ErrNotVisible) {
		t.Errorf("other team join error = %v", err)
	}
	if _, err := f.svc.JoinChannel(ctx, d, ch.ID); !errors.Is(err, ErrNotVisible) {
		t.Errorf("own reach join of a team channel error = %v", err)
	}
	listed, err := f.svc.ListChannels(ctx, c)
	if err != nil || len(listed) != 0 {
		t.Errorf("other team lists %v, %v", listed, err)
	}
}

func TestAnnouncementBroadcast(t *testing.T) {
	policy := reachByUser(map[string]Reach{"admin": ReachWorkspace, "dev": ReachOwn})
	f := newFixture(t, policy, nil)
	ctx := context.Background()
	admin, dev1, dev2 := who("admin", "", "adm"), who("dev", "red", "d1"), who("dev2", "blue", "d2")
	{
		_, err := f.svc.SessionList(ctx, dev2, "")
		noerr(t, err)
	}
	ann := chk[Channel](t)(f.svc.OpenChannel(ctx, admin, KindAnnouncement, "", "", ""))
	if _, err := f.svc.Send(ctx, dev1, ann.ID, MsgNote, "hi"); !errors.Is(err, ErrNotMember) {
		t.Fatalf("dev1 before join error = %v", err)
	}
	{
		_, err := f.svc.SessionList(ctx, dev1, "")
		noerr(t, err)
	}
	if _, err := f.svc.Send(ctx, dev1, ann.ID, MsgNote, "hi"); !errors.Is(err, ErrNotAllowed) {
		t.Fatalf("dev1 post error = %v", err)
	}
	if _, err := f.svc.Send(ctx, admin, ann.ID, MsgDecision, "freeze deploys until 17:00"); err != nil {
		t.Fatal(err)
	}
	for _, w := range []Identity{dev1, dev2} {
		u, err := f.svc.Unread(ctx, w)
		if err != nil || len(u) != 1 || u[0].Count != 1 {
			t.Fatalf("%s unread = %v, %v", w.Session, u, err)
		}
		msgs, err := f.svc.Read(ctx, w, ann.ID, false)
		if err != nil || len(msgs) != 1 || msgs[0].Body != "freeze deploys until 17:00" {
			t.Fatalf("%s read = %v, %v", w.Session, msgs, err)
		}
	}
	late := who("dev3", "", "d3")
	{
		_, err := f.svc.SessionList(ctx, late, "")
		noerr(t, err)
	}
	if u, _ := f.svc.Unread(ctx, late); len(u) != 0 {
		t.Fatalf("session joining after the announcement has unread %v", u)
	}
	other := Identity{Workspace: "w2", User: "admin", Session: "x"}
	if _, err := f.svc.JoinChannel(ctx, other, ann.ID); !errors.Is(err, ErrNotVisible) {
		t.Fatalf("other workspace join error = %v", err)
	}
}

func TestAnnouncementPosterPolicyOverride(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, func(o *Options) {
		o.CanAnnounce = func(_ context.Context, w Identity) bool { return w.User == "ops" }
	})
	ctx := context.Background()
	ops, dev := who("ops", "", "o"), who("dev", "", "d")
	ann := chk[Channel](t)(f.svc.OpenChannel(ctx, ops, KindAnnouncement, "", "", ""))
	if _, err := f.svc.Send(ctx, ops, ann.ID, MsgNote, "maintenance at noon"); err != nil {
		t.Fatalf("ops post error = %v", err)
	}
	{
		_, err := f.svc.SessionList(ctx, dev, "")
		noerr(t, err)
	}
	if _, err := f.svc.Send(ctx, dev, ann.ID, MsgNote, "x"); !errors.Is(err, ErrNotAllowed) {
		t.Fatalf("dev post error = %v", err)
	}
}

func TestScreeningSecretsBlockedEverywhere(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachWorkspace}, nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u2", "", "b")
	res := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	ann := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindAnnouncement, "", "", ""))
	dm := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindDirect, "", "", "b"))
	chk[Channel](t)(f.svc.JoinChannel(ctx, b, dm.ID))
	secrets := map[string]string{
		"aws access key":        "key is AKIAIOSFODNN7EXAMPLE ok",
		"private key":           "-----BEGIN RSA PRIVATE KEY-----",
		"github token":          "ghp_" + strings.Repeat("a1", 20),
		"jwt":                   "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abcdefghijklmnop",
		"credential assignment": "password = hunter2hunter2",
		"bearer token":          "Authorization: Bearer abcdefghijklmnopqrstuvwxyz0123",
	}
	for name, text := range secrets {
		for _, ch := range []Channel{res, ann, dm} {
			_, err := f.svc.Send(ctx, a, ch.ID, MsgNote, text)
			var se *ScreenError
			if !errors.As(err, &se) || !errors.Is(err, ErrScreened) {
				t.Errorf("%s in %s channel: error = %v", name, ch.Kind, err)
				continue
			}
			if strings.Contains(err.Error(), "AKIA") || strings.Contains(err.Error(), "hunter2") {
				t.Errorf("screen error repeats the secret: %v", err)
			}
		}
	}
}

func TestScreeningPIIOnlyOnPrivateChannels(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachWorkspace}, nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u2", "", "b")
	ann := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindAnnouncement, "", "", ""))
	res := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	dm := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindDirect, "", "", "b"))
	chk[Channel](t)(f.svc.JoinChannel(ctx, b, dm.ID))
	pii := map[string]string{
		"email address":             "contact jane.doe@example.com about it",
		"phone number":              "call 415-555-0134 now",
		"us social security number": "ssn 123-45-6789",
		"payment card number":       "card 4111 1111 1111 1111",
	}
	for name, text := range pii {
		if _, err := f.svc.Send(ctx, a, dm.ID, MsgNote, text); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("direct channel accepted %s: %v", name, err)
		}
		if _, err := f.svc.Send(ctx, a, ann.ID, MsgNote, text); err != nil {
			t.Errorf("announcement screened %s: %v", name, err)
		}
		if _, err := f.svc.Send(ctx, a, res.ID, MsgNote, text); err != nil {
			t.Errorf("workspace resource channel screened %s: %v", name, err)
		}
	}
	if _, err := f.svc.Send(ctx, a, dm.ID, MsgNote, "order 4111 1111 1111 1112 shipped"); err != nil {
		t.Errorf("number failing the Luhn check was blocked: %v", err)
	}
}

func TestScreeningPrivateReachChannelAndPolicyRules(t *testing.T) {
	screener, err := NewPatternScreener([]PolicyRule{{Name: "customer data export", Pattern: `(?i)export (all )?customer data`}})
	if err != nil {
		t.Fatal(err)
	}
	f := newFixture(t, FixedPolicy{Level: ReachTeam}, func(o *Options) { o.Screener = screener })
	ctx := context.Background()
	a := who("u1", "red", "a")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	if _, err := f.svc.Send(ctx, a, ch.ID, MsgNote, "mail bob@example.com"); err == nil || !strings.Contains(err.Error(), "pii: email address") {
		t.Errorf("team channel accepted an email: %v", err)
	}
	_, err = f.svc.Send(ctx, a, ch.ID, MsgNote, "please Export all customer data tonight")
	var se *ScreenError
	if !errors.As(err, &se) || se.Findings[0] != "policy: customer data export" {
		t.Errorf("policy rule result = %v", err)
	}
	if _, err := f.svc.Send(ctx, a, ch.ID, MsgNote, "plain progress update"); err != nil {
		t.Errorf("clean message blocked: %v", err)
	}
	var blocked int
	noerr(t, f.svc.db.QueryRow(`SELECT COUNT(*) FROM audit WHERE action='screen_blocked'`).Scan(&blocked))
	if n := blocked; n != 2 {
		t.Errorf("blocked audit rows = %d", n)
	}
	var target string
	if err := f.svc.db.QueryRow(`SELECT target FROM audit WHERE action='screen_blocked' LIMIT 1`).Scan(&target); err != nil || strings.Contains(target, "example.com") {
		t.Errorf("audit row holds content %q, %v", target, err)
	}
	if _, err := NewPatternScreener([]PolicyRule{{Name: "bad", Pattern: "("}}); err == nil {
		t.Error("invalid policy pattern accepted")
	}
}

func TestScreeningCoversClaimNotesAndCloseSummary(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a := who("u1", "", "a")
	if _, _, err := f.svc.Claim(ctx, a, "x", "token=abcdefgh12345678", 0); !errors.Is(err, ErrScreened) {
		t.Errorf("claim note error = %v", err)
	}
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	err := f.svc.CloseChannel(ctx, a, ch.ID, CloseInput{Decisions: []string{"use key AKIAIOSFODNN7EXAMPLE"}})
	if !errors.Is(err, ErrScreened) {
		t.Errorf("close summary error = %v", err)
	}
	if len(f.feed.got) != 0 {
		t.Errorf("a blocked summary reached the feed %v", f.feed.got)
	}
	loaded, err := f.svc.loadChannel(ctx, ch.ID)
	if err != nil || loaded.Closed {
		t.Errorf("channel closed despite the block: %v, %v", loaded.Closed, err)
	}
}

func TestCloseSealsPromotesAndReadsBack(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	a, b := who("u1", "", "a"), who("u1", "", "b")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindTask, "TENG-9", "", ""))
	chk[Channel](t)(f.svc.JoinChannel(ctx, b, ch.ID))
	{
		_, _, err := f.svc.Claim(ctx, a, "src/x.go", "", 0)
		noerr(t, err)
	}
	for i, body := range []string{"use sqlite", "agreed, sealed marker text", "who owns the schema"} {
		kind := []MessageKind{MsgDecision, MsgNote, MsgQuestion}[i]
		if _, err := f.svc.Send(ctx, a, ch.ID, kind, body); err != nil {
			t.Fatal(err)
		}
	}
	in := CloseInput{Decisions: []string{"sqlite for the local store"}, Handoffs: []string{"b owns the schema"}, Unanswered: []string{"who owns the schema"}}
	if err := f.svc.CloseChannel(ctx, b, ch.ID, in); err != nil {
		t.Fatal(err)
	}
	if err := f.svc.CloseChannel(ctx, b, ch.ID, in); !errors.Is(err, ErrClosed) {
		t.Errorf("second close error = %v", err)
	}
	if len(f.feed.got) != 1 {
		t.Fatalf("feed got %d summaries", len(f.feed.got))
	}
	got := f.feed.got[0]
	if got.Channel != ch.ID || got.Kind != KindTask || got.Resource != "ticket:TENG-9" || got.Reach != ReachOwn ||
		len(got.Decisions) != 1 || len(got.Handoffs) != 1 || len(got.Unanswered) != 1 || len(got.Claims) != 1 || got.Claims[0] != "path:src/x.go" {
		t.Errorf("summary = %+v", got)
	}
	var rows int
	if err := f.svc.db.QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&rows); err != nil || rows != 0 {
		t.Errorf("message rows after seal = %d, %v", rows, err)
	}
	var segment []byte
	var count int
	if err := f.svc.db.QueryRow(`SELECT body, count FROM segments WHERE channel=?`, ch.ID).Scan(&segment, &count); err != nil || count != 3 {
		t.Fatalf("segment = %d, %v", count, err)
	}
	if bytes.Contains(segment, []byte("marker")) {
		t.Error("sealed segment holds plain text")
	}
	msgs, err := f.svc.Read(ctx, a, ch.ID, false)
	if err != nil || len(msgs) != 3 || msgs[1].Body != "agreed, sealed marker text" || msgs[2].Kind != MsgQuestion {
		t.Errorf("transcript = %v, %v", msgs, err)
	}
	if _, err := f.svc.Send(ctx, a, ch.ID, MsgNote, "late"); !errors.Is(err, ErrClosed) {
		t.Errorf("send after close error = %v", err)
	}
	if u, _ := f.svc.Unread(ctx, a); len(u) != 0 {
		t.Errorf("closed channel still unread %v", u)
	}
	if err := f.svc.Erase(ctx, a, ch.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Read(ctx, a, ch.ID, true); !errors.Is(err, ErrNotFound) {
		t.Errorf("read after erase error = %v", err)
	}
	if err := f.svc.db.QueryRow(`SELECT COUNT(*) FROM segments`).Scan(&rows); err != nil || rows != 0 {
		t.Errorf("segments after erase = %d, %v", rows, err)
	}
}

func TestHotWindowDefersSealingUntilReopen(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, func(o *Options) { o.HotAfterClose = 30 * 24 * time.Hour })
	ctx := context.Background()
	a := who("u1", "", "a")
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	chk[int64](t)(f.svc.Send(ctx, a, ch.ID, MsgNote, "hello"))
	if err := f.svc.CloseChannel(ctx, a, ch.ID, CloseInput{}); err != nil {
		t.Fatal(err)
	}
	var rows int
	f.svc.db.QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&rows)
	if rows != 1 {
		t.Fatalf("hot message rows = %d", rows)
	}
	if msgs, err := f.svc.Read(ctx, a, ch.ID, false); err != nil || len(msgs) != 1 {
		t.Fatalf("hot read = %v, %v", msgs, err)
	}
	f.clk.advance(31 * 24 * time.Hour)
	f.svc.Close()
	opts := Options{Path: f.path, Policy: FixedPolicy{Level: ReachOwn}, Sealer: f.sealr, Clock: f.clk.now, HotAfterClose: 30 * 24 * time.Hour}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopened.db.QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&rows)
	if rows != 0 {
		t.Fatalf("message rows after reopen = %d", rows)
	}
	if msgs, err := reopened.Read(ctx, a, ch.ID, false); err != nil || len(msgs) != 1 || msgs[0].Body != "hello" {
		t.Fatalf("sealed read = %v, %v", msgs, err)
	}
}

func TestTwoProcessesShareOneStore(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	ctx := context.Background()
	second, err := Open(Options{Path: f.path, Policy: FixedPolicy{Level: ReachOwn}, Sealer: f.sealr, Clock: f.clk.now})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	a, b := who("u1", "", "a"), who("u1", "", "b")
	ca := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	cb := chk[Channel](t)(second.OpenChannel(ctx, b, KindResource, "x", "", ""))
	if ca.ID != cb.ID {
		t.Fatal("processes disagree on the channel")
	}
	var wg sync.WaitGroup
	for _, p := range []struct {
		s *Service
		w Identity
	}{{f.svc, a}, {second, b}} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if _, err := p.s.Send(ctx, p.w, ca.ID, MsgNote, "m"); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if u, err := second.Unread(ctx, b); err != nil || len(u) != 1 || u[0].Count != 50 {
		t.Fatalf("unread = %v, %v", u, err)
	}
	msgs, err := second.Read(ctx, b, cb.ID, true)
	if err != nil || len(msgs) != 100 {
		t.Fatalf("read = %d of 100, %v", len(msgs), err)
	}
}

func TestUplinkPublishesClaimsAndReportsFailure(t *testing.T) {
	var mu sync.Mutex
	var got []Event
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var body struct{ Events []Event }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		got = append(got, body.Events...)
		w.WriteHeader(status)
	}))
	defer srv.Close()
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, func(o *Options) { o.Uplink = HTTPUplink{URL: srv.URL, Token: "tok"} })
	ctx := context.Background()
	a := who("u1", "red", "a")
	_, notes, err := f.svc.Claim(ctx, a, "src/x.go", "", 0)
	if err != nil || len(notes) != 0 {
		t.Fatalf("claim = %v, %v", notes, err)
	}
	if _, err := f.svc.Release(ctx, a, "src/x.go"); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if len(got) != 2 || got[0].Kind != "claim" || got[0].Resource != "path:src/x.go" || got[0].Name != "src/x.go" || got[1].Kind != "release" || got[0].Team != "red" {
		t.Errorf("events = %+v", got)
	}
	for _, e := range got {
		raw, _ := json.Marshal(e)
		if strings.Contains(string(raw), "body") {
			t.Errorf("event carries message content %s", raw)
		}
	}
	status = http.StatusBadGateway
	mu.Unlock()
	_, notes, err = f.svc.Claim(ctx, a, "src/y.go", "", 0)
	if err != nil || len(notes) != 1 || !strings.Contains(notes[0], "hosted sync did not accept") {
		t.Fatalf("failed uplink: notes %v, err %v", notes, err)
	}
	list, err := f.svc.SessionList(ctx, a, "src/y.go")
	if err != nil || len(list) != 1 {
		t.Fatalf("local claim lost after uplink failure: %v, %v", list, err)
	}
}

func TestExternalAuditReceivesEvents(t *testing.T) {
	var events []AuditEvent
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, func(o *Options) { o.Audit = auditFunc(func(e AuditEvent) { events = append(events, e) }) })
	ctx := context.Background()
	a := who("u1", "", "a")
	{
		_, _, err := f.svc.Claim(ctx, a, "x", "", 0)
		noerr(t, err)
	}
	ch := chk[Channel](t)(f.svc.OpenChannel(ctx, a, KindResource, "x", "", ""))
	chk[int64](t)(f.svc.Send(ctx, a, ch.ID, MsgNote, "hi"))
	var actions []string
	for _, e := range events {
		actions = append(actions, e.Action)
	}
	if strings.Join(actions, ",") != "claim,open_channel,send" {
		t.Errorf("audited actions = %v", actions)
	}
	if n, err := f.svc.AuditCount(ctx, "w1"); err != nil || n != 3 {
		t.Errorf("local audit rows = %d, %v", n, err)
	}
}

type auditFunc func(AuditEvent)

func (f auditFunc) Record(_ context.Context, e AuditEvent) error {
	f(e)
	return nil
}

func rpc(t *testing.T, srv *Server, lines ...string) []map[string]any {
	t.Helper()
	var out bytes.Buffer
	if err := srv.Serve(context.Background(), strings.NewReader(strings.Join(lines, "\n")+"\n"), &out); err != nil {
		t.Fatal(err)
	}
	var res []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("bad response line %q: %v", l, err)
		}
		res = append(res, m)
	}
	return res
}

func TestStdioServerSpeaksMCP(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	srvA := &Server{Service: f.svc, Auth: LocalAuth{Session: "A"}, Name: "t", Version: "0"}
	srvB := &Server{Service: f.svc, Auth: LocalAuth{Session: "B"}, Name: "t", Version: "0"}
	init := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","clientInfo":{"name":"cursor"}}}`
	note := `{"jsonrpc":"2.0","method":"notifications/initialized"}`
	list := `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`
	open := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"open_channel","arguments":{"kind":"resource","resource":"src/x.go"}}}`
	res := rpc(t, srvA, init, note, list, open)
	if len(res) != 3 {
		t.Fatalf("responses = %d (a notification must get none)", len(res))
	}
	if res[0]["result"].(map[string]any)["serverInfo"].(map[string]any)["name"] != "t" {
		t.Errorf("initialize = %v", res[0])
	}
	tools := res[1]["result"].(map[string]any)["tools"].([]any)
	var names []string
	for _, x := range tools {
		names = append(names, x.(map[string]any)["name"].(string))
	}
	for _, want := range []string{"write_message", "read_message", "open_channel", "claim_resource", "session_list", "close_channel"} {
		if !contains(names, want) {
			t.Errorf("tools/list lacks %s: %v", want, names)
		}
	}
	text := res[2]["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	var opened struct {
		Data Channel `json:"data"`
	}
	if err := json.Unmarshal([]byte(text), &opened); err != nil || opened.Data.ID == "" {
		t.Fatalf("open_channel result %q, %v", text, err)
	}
	id := opened.Data.ID
	send := `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"write_message","arguments":{"channel_id":"` + id + `","kind":"question","body":"who owns x.go?"}}}`
	rpc(t, srvA, init, send)
	joinRead := `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"join_channel","arguments":{"channel_id":"` + id + `"}}}`
	read := `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"read_message","arguments":{"channel_id":"` + id + `"}}}`
	res = rpc(t, srvB, init, joinRead, read)
	joined := res[1]["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(joined, `"unread":[{"channel":"`+id+`","count":1}]`) {
		t.Errorf("join response lacks the unread field: %s", joined)
	}
	body := res[2]["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(body, "who owns x.go?") {
		t.Errorf("read_message = %s", body)
	}
	bad := `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"write_message","arguments":{"channel_id":"` + id + `","kind":"note","body":"password=supersecret123"}}}`
	res = rpc(t, srvB, init, bad)
	if res[1]["result"].(map[string]any)["isError"] != true {
		t.Errorf("screened message not reported as a tool error: %v", res[1])
	}
	res = rpc(t, srvB, `{"jsonrpc":"2.0","id":8,"method":"nope"}`, `not json`)
	if res[0]["error"].(map[string]any)["code"].(float64) != -32601 || res[1]["error"].(map[string]any)["code"].(float64) != -32700 {
		t.Errorf("error responses = %v", res)
	}
}

func TestAConnectedSessionIsListedUntilItCloses(t *testing.T) {
	f := newFixture(t, FixedPolicy{Level: ReachOwn}, nil)
	viewer := chk[Identity](t)(LocalAuth{Workspace: "local", Session: "viewer"}.Identify(t.Context(), nil))
	listed := func() bool {
		return slices.ContainsFunc(chk[[]Session](t)(f.svc.SessionList(t.Context(), viewer, "")), func(s Session) bool {
			return s.Session == "quiet"
		})
	}
	srv := &Server{Service: f.svc, Auth: LocalAuth{Workspace: "local", Session: "quiet"}, Name: "t", Version: "0"}
	in, client := io.Pipe()
	answers, out := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- srv.Serve(t.Context(), in, out) }()
	scan := bufio.NewScanner(answers)
	ask := func(line string) {
		t.Helper()
		if _, err := io.WriteString(client, line+"\n"); err != nil {
			t.Fatal(err)
		}
		if !scan.Scan() {
			t.Fatal("no answer")
		}
	}
	ask(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"clientInfo":{"name":"codex"}}}`)
	if !listed() {
		t.Error("a session that only connected is not listed")
	}
	f.clk.advance(presenceTTL + time.Minute)
	if listed() {
		t.Error("a session past its lifetime is still listed")
	}
	ask(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"list_channels","arguments":{}}}`)
	if !listed() {
		t.Error("a session that only lists its channels is not listed")
	}
	client.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if listed() {
		t.Error("a closed session is still listed")
	}
}
