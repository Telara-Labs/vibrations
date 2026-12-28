package coordination

import (
	"context"
	"time"
)

type Store interface {
	Touch(ctx context.Context, who Identity, at time.Time) error
	Session(ctx context.Context, workspace, session string, since time.Time) (Identity, bool, error)
	Sessions(ctx context.Context, workspace string, since, now time.Time) ([]SessionRecord, error)

	Claim(ctx context.Context, c ClaimRecord, now time.Time, audit AuditEvent) error
	Release(ctx context.Context, who Identity, resource string, audit AuditEvent) (bool, error)
	Claims(ctx context.Context, workspace, resource string, now time.Time) ([]ClaimRecord, error)
	MarkNoted(ctx context.Context, who Identity, peer, resource string) (bool, error)

	OpenChannel(ctx context.Context, c ChannelRecord, audit AuditEvent) (ChannelRecord, error)
	Channel(ctx context.Context, workspace, id string) (ChannelRecord, error)
	OpenChannels(ctx context.Context, workspace string) ([]ChannelRecord, error)
	Join(ctx context.Context, workspace, channel string, members []Identity, at time.Time, audit *AuditEvent) error
	Member(ctx context.Context, workspace, channel, session string) (MemberRecord, bool, error)
	Members(ctx context.Context, workspace, channel string) ([]MemberRecord, error)
	MemberClaims(ctx context.Context, workspace, channel string) ([]string, error)

	AppendMessage(ctx context.Context, m MessageRecord, limit int, audit AuditEvent) (int64, error)
	Messages(ctx context.Context, workspace, channel string, after int64, limit int) ([]MessageRecord, error)
	MarkRead(ctx context.Context, workspace, channel, session string, upTo int64) error
	Unread(ctx context.Context, workspace, session string) ([]UnreadRecord, error)

	CloseChannel(ctx context.Context, workspace, channel string, at time.Time, audit AuditEvent) error
	Seal(ctx context.Context, workspace, channel string, s Segment) error
	Segment(ctx context.Context, workspace, channel string) (Segment, error)
	Erase(ctx context.Context, workspace, channel string, audit AuditEvent) error

	Audit(ctx context.Context, e AuditEvent) error
	Close() error
}

type SessionRecord struct {
	Identity
	Seen   time.Time
	Claims []string
}

type ClaimRecord struct {
	Holder   Identity
	Resource string
	Note     string
	Expires  time.Time
}

type ChannelRecord struct {
	ID        string
	Key       string
	Workspace string
	Kind      Kind
	Resource  string
	Name      string
	Reach     Reach
	Owner     Identity
	Pair      []string
	Created   time.Time
	Active    time.Time
	ClosedAt  time.Time
	Sealed    bool
}

func (c ChannelRecord) Closed() bool { return !c.ClosedAt.IsZero() }

func (c ChannelRecord) view() Channel {
	return Channel{ID: c.ID, Kind: c.Kind, Resource: c.Resource, Name: c.Name, Reach: c.Reach,
		Owner: c.Owner.User, Created: c.Created, Closed: c.Closed()}
}

type MemberRecord struct {
	Identity
	LastRead int64
}

type MessageRecord struct {
	ID        int64
	Workspace string
	Channel   string
	Author    Identity
	Kind      MessageKind
	Body      []byte
	At        time.Time
}

type UnreadRecord struct {
	Channel ChannelRecord
	Author  Identity
	Count   int
}

type Segment struct {
	Body  []byte
	Count int
}
