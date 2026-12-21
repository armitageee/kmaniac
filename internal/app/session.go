package app

import (
	"sort"
	"strings"
	"time"

	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/consume"
	"github.com/armitageee/kmaniac/internal/decode"
	"github.com/armitageee/kmaniac/internal/kafka"
	"github.com/armitageee/kmaniac/internal/sr"
)

const (
	maxSessionRecords = 500
	maxLoadedRecords  = 5000
	maxStreamBatch    = 100
)

type screen uint8

const (
	screenTopics screen = iota
	screenMessages
	screenTopicDetails
	screenSchemas
	screenSchemaDetails
	screenACLs
)

type Session struct {
	ID            int
	ContextName   string
	Service       *kafka.Service
	Renderer      *decode.Renderer
	SR            *sr.Registry
	Screen        screen
	Topics        []kafka.TopicInfo
	TopicCursor   int
	TopicFilter   string
	Filtering     bool
	FilterTarget  string
	Details       *kafka.TopicDetails
	SelectedTopic string
	Messages      []decode.Record
	MessageCursor int
	MessageFilter string
	Stream        *consume.Stream
	Start         consume.Spec
	LoadedRanges  map[int32]consume.OffsetRange
	LoadingMore   bool
	DetailRecord  *decode.Record
	DetailFormat  decode.Format
	DetailResult  decode.Result
	DetailLoading bool
	DetailScroll  int
	Schemas       []string
	SchemaCursor  int
	SchemaDetail  *sr.SubjectSchema
	ACLs          []kafka.ACL
	ACLCursor     int
	ACLFilter     string
	Status        string
	Err           error
	Loading       bool
}

func (s *Session) Close() {
	if s.Stream != nil {
		s.Stream.Close()
		s.Stream = nil
	}
	if s.Service != nil {
		_ = s.Service.Close()
		s.Service = nil
	}
}

func (s *Session) Live() bool {
	return s.Stream != nil
}

func (s *Session) appendRecords(records []decode.Record) {
	if len(records) == 0 {
		return
	}
	seen := make(map[recordID]struct{}, len(s.Messages))
	for _, record := range s.Messages {
		seen[recordID{partition: record.Partition, offset: record.Offset}] = struct{}{}
	}
	fresh := make([]decode.Record, 0, len(records))
	for _, record := range records {
		id := recordID{partition: record.Partition, offset: record.Offset}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		fresh = append(fresh, record)
		if s.LoadedRanges != nil {
			if r, ok := s.LoadedRanges[record.Partition]; ok && record.Offset >= r.End {
				r.End = record.Offset + 1
				s.LoadedRanges[record.Partition] = r
			}
		}
	}
	if len(fresh) == 0 {
		return
	}
	wasAtTop := s.MessageCursor == 0
	s.Messages = append(s.Messages, fresh...)
	dropped := 0
	if excess := len(s.Messages) - maxSessionRecords; excess > 0 && len(s.Messages) >= maxSessionRecords+maxStreamBatch {
		dropped = excess
		copy(s.Messages, s.Messages[dropped:])
		clear(s.Messages[len(s.Messages)-dropped:])
		s.Messages = s.Messages[:len(s.Messages)-dropped]
	}
	if wasAtTop {
		s.MessageCursor = 0
	} else {
		s.MessageCursor = max(0, s.MessageCursor+len(fresh)-dropped)
	}
}

func (s *Session) replaceMessages(records []decode.Record, ranges map[int32]consume.OffsetRange) {
	s.Messages = append([]decode.Record(nil), records...)
	sortRecords(s.Messages)
	if excess := len(s.Messages) - maxSessionRecords; excess > 0 {
		s.Messages = append([]decode.Record(nil), s.Messages[excess:]...)
	}
	s.LoadedRanges = cloneRanges(ranges)
	s.MessageCursor = 0
}

func (s *Session) selectOffset(partition *int32, offset int64) {
	for i := 0; i < s.messageCount(); i++ {
		record, ok := s.messageAt(i)
		if !ok {
			break
		}
		if partition != nil && record.Partition != *partition {
			continue
		}
		if record.Offset <= offset {
			s.MessageCursor = i
			return
		}
	}
	s.MessageCursor = 0
}

func (s *Session) selectTimestamp(ts time.Time) {
	for i := 0; i < s.messageCount(); i++ {
		record, ok := s.messageAt(i)
		if !ok {
			break
		}
		if !record.Timestamp.After(ts) {
			s.MessageCursor = i
			return
		}
	}
	s.MessageCursor = max(0, s.messageCount()-1)
}

func (s *Session) mergeMessages(records []decode.Record, ranges map[int32]consume.OffsetRange) {
	if len(records) > 0 {
		seen := make(map[recordID]struct{}, len(s.Messages)+len(records))
		for _, record := range s.Messages {
			seen[recordID{partition: record.Partition, offset: record.Offset}] = struct{}{}
		}
		for _, record := range records {
			id := recordID{partition: record.Partition, offset: record.Offset}
			if _, exists := seen[id]; !exists {
				s.Messages = append(s.Messages, record)
			}
		}
		sortRecords(s.Messages)
		if excess := len(s.Messages) - maxLoadedRecords; excess > 0 {
			copy(s.Messages, s.Messages[excess:])
			clear(s.Messages[len(s.Messages)-excess:])
			s.Messages = s.Messages[:len(s.Messages)-excess]
		}
	}
	s.mergeRanges(ranges)
}

func (s *Session) mergeRanges(ranges map[int32]consume.OffsetRange) {
	if s.LoadedRanges == nil {
		s.LoadedRanges = make(map[int32]consume.OffsetRange, len(ranges))
	}
	for p, r := range ranges {
		if existing, ok := s.LoadedRanges[p]; ok {
			s.LoadedRanges[p] = consume.OffsetRange{
				Start: min(existing.Start, r.Start),
				End:   max(existing.End, r.End),
			}
		} else {
			s.LoadedRanges[p] = r
		}
	}
}

func (s *Session) liveResumeOffsets() map[int32]int64 {
	if len(s.LoadedRanges) == 0 {
		return nil
	}
	offsets := make(map[int32]int64, len(s.LoadedRanges))
	for p, r := range s.LoadedRanges {
		offsets[p] = r.End
	}
	return offsets
}

type recordID struct {
	partition int32
	offset    int64
}

func sortRecords(records []decode.Record) {
	sort.Slice(records, func(i, j int) bool {
		if !records[i].Timestamp.Equal(records[j].Timestamp) {
			return records[i].Timestamp.Before(records[j].Timestamp)
		}
		if records[i].Partition != records[j].Partition {
			return records[i].Partition < records[j].Partition
		}
		return records[i].Offset < records[j].Offset
	})
}

func cloneRanges(ranges map[int32]consume.OffsetRange) map[int32]consume.OffsetRange {
	if ranges == nil {
		return nil
	}
	result := make(map[int32]consume.OffsetRange, len(ranges))
	for p, r := range ranges {
		result[p] = r
	}
	return result
}

func (s *Session) visibleTopics() []kafka.TopicInfo {
	if s.TopicFilter == "" {
		return s.Topics
	}
	query := strings.ToLower(s.TopicFilter)
	result := make([]kafka.TopicInfo, 0, len(s.Topics))
	for _, topic := range s.Topics {
		if strings.Contains(strings.ToLower(topic.Name), query) {
			result = append(result, topic)
		}
	}
	return result
}

func (s *Session) visibleACLs() []kafka.ACL {
	if s.ACLFilter == "" {
		return s.ACLs
	}
	query := strings.ToLower(s.ACLFilter)
	result := make([]kafka.ACL, 0, len(s.ACLs))
	for _, acl := range s.ACLs {
		if strings.Contains(strings.ToLower(acl.Principal), query) ||
			strings.Contains(strings.ToLower(acl.ResourceName), query) ||
			strings.Contains(strings.ToLower(acl.Host), query) ||
			strings.Contains(strings.ToLower(acl.Operation), query) {
			result = append(result, acl)
		}
	}
	return result
}

func (s *Session) displayLimit() int {
	if s.Live() {
		return maxSessionRecords
	}
	return maxLoadedRecords
}

func (s *Session) messageCount() int {
	if s.MessageFilter != "" {
		return len(s.visibleMessages())
	}
	return min(len(s.Messages), s.displayLimit())
}

func (s *Session) messageAt(index int) (decode.Record, bool) {
	if s.MessageFilter != "" {
		messages := s.visibleMessages()
		if index < 0 || index >= len(messages) {
			return decode.Record{}, false
		}
		return messages[index], true
	}
	if index < 0 || index >= min(len(s.Messages), s.displayLimit()) {
		return decode.Record{}, false
	}
	return s.Messages[len(s.Messages)-1-index], true
}

func (s *Session) visibleMessages() []decode.Record {
	limit := s.displayLimit()
	total := min(len(s.Messages), limit)
	if s.MessageFilter == "" {
		result := make([]decode.Record, total)
		for i := range total {
			result[i] = s.Messages[len(s.Messages)-1-i]
		}
		return result
	}
	query := strings.ToLower(s.MessageFilter)
	result := make([]decode.Record, 0, min(total, maxSessionRecords))
	for i := len(s.Messages) - 1; i >= 0 && len(result) < limit; i-- {
		record := s.Messages[i]
		if strings.Contains(strings.ToLower(string(record.Key)), query) || strings.Contains(strings.ToLower(string(record.Value)), query) {
			result = append(result, record)
		}
	}
	return result
}

func (s *Session) selectedTopic() (kafka.TopicInfo, bool) {
	topics := s.visibleTopics()
	if len(topics) == 0 || s.TopicCursor < 0 || s.TopicCursor >= len(topics) {
		return kafka.TopicInfo{}, false
	}
	return topics[s.TopicCursor], true
}

func (s *Session) selectedMessage() (decode.Record, bool) {
	return s.messageAt(s.MessageCursor)
}

type Manager struct {
	cfg      *config.Config
	sessions []*Session
	active   int
	nextID   int
}

func NewManager(cfg *config.Config) *Manager {
	return &Manager{cfg: cfg, nextID: 1}
}

func (m *Manager) Open(contextName string) (*Session, error) {
	session, err := buildSession(m.cfg, contextName, m.nextID)
	if err != nil {
		return nil, err
	}
	m.nextID++
	m.sessions = append(m.sessions, session)
	m.active = len(m.sessions) - 1
	return session, nil
}

func buildSession(cfg *config.Config, contextName string, id int) (*Session, error) {
	if contextName == "" {
		contextName = cfg.DefaultContext
	}
	ctx, err := cfg.Context(contextName)
	if err != nil {
		return nil, err
	}
	service, err := kafka.NewService(ctx)
	if err != nil {
		return nil, err
	}
	var (
		registry      *sr.Registry
		schemaDecoder decode.SchemaDecoder
	)
	if ctx.SchemaRegistry != nil {
		client, err := sr.NewClient(*ctx.SchemaRegistry)
		if err != nil {
			_ = service.Close()
			return nil, err
		}
		registry = sr.NewRegistry(client)
		schemaDecoder = registry
	}
	return &Session{
		ID:           id,
		ContextName:  contextName,
		Service:      service,
		Renderer:     decode.NewRenderer(schemaDecoder, ctx.DecoderBindings, ctx.CustomDecoders),
		SR:           registry,
		Screen:       screenTopics,
		DetailFormat: decode.FormatAuto,
		Start:        consume.Spec{Kind: consume.StartRecent, Tail: maxSessionRecords},
	}, nil
}

func (m *Manager) Attach(session *Session) {
	m.sessions = append(m.sessions, session)
	m.active = len(m.sessions) - 1
	if session.ID >= m.nextID {
		m.nextID = session.ID + 1
	}
}

func (m *Manager) Active() *Session {
	if len(m.sessions) == 0 || m.active < 0 || m.active >= len(m.sessions) {
		return nil
	}
	return m.sessions[m.active]
}

func (m *Manager) ByID(id int) *Session {
	for _, session := range m.sessions {
		if session.ID == id {
			return session
		}
	}
	return nil
}

func (m *Manager) List() []*Session {
	return m.sessions
}

func (m *Manager) ActiveIndex() int {
	return m.active
}

func (m *Manager) Next() {
	if len(m.sessions) > 0 {
		m.active = (m.active + 1) % len(m.sessions)
	}
}

func (m *Manager) Previous() {
	if len(m.sessions) > 0 {
		m.active = (m.active - 1 + len(m.sessions)) % len(m.sessions)
	}
}

func (m *Manager) CloseActive() {
	if len(m.sessions) == 0 {
		return
	}
	m.sessions[m.active].Close()
	m.sessions = append(m.sessions[:m.active], m.sessions[m.active+1:]...)
	if m.active >= len(m.sessions) {
		m.active = len(m.sessions) - 1
	}
}

func (m *Manager) CloseAll() {
	for _, session := range m.sessions {
		session.Close()
	}
	m.sessions = nil
	m.active = 0
}
