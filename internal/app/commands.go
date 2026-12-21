package app

import (
	"context"
	"fmt"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/armitageee/kmaniac/internal/clipboard"
	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/consume"
	"github.com/armitageee/kmaniac/internal/decode"
	"github.com/armitageee/kmaniac/internal/kafka"
	"github.com/armitageee/kmaniac/internal/sr"
)

type sessionOpenedMsg struct {
	session *Session
	err     error
}

type topicsLoadedMsg struct {
	sessionID int
	topics    []kafka.TopicInfo
	err       error
}

type detailsLoadedMsg struct {
	sessionID int
	details   *kafka.TopicDetails
	forEdit   bool
	err       error
}

type mutationDoneMsg struct {
	sessionID int
	action    string
	err       error
}

type streamStartedMsg struct {
	sessionID int
	stream    *consume.Stream
	spec      consume.Spec
	err       error
}

type recordsMsg struct {
	sessionID int
	stream    *consume.Stream
	records   []decode.Record
	ended     bool
}

type copyResultMsg struct {
	err error
}

type detailRenderedMsg struct {
	sessionID int
	topic     string
	partition int32
	offset    int64
	format    decode.Format
	result    decode.Result
}

type streamErrorMsg struct {
	sessionID int
	stream    *consume.Stream
	err       error
}

type streamEndedMsg struct {
	sessionID int
	stream    *consume.Stream
}

type fetchMode uint8

const (
	fetchRecent fetchMode = iota
	fetchEarliest
	fetchOlder
	fetchNewer
	fetchAtOffset
	fetchFromTimestamp
)

type messagesFetchedMsg struct {
	sessionID     int
	mode          fetchMode
	records       []decode.Record
	ranges        map[int32]consume.OffsetRange
	targetOffset  int64
	targetPart    *int32
	targetTime    time.Time
	hasTargetTime bool
	err           error
}

type schemasLoadedMsg struct {
	sessionID int
	subjects  []string
	err       error
}

type schemaDetailLoadedMsg struct {
	sessionID int
	schema    *sr.SubjectSchema
	err       error
}

type aclsLoadedMsg struct {
	sessionID int
	acls      []kafka.ACL
	err       error
}

type produceDoneMsg struct {
	sessionID int
	topic     string
	sent      int
	err       error
}

func openSessionCmd(cfg *config.Config, contextName string, id int) tea.Cmd {
	return func() tea.Msg {
		session, err := buildSession(cfg, contextName, id)
		return sessionOpenedMsg{session: session, err: err}
	}
}

func loadTopicsCmd(session *Session) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		topics, err := session.Service.ListTopics(ctx)
		return topicsLoadedMsg{sessionID: session.ID, topics: topics, err: err}
	}
}

func describeTopicCmd(session *Session, name string, forEdit bool) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		details, err := session.Service.DescribeTopic(ctx, name)
		return detailsLoadedMsg{sessionID: session.ID, details: &details, forEdit: forEdit, err: err}
	}
}

func createTopicCmd(session *Session, info kafka.TopicInfo, configs map[string]string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err := session.Service.CreateTopic(ctx, info, configs)
		return mutationDoneMsg{sessionID: session.ID, action: "create", err: err}
	}
}

func updateTopicCmd(session *Session, details kafka.TopicDetails, partitions int32, changes map[string]string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		_, err := session.Service.UpdateTopic(ctx, details, partitions, changes)
		return mutationDoneMsg{sessionID: session.ID, action: "update", err: err}
	}
}

func deleteTopicCmd(session *Session, name string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err := session.Service.DeleteTopic(ctx, name)
		return mutationDoneMsg{sessionID: session.ID, action: "delete", err: err}
	}
}

func startStreamCmd(session *Session, spec consume.Spec) tea.Cmd {
	return func() tea.Msg {
		stream, err := session.Service.StartStream(spec)
		return streamStartedMsg{sessionID: session.ID, stream: stream, spec: spec, err: err}
	}
}

func waitStreamCmd(session *Session, stream *consume.Stream) tea.Cmd {
	return func() tea.Msg {
		select {
		case record, ok := <-stream.Messages:
			if !ok {
				return streamEndedMsg{sessionID: session.ID, stream: stream}
			}
			records := []decode.Record{record}
			for len(records) < maxStreamBatch {
				select {
				case next, ok := <-stream.Messages:
					if !ok {
						return recordsMsg{sessionID: session.ID, stream: stream, records: records, ended: true}
					}
					records = append(records, next)
				default:
					return recordsMsg{sessionID: session.ID, stream: stream, records: records}
				}
			}
			return recordsMsg{sessionID: session.ID, stream: stream, records: records}
		case err, ok := <-stream.Errors:
			if !ok {
				return streamEndedMsg{sessionID: session.ID, stream: stream}
			}
			return streamErrorMsg{sessionID: session.ID, stream: stream, err: err}
		}
	}
}

func fetchMessagesCmd(session *Session, mode fetchMode, offsetArg int64, partitionArg *int32, tsArg time.Time) tea.Cmd {
	sessionID := session.ID
	service := session.Service
	topic := session.SelectedTopic
	loaded := cloneRanges(session.LoadedRanges)
	limit := maxSessionRecords
	return func() tea.Msg {
		msg := messagesFetchedMsg{
			sessionID:     sessionID,
			mode:          mode,
			targetOffset:  offsetArg,
			targetPart:    partitionArg,
			targetTime:    tsArg,
			hasTargetTime: mode == fetchFromTimestamp,
		}
		if service == nil {
			msg.err = fmt.Errorf("kafka service is not initialized")
			return msg
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		var (
			result kafka.FetchResult
			err    error
		)
		switch mode {
		case fetchRecent:
			result, err = service.FetchRecent(ctx, topic, limit)
		case fetchEarliest:
			result, err = service.FetchEarliest(ctx, topic, limit)
		case fetchOlder:
			result, err = service.FetchOlder(ctx, topic, loaded, limit)
		case fetchNewer:
			result, err = service.FetchNewer(ctx, topic, loaded, limit)
		case fetchAtOffset:
			result, err = service.FetchAtOffset(ctx, topic, partitionArg, offsetArg, limit)
		case fetchFromTimestamp:
			result, err = service.FetchFromTimestamp(ctx, topic, tsArg, limit)
		}
		if err != nil {
			msg.err = err
			return msg
		}
		msg.records = result.Records
		msg.ranges = result.Ranges
		return msg
	}
}

func copyCmd(text string) tea.Cmd {
	return func() tea.Msg {
		return copyResultMsg{err: clipboard.Copy(text)}
	}
}

func renderDetailCmd(session *Session, record decode.Record, format decode.Format) tea.Cmd {
	sessionID := session.ID
	renderer := session.Renderer
	return func() tea.Msg {
		msg := detailRenderedMsg{
			sessionID: sessionID,
			topic:     record.Topic,
			partition: record.Partition,
			offset:    record.Offset,
			format:    format,
		}
		if renderer == nil {
			msg.result = decode.Result{Format: format, Err: fmt.Errorf("decoder is not initialized")}
			return msg
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		msg.result = renderer.Render(ctx, decode.Input{
			Record: record,
			Part:   decode.Value,
			Format: format,
		})
		return msg
	}
}

func loadSchemasCmd(session *Session) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		subjects, err := session.SR.Subjects(ctx)
		return schemasLoadedMsg{sessionID: session.ID, subjects: subjects, err: err}
	}
}

func loadSchemaDetailCmd(session *Session, subject string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		schema, err := session.SR.SubjectLatest(ctx, subject)
		return schemaDetailLoadedMsg{sessionID: session.ID, schema: schema, err: err}
	}
}

func loadACLsCmd(session *Session) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		acls, err := session.Service.ListACLs(ctx)
		return aclsLoadedMsg{sessionID: session.ID, acls: acls, err: err}
	}
}

func produceCmd(session *Session, topic string, partition *int32, messages []kafka.OutboundMessage, interval time.Duration) tea.Cmd {
	sessionID := session.ID
	service := session.Service
	timeout := 60*time.Second + interval*time.Duration(len(messages))
	return func() tea.Msg {
		msg := produceDoneMsg{sessionID: sessionID, topic: topic}
		if service == nil {
			msg.err = fmt.Errorf("kafka service is not initialized")
			return msg
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		msg.sent, msg.err = service.Produce(ctx, topic, partition, interval, messages)
		return msg
	}
}
