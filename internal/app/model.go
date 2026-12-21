package app

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/armitageee/kmaniac/internal/clipboard"
	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/consume"
	"github.com/armitageee/kmaniac/internal/decode"
	"github.com/armitageee/kmaniac/internal/kafka"
)

type inputMode uint8

const (
	modeNormal inputMode = iota
	modeCommand
	modePicker
	modeForm
	modeConfirmEdit
	modeDelete
	modeHelp
	modeDetail
	modePrompt
)

type promptKind uint8

const (
	promptOffset promptKind = iota
	promptTimestamp
)

type pendingEdit struct {
	sessionID  int
	details    kafka.TopicDetails
	partitions int32
	changes    map[string]string
	diff       string
}

type Model struct {
	cfg             *config.Config
	manager         *Manager
	width           int
	height          int
	mode            inputMode
	prompt          promptKind
	input           string
	pickerCursor    int
	pickerFilter    string
	form            *Form
	formSessionID   int
	pendingEdit     *pendingEdit
	deleteTopic     string
	deleteSessionID int
	status          string
	autoOpen        bool
	initialContext  string
	nextSessionID   int
}

func NewModel(cfg *config.Config, initialContext string) *Model {
	if initialContext == "" {
		initialContext = cfg.DefaultContext
	}
	model := &Model{
		cfg:            cfg,
		manager:        NewManager(cfg),
		initialContext: initialContext,
		autoOpen:       initialContext != "",
		nextSessionID:  1,
	}
	if model.autoOpen {
		model.nextSessionID = 2
	}
	return model
}

func (m *Model) Init() tea.Cmd {
	if m.autoOpen {
		return openSessionCmd(m.cfg, m.initialContext, 1)
	}
	return nil
}

func (m *Model) Update(message tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := message.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
		return m, nil
	case sessionOpenedMsg:
		if msg.err != nil {
			m.status = msg.err.Error()
			return m, nil
		}
		m.manager.Attach(msg.session)
		msg.session.Loading = true
		m.status = "Connected to " + msg.session.ContextName
		return m, loadTopicsCmd(msg.session)
	case topicsLoadedMsg:
		if session := m.manager.ByID(msg.sessionID); session != nil {
			session.Loading = false
			if msg.err != nil {
				session.Err = msg.err
			} else {
				session.Err = nil
				session.Topics = msg.topics
				clampCursor(&session.TopicCursor, len(session.visibleTopics()))
			}
		}
		return m, nil
	case detailsLoadedMsg:
		session := m.manager.ByID(msg.sessionID)
		if session == nil {
			return m, nil
		}
		session.Loading = false
		if msg.err != nil {
			session.Err = msg.err
			return m, nil
		}
		session.Err = nil
		if msg.forEdit {
			session.Details = msg.details
			m.form = newEditTopicForm(*msg.details)
			m.formSessionID = session.ID
			m.mode = modeForm
		} else {
			session.Details = msg.details
			session.DetailScroll = 0
			session.Screen = screenTopicDetails
		}
		return m, nil
	case mutationDoneMsg:
		session := m.manager.ByID(msg.sessionID)
		if session == nil {
			return m, nil
		}
		session.Loading = false
		if msg.err != nil {
			session.Err = msg.err
			return m, nil
		}
		session.Err = nil
		session.Status = "Topic " + msg.action + " completed"
		session.Screen = screenTopics
		session.Loading = true
		return m, loadTopicsCmd(session)
	case streamStartedMsg:
		session := m.manager.ByID(msg.sessionID)
		if session == nil {
			return m, nil
		}
		session.Loading = false
		if msg.err != nil {
			session.Err = msg.err
			return m, nil
		}
		if session.Screen != screenMessages || session.SelectedTopic != msg.spec.Topic {
			msg.stream.Close()
			return m, nil
		}
		session.Stream = msg.stream
		session.Start = msg.spec
		session.Err = nil
		session.Status = "Live started"
		return m, waitStreamCmd(session, msg.stream)
	case messagesFetchedMsg:
		session := m.manager.ByID(msg.sessionID)
		if session == nil {
			return m, nil
		}
		session.Loading = false
		session.LoadingMore = false
		if msg.err != nil {
			session.Err = msg.err
			return m, nil
		}
		session.Err = nil
		switch msg.mode {
		case fetchRecent, fetchEarliest, fetchAtOffset, fetchFromTimestamp:
			session.replaceMessages(msg.records, msg.ranges)
			if msg.mode == fetchAtOffset && len(msg.records) > 0 {
				session.selectOffset(msg.targetPart, msg.targetOffset)
			} else if msg.hasTargetTime && len(msg.records) > 0 {
				session.selectTimestamp(msg.targetTime)
			}
		case fetchOlder:
			session.mergeMessages(msg.records, msg.ranges)
		case fetchNewer:
			before := session.messageCount()
			session.mergeMessages(msg.records, msg.ranges)
			session.MessageCursor += max(0, session.messageCount()-before)
		}
		if len(msg.records) == 0 {
			session.Status = "No more messages"
		} else {
			session.Status = fmt.Sprintf("Loaded %d messages", session.messageCount())
		}
		return m, nil
	case recordsMsg:
		session := m.manager.ByID(msg.sessionID)
		if session == nil || session.Stream != msg.stream {
			return m, nil
		}
		session.appendRecords(msg.records)
		clampCursor(&session.MessageCursor, session.messageCount())
		if msg.ended {
			session.Stream = nil
			session.Status = "Stream ended"
			return m, nil
		}
		return m, waitStreamCmd(session, msg.stream)
	case copyResultMsg:
		if msg.err != nil {
			m.status = msg.err.Error()
		} else {
			m.status = "Copied to clipboard"
		}
		return m, nil
	case detailRenderedMsg:
		session := m.manager.ByID(msg.sessionID)
		if session == nil || m.mode != modeDetail || session.DetailRecord == nil {
			return m, nil
		}
		record := session.DetailRecord
		if record.Topic != msg.topic || record.Partition != msg.partition || record.Offset != msg.offset || session.DetailFormat != msg.format {
			return m, nil
		}
		session.DetailResult = msg.result
		session.DetailLoading = false
		return m, nil
	case streamErrorMsg:
		session := m.manager.ByID(msg.sessionID)
		if session == nil || session.Stream != msg.stream {
			return m, nil
		}
		session.Err = msg.err
		return m, waitStreamCmd(session, msg.stream)
	case streamEndedMsg:
		session := m.manager.ByID(msg.sessionID)
		if session == nil || session.Stream != msg.stream {
			return m, nil
		}
		session.Stream = nil
		session.Status = "Stream ended"
		return m, nil
	case schemasLoadedMsg:
		if session := m.manager.ByID(msg.sessionID); session != nil {
			session.Loading = false
			if msg.err != nil {
				session.Err = msg.err
			} else {
				session.Err = nil
				session.Schemas = msg.subjects
				clampCursor(&session.SchemaCursor, len(session.Schemas))
			}
		}
		return m, nil
	case schemaDetailLoadedMsg:
		if session := m.manager.ByID(msg.sessionID); session != nil {
			session.Loading = false
			if msg.err != nil {
				session.Err = msg.err
			} else {
				session.Err = nil
				session.SchemaDetail = msg.schema
				session.DetailScroll = 0
				session.Screen = screenSchemaDetails
			}
		}
		return m, nil
	case aclsLoadedMsg:
		if session := m.manager.ByID(msg.sessionID); session != nil {
			session.Loading = false
			if msg.err != nil {
				session.Err = msg.err
			} else {
				session.Err = nil
				session.ACLs = msg.acls
				clampCursor(&session.ACLCursor, len(session.visibleACLs()))
			}
		}
		return m, nil
	case produceDoneMsg:
		if session := m.manager.ByID(msg.sessionID); session != nil {
			session.Loading = false
			if msg.err != nil {
				session.Err = msg.err
			} else {
				session.Err = nil
				session.Status = fmt.Sprintf("Produced %d messages to %s", msg.sent, msg.topic)
			}
		}
		return m, nil
	case tea.KeyPressMsg:
		return m.handleKey(msg)
	}
	return m, nil
}

func (m *Model) handleKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	key := msg.String()
	if key == "ctrl+c" {
		m.manager.CloseAll()
		return m, tea.Quit
	}
	if session := m.manager.Active(); session != nil && session.Filtering {
		return m.handleFilterKey(session, msg)
	}

	if m.mode != modeNormal {
		switch m.mode {
		case modeCommand:
			return m.handleCommandKey(msg)
		case modePicker:
			return m.handlePickerKey(msg)
		case modeForm:
			return m.handleFormKey(msg)
		case modeConfirmEdit:
			return m.handleConfirmEditKey(msg)
		case modeDelete:
			return m.handleDeleteKey(msg)
		case modePrompt:
			return m.handlePromptKey(msg)
		case modeHelp:
			m.mode = modeNormal
			return m, nil
		case modeDetail:
			return m.handleDetailKey(msg)
		}
	}

	switch key {
	case ":":
		m.mode = modeCommand
		m.input = ""
		return m, nil
	case "ctrl+n":
		m.openPicker()
		return m, nil
	case "ctrl+w":
		m.manager.CloseActive()
		m.mode = modeNormal
		return m, nil
	case "ctrl+right", "]":
		m.manager.Next()
		return m, nil
	case "ctrl+left", "[":
		m.manager.Previous()
		return m, nil
	case "?":
		m.mode = modeHelp
		return m, nil
	case "q":
		m.manager.CloseAll()
		return m, tea.Quit
	}

	if key == "esc" {
		return m.handleEscape()
	}
	session := m.manager.Active()
	if session == nil {
		return m, nil
	}
	switch session.Screen {
	case screenTopics:
		return m.handleTopicsKey(session, msg)
	case screenMessages:
		return m.handleMessagesKey(session, msg)
	case screenTopicDetails:
		switch key {
		case "e":
			if session.Details != nil {
				session.Loading = true
				return m, describeTopicCmd(session, session.Details.Name, true)
			}
		case "enter":
			if session.Details != nil {
				return m.openMessages(session, session.Details.Name)
			}
		case "up", "k":
			session.DetailScroll = max(0, session.DetailScroll-1)
		case "down", "j":
			session.DetailScroll++
		case "pgup":
			session.DetailScroll = max(0, session.DetailScroll-10)
		case "pgdown":
			session.DetailScroll += 10
		}
	case screenSchemas:
		return m.handleSchemasKey(session, msg)
	case screenSchemaDetails:
		switch key {
		case "up", "k":
			session.DetailScroll = max(0, session.DetailScroll-1)
		case "down", "j":
			session.DetailScroll++
		}
	case screenACLs:
		return m.handleACLsKey(session, msg)
	}
	return m, nil
}

func (m *Model) handleTopicsKey(session *Session, msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	topics := session.visibleTopics()
	switch msg.String() {
	case "up", "k":
		moveCursor(&session.TopicCursor, -1, len(topics))
	case "down", "j":
		moveCursor(&session.TopicCursor, 1, len(topics))
	case "r":
		session.Loading = true
		return m, loadTopicsCmd(session)
	case "/":
		session.Filtering = true
		session.FilterTarget = "topics"
	case "enter":
		if topic, ok := session.selectedTopic(); ok {
			return m.openMessages(session, topic.Name)
		}
	case "i":
		if topic, ok := session.selectedTopic(); ok {
			session.Loading = true
			return m, describeTopicCmd(session, topic.Name, false)
		}
	case "n":
		m.form = newCreateTopicForm()
		m.formSessionID = session.ID
		m.mode = modeForm
	case "e":
		if topic, ok := session.selectedTopic(); ok {
			session.Loading = true
			return m, describeTopicCmd(session, topic.Name, true)
		}
	case "d":
		if topic, ok := session.selectedTopic(); ok {
			m.deleteTopic = topic.Name
			m.deleteSessionID = session.ID
			m.input = ""
			m.mode = modeDelete
		}
	case "s":
		return m.openSchemas(session)
	case "a":
		return m.openACLs(session)
	case "p":
		if topic, ok := session.selectedTopic(); ok {
			return m.openProduceForm(session, topic.Name)
		}
	}
	return m, nil
}

func (m *Model) handleMessagesKey(session *Session, msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	count := session.messageCount()
	switch msg.String() {
	case "up", "k":
		moveCursor(&session.MessageCursor, -1, count)
	case "down", "j":
		if session.MessageCursor >= count-1 && !session.Live() && session.MessageFilter == "" && !session.Loading && !session.LoadingMore {
			session.LoadingMore = true
			return m, fetchMessagesCmd(session, fetchOlder, 0, nil, time.Time{})
		}
		moveCursor(&session.MessageCursor, 1, count)
	case "pgdown", "ctrl+d":
		if session.Live() || session.MessageFilter != "" {
			moveCursor(&session.MessageCursor, 10, count)
		} else if !session.Loading && !session.LoadingMore {
			session.LoadingMore = true
			return m, fetchMessagesCmd(session, fetchOlder, 0, nil, time.Time{})
		}
	case "pgup", "ctrl+u":
		if !session.Live() && session.MessageFilter == "" && session.MessageCursor == 0 && !session.Loading && !session.LoadingMore {
			session.LoadingMore = true
			return m, fetchMessagesCmd(session, fetchNewer, 0, nil, time.Time{})
		}
		moveCursor(&session.MessageCursor, -10, count)
	case "g", "home":
		if session.Live() {
			session.MessageCursor = 0
		} else if !session.Loading {
			m.stopLive(session)
			session.Loading = true
			return m, fetchMessagesCmd(session, fetchRecent, 0, nil, time.Time{})
		}
	case "G", "end":
		session.MessageCursor = max(0, count-1)
	case "b":
		if !session.Loading {
			m.stopLive(session)
			session.Loading = true
			return m, fetchMessagesCmd(session, fetchEarliest, 0, nil, time.Time{})
		}
	case "r":
		if !session.Loading {
			m.stopLive(session)
			session.Loading = true
			return m, fetchMessagesCmd(session, fetchRecent, 0, nil, time.Time{})
		}
	case "o":
		m.mode = modePrompt
		m.prompt = promptOffset
		m.input = ""
	case "t":
		m.mode = modePrompt
		m.prompt = promptTimestamp
		m.input = ""
	case "/", "space", "l":
		if msg.String() == "/" {
			session.Filtering = true
			session.FilterTarget = "messages"
			return m, nil
		}
		if session.Live() {
			m.stopLive(session)
			session.Status = "Live stopped"
			return m, nil
		}
		spec := consume.Spec{
			Topic:      session.SelectedTopic,
			Kind:       consume.StartLatest,
			Offsets:    session.liveResumeOffsets(),
			Partitions: sortedRangePartitions(session.LoadedRanges),
		}
		session.Loading = true
		session.Err = nil
		return m, startStreamCmd(session, spec)
	case "p":
		return m.openProduceForm(session, session.SelectedTopic)
	case "enter", "d":
		if record, ok := session.selectedMessage(); ok {
			m.mode = modeDetail
			return m, m.requestDetail(session, record, decode.FormatAuto)
		}
	case "y":
		if record, ok := session.selectedMessage(); ok {
			m.status = "Copying…"
			return m, copyCmd(string(record.Value))
		}
	}
	return m, nil
}

func (m *Model) handleSchemasKey(session *Session, msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "up", "k":
		moveCursor(&session.SchemaCursor, -1, len(session.Schemas))
	case "down", "j":
		moveCursor(&session.SchemaCursor, 1, len(session.Schemas))
	case "r":
		session.Loading = true
		return m, loadSchemasCmd(session)
	case "enter":
		if len(session.Schemas) > 0 && session.SchemaCursor >= 0 && session.SchemaCursor < len(session.Schemas) {
			session.Loading = true
			return m, loadSchemaDetailCmd(session, session.Schemas[session.SchemaCursor])
		}
	}
	return m, nil
}

func (m *Model) handleACLsKey(session *Session, msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	acls := session.visibleACLs()
	switch msg.String() {
	case "up", "k":
		moveCursor(&session.ACLCursor, -1, len(acls))
	case "down", "j":
		moveCursor(&session.ACLCursor, 1, len(acls))
	case "r":
		session.Loading = true
		return m, loadACLsCmd(session)
	case "/":
		session.Filtering = true
		session.FilterTarget = "acls"
	}
	return m, nil
}

func (m *Model) handlePromptKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	session := m.manager.Active()
	switch msg.String() {
	case "esc":
		m.mode = modeNormal
		m.input = ""
	case "enter":
		input := strings.TrimSpace(m.input)
		m.mode = modeNormal
		m.input = ""
		if session == nil || session.Screen != screenMessages || input == "" {
			return m, nil
		}
		m.stopLive(session)
		session.Loading = true
		session.Err = nil
		if m.prompt == promptOffset {
			offset, partition, err := parseOffsetJump(input)
			if err != nil {
				session.Loading = false
				m.status = err.Error()
				return m, nil
			}
			return m, fetchMessagesCmd(session, fetchAtOffset, offset, partition, time.Time{})
		}
		ts, err := parseTimestampJump(input)
		if err != nil {
			session.Loading = false
			m.status = err.Error()
			return m, nil
		}
		return m, fetchMessagesCmd(session, fetchFromTimestamp, 0, nil, ts)
	case "backspace":
		runes := []rune(m.input)
		if len(runes) > 0 {
			m.input = string(runes[:len(runes)-1])
		}
	default:
		if text := msg.Key().Text; text != "" {
			m.input += text
		}
	}
	return m, nil
}

func parseOffsetJump(input string) (int64, *int32, error) {
	partStr, offsetStr, hasPartition := strings.Cut(input, ":")
	if !hasPartition {
		offset, err := strconv.ParseInt(strings.TrimSpace(input), 10, 64)
		if err != nil || offset < 0 {
			return 0, nil, fmt.Errorf("offset must be a non-negative integer or <partition>:<offset>")
		}
		return offset, nil, nil
	}
	partition64, err := strconv.ParseInt(strings.TrimSpace(partStr), 10, 32)
	if err != nil || partition64 < 0 {
		return 0, nil, fmt.Errorf("partition must be a non-negative integer")
	}
	offset, err := strconv.ParseInt(strings.TrimSpace(offsetStr), 10, 64)
	if err != nil || offset < 0 {
		return 0, nil, fmt.Errorf("offset must be a non-negative integer")
	}
	partition := int32(partition64)
	return offset, &partition, nil
}

func parseTimestampJump(input string) (time.Time, error) {
	if millis, err := strconv.ParseInt(input, 10, 64); err == nil && millis > 0 {
		if millis < 1_000_000_000_000 {
			return time.Unix(millis, 0), nil
		}
		return time.UnixMilli(millis), nil
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05", "2006-01-02T15:04:05"} {
		if ts, err := time.ParseInLocation(layout, input, time.Local); err == nil {
			return ts, nil
		}
	}
	return time.Time{}, fmt.Errorf("timestamp must be Unix ms/seconds, RFC3339 or 2006-01-02 15:04:05")
}

func (m *Model) stopLive(session *Session) {
	if session.Stream != nil {
		session.Stream.Close()
		session.Stream = nil
	}
}

func sortedRangePartitions(ranges map[int32]consume.OffsetRange) []int32 {
	if len(ranges) == 0 {
		return nil
	}
	partitions := make([]int32, 0, len(ranges))
	for p := range ranges {
		partitions = append(partitions, p)
	}
	sort.Slice(partitions, func(i, j int) bool { return partitions[i] < partitions[j] })
	return partitions
}

func (m *Model) handleDetailKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	session := m.manager.Active()
	if session == nil || session.DetailRecord == nil {
		m.mode = modeNormal
		return m, nil
	}
	switch msg.String() {
	case "esc":
		m.mode = modeNormal
	case "f":
		format := decode.NextFormat(session.DetailFormat, session.SR != nil)
		return m, m.requestDetail(session, *session.DetailRecord, format)
	case "up", "k":
		session.DetailScroll = max(0, session.DetailScroll-1)
	case "down", "j":
		session.DetailScroll++
	case "pgup":
		session.DetailScroll = max(0, session.DetailScroll-10)
	case "pgdown":
		session.DetailScroll += 10
	case "y":
		if session.DetailLoading {
			m.status = "Still decoding…"
			return m, nil
		}
		m.status = "Copying…"
		return m, copyCmd(session.DetailResult.Text)
	case "Y":
		m.status = "Copying…"
		return m, copyCmd(string(session.DetailRecord.Value))
	case "x":
		m.status = "Copying…"
		return m, copyCmd(string(session.DetailRecord.Key))
	case "w":
		if session.DetailLoading {
			m.status = "Still decoding…"
			return m, nil
		}
		record := session.DetailRecord
		path := fmt.Sprintf("kmaniac-%s-%d-%d.txt", record.Topic, record.Partition, record.Offset)
		if err := clipboard.Save(path, session.DetailResult.Text); err != nil {
			m.status = err.Error()
		} else {
			m.status = "Saved to " + path
		}
	}
	return m, nil
}

func (m *Model) handleCommandKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "esc":
		m.mode = modeNormal
		return m, nil
	case "enter":
		command := m.input
		m.mode = modeNormal
		m.input = ""
		return m.executeCommand(command)
	case "backspace":
		runes := []rune(m.input)
		if len(runes) > 0 {
			m.input = string(runes[:len(runes)-1])
		}
	default:
		if text := msg.Key().Text; text != "" {
			m.input += text
		}
	}
	return m, nil
}

func (m *Model) handlePickerKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	names := m.filteredContexts()
	switch msg.String() {
	case "esc":
		if m.pickerFilter != "" {
			m.pickerFilter = ""
			m.pickerCursor = 0
		} else {
			m.mode = modeNormal
		}
	case "backspace":
		runes := []rune(m.pickerFilter)
		if len(runes) > 0 {
			m.pickerFilter = string(runes[:len(runes)-1])
			m.pickerCursor = 0
		}
	case "up", "k":
		moveCursor(&m.pickerCursor, -1, len(names))
	case "down", "j":
		moveCursor(&m.pickerCursor, 1, len(names))
	case "enter":
		if len(names) > 0 && m.pickerCursor < len(names) {
			name := names[m.pickerCursor]
			m.mode = modeNormal
			return m, m.requestOpen(name)
		}
	default:
		if text := msg.Key().Text; text != "" {
			m.pickerFilter += text
			m.pickerCursor = 0
		}
	}
	return m, nil
}

func (m *Model) handleFormKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if msg.String() == "esc" {
		m.mode = modeNormal
		m.form = nil
		return m, nil
	}
	if msg.String() != "enter" {
		m.form.HandleKey(msg)
		return m, nil
	}
	session := m.manager.ByID(m.formSessionID)
	if session == nil {
		m.mode = modeNormal
		return m, nil
	}
	if m.form.kind == formCreateTopic {
		info, configs, err := m.form.createSpec()
		if err != nil {
			m.status = err.Error()
			return m, nil
		}
		m.mode = modeNormal
		m.form = nil
		session.Loading = true
		return m, createTopicCmd(session, info, configs)
	}
	if m.form.kind == formProduce {
		spec, err := m.form.produceSpec()
		if err != nil {
			m.status = err.Error()
			return m, nil
		}
		m.mode = modeNormal
		m.form = nil
		session.Loading = true
		session.Err = nil
		return m, produceCmd(session, spec.topic, spec.partition, spec.messages(), spec.interval)
	}
	partitions, changes, err := m.form.editSpec()
	if err != nil {
		m.status = err.Error()
		return m, nil
	}
	var details kafka.TopicDetails
	if session.Details != nil {
		details = *session.Details
	} else {
		m.status = "Topic details are not loaded"
		return m, nil
	}
	diff := editDiff(details, partitions, changes)
	if diff == "No changes" {
		m.mode = modeNormal
		m.form = nil
		m.status = diff
		return m, nil
	}
	m.pendingEdit = &pendingEdit{
		sessionID:  session.ID,
		details:    details,
		partitions: partitions,
		changes:    changes,
		diff:       diff,
	}
	m.mode = modeConfirmEdit
	m.form = nil
	return m, nil
}

func (m *Model) handleConfirmEditKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if msg.String() == "esc" || msg.String() == "n" {
		m.mode = modeNormal
		m.pendingEdit = nil
		return m, nil
	}
	if msg.String() == "y" && m.pendingEdit != nil {
		pending := m.pendingEdit
		m.mode = modeNormal
		m.pendingEdit = nil
		if session := m.manager.ByID(pending.sessionID); session != nil {
			session.Loading = true
			return m, updateTopicCmd(session, pending.details, pending.partitions, pending.changes)
		}
	}
	return m, nil
}

func (m *Model) handleDeleteKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "esc":
		m.mode = modeNormal
	case "enter":
		if m.input != m.deleteTopic {
			m.status = "Type the exact topic name to confirm deletion"
			return m, nil
		}
		m.mode = modeNormal
		if session := m.manager.ByID(m.deleteSessionID); session != nil {
			session.Loading = true
			return m, deleteTopicCmd(session, m.deleteTopic)
		}
	case "backspace":
		runes := []rune(m.input)
		if len(runes) > 0 {
			m.input = string(runes[:len(runes)-1])
		}
	default:
		if text := msg.Key().Text; text != "" {
			m.input += text
		}
	}
	return m, nil
}

func (m *Model) handleFilterKey(session *Session, msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	var target *string
	switch session.FilterTarget {
	case "messages":
		target = &session.MessageFilter
	case "acls":
		target = &session.ACLFilter
	default:
		target = &session.TopicFilter
	}
	switch msg.String() {
	case "esc":
		*target = ""
		session.Filtering = false
	case "enter":
		session.Filtering = false
	case "backspace":
		runes := []rune(*target)
		if len(runes) > 0 {
			*target = string(runes[:len(runes)-1])
		}
	default:
		if text := msg.Key().Text; text != "" {
			*target += text
		}
	}
	clampCursor(&session.TopicCursor, len(session.visibleTopics()))
	clampCursor(&session.MessageCursor, session.messageCount())
	clampCursor(&session.ACLCursor, len(session.visibleACLs()))
	return m, nil
}

func (m *Model) executeCommand(command string) (tea.Model, tea.Cmd) {
	fields := strings.Fields(command)
	if len(fields) == 0 {
		return m, nil
	}
	switch strings.ToLower(fields[0]) {
	case "q", "quit":
		m.manager.CloseAll()
		return m, tea.Quit
	case "ctx", "contexts":
		m.openPicker()
		return m, nil
	case "context":
		if len(fields) != 2 {
			m.status = "usage: :context <name>"
			return m, nil
		}
		return m, m.requestOpen(fields[1])
	case "new":
		m.openPicker()
		return m, nil
	case "close":
		m.manager.CloseActive()
		return m, nil
	case "refresh":
		if session := m.manager.Active(); session != nil {
			session.Loading = true
			return m, loadTopicsCmd(session)
		}
	case "schemas":
		if session := m.manager.Active(); session != nil {
			return m.openSchemas(session)
		}
	case "acls":
		if session := m.manager.Active(); session != nil {
			return m.openACLs(session)
		}
	case "help":
		m.mode = modeHelp
		return m, nil
	case "tail":
		if session := m.manager.Active(); session != nil && session.Screen == screenMessages {
			if session.Loading || session.LoadingMore {
				return m, nil
			}
			m.stopLive(session)
			session.Err = nil
			switch {
			case len(fields) == 1 || (len(fields) == 2 && fields[1] == "recent"):
				session.Loading = true
				return m, fetchMessagesCmd(session, fetchRecent, 0, nil, time.Time{})
			case len(fields) == 2 && fields[1] == "earliest":
				session.Loading = true
				return m, fetchMessagesCmd(session, fetchEarliest, 0, nil, time.Time{})
			case len(fields) == 2 && fields[1] == "latest":
				spec := consume.Spec{Topic: session.SelectedTopic, Kind: consume.StartLatest}
				session.Loading = true
				return m, startStreamCmd(session, spec)
			case len(fields) == 3 && fields[1] == "timestamp":
				ts, err := parseTimestampJump(fields[2])
				if err != nil {
					m.status = err.Error()
					return m, nil
				}
				session.Loading = true
				return m, fetchMessagesCmd(session, fetchFromTimestamp, 0, nil, ts)
			case len(fields) == 3 && fields[1] == "offset":
				offset, partition, err := parseOffsetJump(fields[2])
				if err != nil {
					m.status = err.Error()
					return m, nil
				}
				session.Loading = true
				return m, fetchMessagesCmd(session, fetchAtOffset, offset, partition, time.Time{})
			default:
				m.status = "usage: :tail [recent|latest|earliest|timestamp <unix_ms>|offset <N>]"
				return m, nil
			}
		}
	default:
		m.status = "Unknown command: " + fields[0]
	}
	return m, nil
}

func (m *Model) handleEscape() (tea.Model, tea.Cmd) {
	session := m.manager.Active()
	if session == nil {
		m.status = ""
		return m, nil
	}
	switch session.Screen {
	case screenMessages:
		if session.Stream != nil {
			session.Stream.Close()
			session.Stream = nil
		}
		session.Screen = screenTopics
	case screenTopicDetails, screenSchemas, screenACLs:
		session.Screen = screenTopics
	case screenSchemaDetails:
		session.Screen = screenSchemas
	default:
		session.TopicFilter = ""
		session.MessageFilter = ""
		session.Status = ""
	}
	return m, nil
}

func (m *Model) openMessages(session *Session, topic string) (tea.Model, tea.Cmd) {
	m.stopLive(session)
	session.SelectedTopic = topic
	session.Screen = screenMessages
	session.Messages = nil
	session.LoadedRanges = nil
	session.MessageCursor = 0
	session.MessageFilter = ""
	session.Loading = true
	session.LoadingMore = false
	session.Err = nil
	session.Status = ""
	return m, fetchMessagesCmd(session, fetchRecent, 0, nil, time.Time{})
}

func (m *Model) openSchemas(session *Session) (tea.Model, tea.Cmd) {
	if session.SR == nil {
		session.Err = fmt.Errorf("schema registry is not configured for %s", session.ContextName)
		return m, nil
	}
	session.Screen = screenSchemas
	session.Loading = true
	return m, loadSchemasCmd(session)
}

func (m *Model) openACLs(session *Session) (tea.Model, tea.Cmd) {
	session.Screen = screenACLs
	session.ACLCursor = 0
	session.ACLFilter = ""
	session.Loading = true
	session.Err = nil
	return m, loadACLsCmd(session)
}

func (m *Model) openProduceForm(session *Session, topic string) (tea.Model, tea.Cmd) {
	if topic == "" {
		m.status = "Select a topic first"
		return m, nil
	}
	m.form = newProduceForm(topic)
	m.formSessionID = session.ID
	m.mode = modeForm
	return m, nil
}

func (m *Model) requestDetail(session *Session, record decode.Record, format decode.Format) tea.Cmd {
	session.DetailRecord = &record
	session.DetailFormat = format
	session.DetailScroll = 0
	session.DetailLoading = true
	session.DetailResult = decode.Result{Format: format}
	return renderDetailCmd(session, record, format)
}

func (m *Model) openPicker() {
	m.mode = modePicker
	m.pickerCursor = 0
	m.pickerFilter = ""
}

func (m *Model) filteredContexts() []string {
	var result []string
	for _, name := range m.cfg.Names() {
		if fuzzyMatch(m.pickerFilter, name) {
			result = append(result, name)
		}
	}
	return result
}

func fuzzyMatch(query, candidate string) bool {
	queryRunes := []rune(strings.ToLower(strings.TrimSpace(query)))
	if len(queryRunes) == 0 {
		return true
	}
	index := 0
	for _, r := range strings.ToLower(candidate) {
		if index < len(queryRunes) && r == queryRunes[index] {
			index++
		}
	}
	return index == len(queryRunes)
}

func (m *Model) requestOpen(contextName string) tea.Cmd {
	id := m.nextSessionID
	m.nextSessionID++
	m.status = "Connecting to " + contextName + "…"
	return openSessionCmd(m.cfg, contextName, id)
}

func moveCursor(cursor *int, delta, length int) {
	if length == 0 {
		*cursor = 0
		return
	}
	*cursor = (*cursor + delta + length) % length
}

func clampCursor(cursor *int, length int) {
	if length == 0 {
		*cursor = 0
		return
	}
	if *cursor < 0 {
		*cursor = 0
	}
	if *cursor >= length {
		*cursor = length - 1
	}
}
