package app

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
)

const (
	headerHeight  = 3
	footerHeight  = 4
	defaultWidth  = 120
	defaultHeight = 40
)

var (
	accentStyle       = lipgloss.NewStyle().Foreground(lipgloss.Color("141")).Bold(true)
	mutedStyle        = lipgloss.NewStyle().Foreground(lipgloss.Color("245"))
	selectedStyle     = lipgloss.NewStyle().Foreground(lipgloss.Color("230")).Background(lipgloss.Color("60"))
	errorStyle        = lipgloss.NewStyle().Foreground(lipgloss.Color("203"))
	okStyle           = lipgloss.NewStyle().Foreground(lipgloss.Color("114"))
	headerStyle       = lipgloss.NewStyle().Foreground(lipgloss.Color("153")).Bold(true)
	borderStyle       = lipgloss.NewStyle().Foreground(lipgloss.Color("60"))
	activeBorderStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("141"))
	activeTabStyle    = lipgloss.NewStyle().Foreground(lipgloss.Color("230")).Background(lipgloss.Color("60")).Bold(true)
	inactiveTabStyle  = lipgloss.NewStyle().Foreground(lipgloss.Color("245"))
	caretStyle        = lipgloss.NewStyle().Foreground(lipgloss.Color("141")).Bold(true)
)

// withCaret marks the text cursor position in editable one-line inputs;
// form fields only edit at the end, so the caret always sits after the text.
func withCaret(text string) string {
	return text + caretStyle.Render("█")
}

func (m *Model) View() tea.View {
	width := m.width
	if width <= 0 {
		width = defaultWidth
	}
	height := m.height
	if height <= 0 {
		height = defaultHeight
	}
	width = max(4, width)
	height = max(headerHeight+footerHeight+2, height)

	base := m.renderHeader(width) + "\n" + m.renderBody(width, height-headerHeight-footerHeight) + "\n" + m.renderFooter(width)
	content := base
	if modal := m.renderModal(width, height); modal != "" {
		content = overlayCenter(base, modal, width, height)
	}
	view := tea.NewView(content)
	view.AltScreen = true
	view.WindowTitle = "kmaniac"
	return view
}

func (m *Model) renderHeader(width int) string {
	innerW := max(0, width-2)
	var tabs []string
	for i, session := range m.manager.List() {
		label := fmt.Sprintf(" %d:%s ", session.ID, session.ContextName)
		if session.Stream != nil {
			label = fmt.Sprintf(" %d:%s ● ", session.ID, session.ContextName)
		}
		if i == m.manager.ActiveIndex() {
			tabs = append(tabs, activeTabStyle.Render(label))
		} else {
			tabs = append(tabs, inactiveTabStyle.Render(label))
		}
	}
	if len(tabs) == 0 {
		tabs = append(tabs, inactiveTabStyle.Render(" no active session "))
	}
	left := accentStyle.Render(" kmaniac ") + " " + strings.Join(tabs, " ")
	right := mutedStyle.Render("ctrl+n new · [/] switch · ? help")
	if ansi.StringWidth(left)+ansi.StringWidth(right)+3 > innerW {
		right = ""
	}
	gap := max(1, innerW-ansi.StringWidth(left)-ansi.StringWidth(right))
	line := left + strings.Repeat(" ", gap) + right
	return renderPanel("", []string{line}, width, headerHeight, borderStyle)
}

func (m *Model) renderBody(width, height int) string {
	if height < 2 {
		return ""
	}
	if m.mode == modeDetail {
		return m.renderMessageDetail(width, height)
	}
	session := m.manager.Active()
	if session == nil {
		return m.renderWelcome(width, height)
	}
	switch session.Screen {
	case screenTopics:
		return m.renderTopics(session, width, height)
	case screenMessages:
		return m.renderMessages(session, width, height)
	case screenTopicDetails:
		return m.renderTopicDetails(session, width, height)
	case screenSchemas:
		return m.renderSchemas(session, width, height)
	case screenSchemaDetails:
		return m.renderSchemaDetails(session, width, height)
	case screenACLs:
		return m.renderACLs(session, width, height)
	default:
		return renderPanel("", nil, width, height, borderStyle)
	}
}

func (m *Model) renderFooter(width int) string {
	var statusLine, hint string
	if m.mode == modeCommand {
		statusLine = accentStyle.Render(":") + withCaret(m.input)
		hint = "enter run · esc cancel · :context <name> · :ctx · :tail [recent|latest|earliest|offset N|timestamp ms]"
	} else {
		hint = m.footerHints()
		status := m.status
		if session := m.manager.Active(); session != nil {
			if session.Err != nil {
				status = errorStyle.Render(session.Err.Error())
			} else if session.Status != "" {
				status = okStyle.Render(session.Status)
			} else if session.Loading {
				status = mutedStyle.Render("loading…")
			}
		}
		if status == "" {
			status = mutedStyle.Render("ready")
		}
		statusLine = status
	}
	return renderPanel("", []string{statusLine, mutedStyle.Render(hint)}, width, footerHeight, borderStyle)
}

func (m *Model) footerHints() string {
	if m.mode == modeDetail {
		return "f format · y formatted · Y raw value · x raw key · w save · j/k scroll · esc close"
	}
	session := m.manager.Active()
	if session == nil {
		return "ctrl+n open context · : commands · ? help · q quit"
	}
	switch session.Screen {
	case screenTopics:
		return "enter messages · n new · e edit · d delete · i info · s schemas · a ACLs · p produce · / filter · r refresh"
	case screenMessages:
		if session.Live() {
			return "space stop live · g newest · enter detail · y copy · p produce · / filter · esc back"
		}
		return "space/l live · PgDn/PgUp ±500 · o offset · t time · b first · g newest · p produce · enter · / filter · esc"
	case screenTopicDetails:
		return "j/k scroll · e edit · enter messages · esc back"
	case screenSchemas:
		return "enter schema · r refresh · esc back"
	case screenSchemaDetails:
		return "j/k scroll · esc back"
	case screenACLs:
		return "j/k navigate · / filter · r reload · esc back"
	default:
		return "esc back · ctrl+n tab · ctrl+w close · [/] switch · q quit"
	}
}

func (m *Model) renderWelcome(width, height int) string {
	innerH := max(0, height-2)
	hints := []string{
		"Contexts: " + strings.Join(m.cfg.Names(), ", "),
		"Нажми ctrl+n или :context <name>, чтобы открыть вкладку.",
		"Нажми ? для справки.",
	}
	var lines []string
	if innerH > len(hints)+1 {
		lines = append(lines, accentStyle.Render("kmaniac"))
		lines = append(lines, make([]string, innerH-len(hints)-1)...)
	} else {
		lines = make([]string, max(0, innerH-len(hints)))
	}
	lines = append(lines, hints...)
	return renderPanel("welcome", limitLines(lines, innerH), width, height, borderStyle)
}

func (m *Model) renderTopics(session *Session, width, height int) string {
	innerW := max(0, width-2)
	innerH := max(0, height-2)
	topics := session.visibleTopics()
	title := fmt.Sprintf("Topics · %s (%d/%d)", session.ContextName, len(topics), len(session.Topics))
	var lines []string
	if session.Filtering || session.TopicFilter != "" {
		lines = append(lines, mutedStyle.Render("filter: ")+session.TopicFilter)
	}
	topicW := max(10, innerW-22)
	lines = append(lines, headerStyle.Render(fmt.Sprintf("%-*s  %10s  %8s", topicW, "NAME", "PARTITIONS", "REPLICAS")))
	start, end := visibleWindow(session.TopicCursor, len(topics), max(1, innerH-len(lines)))
	if len(topics) == 0 {
		lines = append(lines, mutedStyle.Render("No topics match"))
	}
	for i := start; i < end; i++ {
		topic := topics[i]
		row := fmt.Sprintf("%-*s  %10d  %8d", topicW, truncate(topic.Name, topicW), topic.Partitions, topic.ReplicationFactor)
		if i == session.TopicCursor {
			row = selectedRow(row, innerW)
		}
		lines = append(lines, row)
	}
	return renderPanel(title, lines, width, height, borderStyle)
}

func (m *Model) renderMessages(session *Session, width, height int) string {
	innerW := max(0, width-2)
	innerH := max(0, height-2)
	state := "history"
	if session.Live() {
		state = "live"
	} else if session.LoadingMore {
		state = "loading…"
	}
	title := fmt.Sprintf("Messages · %s · %s · %s (%d)", session.SelectedTopic, session.ContextName, state, session.messageCount())
	var lines []string
	if session.Filtering || session.MessageFilter != "" {
		lines = append(lines, mutedStyle.Render("filter: ")+session.MessageFilter)
	}
	keyWidth := max(10, (innerW-29)/4)
	valueWidth := max(10, innerW-29-keyWidth)
	lines = append(lines, headerStyle.Render(fmt.Sprintf("%-8s  %3s  %10s  %-*s  %s", "TIME", "PRT", "OFFSET", keyWidth, "KEY", "VALUE")))
	messages := session.messageCount()
	reserveHint := !session.Live() && session.MessageFilter == "" && messages > 0 && session.MessageCursor >= messages-1
	visibleRows := innerH - len(lines)
	if reserveHint {
		visibleRows--
	}
	start, end := visibleWindow(session.MessageCursor, messages, max(1, visibleRows))
	if messages == 0 {
		if session.Live() {
			lines = append(lines, mutedStyle.Render("Waiting for new messages…"))
		} else {
			lines = append(lines, mutedStyle.Render("No messages in this window"))
		}
	}
	for i := start; i < end; i++ {
		record, ok := session.messageAt(i)
		if !ok {
			continue
		}
		key := truncate(previewBytes(record.Key), keyWidth)
		value := truncate(previewBytes(record.Value), valueWidth)
		row := fmt.Sprintf("%-8s  %3d  %10d  %-*s  %s", record.Timestamp.Format("15:04:05"), record.Partition, record.Offset, keyWidth, key, value)
		if i == session.MessageCursor {
			row = selectedRow(row, innerW)
		}
		lines = append(lines, row)
	}
	if reserveHint {
		lines = append(lines, mutedStyle.Render("── oldest loaded · PgDn / j to load 500 older ──"))
	}
	return renderPanel(title, lines, width, height, borderStyle)
}

func (m *Model) renderTopicDetails(session *Session, width, height int) string {
	innerW := max(0, width-2)
	innerH := max(0, height-2)
	if session.Details == nil {
		return renderPanel("Topic", []string{mutedStyle.Render("No topic details")}, width, height, borderStyle)
	}
	details := session.Details
	nameW := min(36, max(16, innerW/3))
	lines := []string{
		fmt.Sprintf("Partitions: %d · Replication factor: %d", details.Partitions, details.ReplicationFactor),
		"",
		headerStyle.Render("Configurations"),
	}
	for _, config := range details.Configs {
		flags := ""
		if config.Default {
			flags += " default"
		}
		if config.ReadOnly {
			flags += " read-only"
		}
		if config.Sensitive {
			flags += " sensitive"
		}
		lines = append(lines, fmt.Sprintf("%-*s  %s%s", nameW, truncate(config.Name, nameW), config.Value, mutedStyle.Render(flags)))
	}
	visible := max(1, innerH)
	start := min(max(0, session.DetailScroll), max(0, len(lines)-visible))
	end := min(len(lines), start+visible)
	return renderPanel("Topic · "+details.Name, lines[start:end], width, height, borderStyle)
}

func (m *Model) renderSchemas(session *Session, width, height int) string {
	innerW := max(0, width-2)
	innerH := max(0, height-2)
	var lines []string
	start, end := visibleWindow(session.SchemaCursor, len(session.Schemas), max(1, innerH))
	if len(session.Schemas) == 0 {
		lines = append(lines, mutedStyle.Render("No subjects"))
	}
	for i := start; i < end; i++ {
		row := session.Schemas[i]
		if i == session.SchemaCursor {
			row = selectedRow(row, innerW)
		}
		lines = append(lines, row)
	}
	return renderPanel("Schema Registry · "+session.ContextName, lines, width, height, borderStyle)
}

func (m *Model) renderSchemaDetails(session *Session, width, height int) string {
	innerW := max(0, width-2)
	innerH := max(0, height-2)
	if session.SchemaDetail == nil {
		return renderPanel("Schema", []string{mutedStyle.Render("No schema")}, width, height, borderStyle)
	}
	schema := session.SchemaDetail
	title := fmt.Sprintf("%s · v%d · id %d · %s", schema.Subject, schema.Version, schema.ID, schema.SchemaType)
	lines := splitLines(schema.Schema.Schema)
	return renderPanel(title, sliceLines(lines, session.DetailScroll, max(1, innerH), innerW), width, height, borderStyle)
}

func (m *Model) renderACLs(session *Session, width, height int) string {
	innerW := max(0, width-2)
	innerH := max(0, height-2)
	acls := session.visibleACLs()
	title := fmt.Sprintf("ACLs · %s (%d/%d)", session.ContextName, len(acls), len(session.ACLs))
	var lines []string
	if session.Filtering || session.ACLFilter != "" {
		lines = append(lines, mutedStyle.Render("filter: ")+session.ACLFilter)
	}
	principalW := max(14, innerW/4)
	nameW := max(14, innerW/4)
	hostW := max(8, min(18, innerW/6))
	const (
		permW    = 5
		opW      = 16
		typeW    = 11
		patternW = 8
	)
	lines = append(lines, headerStyle.Render(fmt.Sprintf("%-*s %-*s %-*s %-*s %-*s %-*s %s",
		principalW, "PRINCIPAL", permW, "PERM", opW, "OPERATION", hostW, "HOST", typeW, "TYPE", patternW, "PATTERN", "NAME")))
	start, end := visibleWindow(session.ACLCursor, len(acls), max(1, innerH-len(lines)))
	if len(acls) == 0 {
		if session.Loading {
			lines = append(lines, mutedStyle.Render("Loading ACLs…"))
		} else {
			lines = append(lines, mutedStyle.Render("No ACLs match"))
		}
	}
	for i := start; i < end; i++ {
		acl := acls[i]
		row := fmt.Sprintf("%-*s %-*s %-*s %-*s %-*s %-*s %s",
			principalW, truncate(acl.Principal, principalW),
			permW, truncate(acl.Permission, permW),
			opW, truncate(acl.Operation, opW),
			hostW, truncate(acl.Host, hostW),
			typeW, truncate(acl.ResourceType, typeW),
			patternW, truncate(acl.PatternType, patternW),
			truncate(acl.ResourceName, nameW))
		if i == session.ACLCursor {
			row = selectedRow(row, innerW)
		}
		lines = append(lines, row)
	}
	return renderPanel(title, lines, width, height, borderStyle)
}

func (m *Model) renderMessageDetail(width, height int) string {
	innerW := max(0, width-2)
	innerH := max(0, height-2)
	session := m.manager.Active()
	if session == nil || session.DetailRecord == nil {
		return renderPanel("Message", []string{"No message selected"}, width, height, borderStyle)
	}
	record := session.DetailRecord
	result := session.DetailResult
	title := fmt.Sprintf("Message · %s[%d] @ %d", record.Topic, record.Partition, record.Offset)
	formatLabel := string(session.DetailFormat)
	langLabel := result.Language
	if session.DetailLoading {
		langLabel = "decoding…"
	}
	lines := []string{
		mutedStyle.Render(record.Timestamp.Format("2006-01-02 15:04:05.000")) +
			" · format: " + formatLabel + " · language: " + langLabel,
	}
	if len(record.Key) > 0 {
		lines = append(lines, mutedStyle.Render("key: ")+truncate(sanitizeTerminal(previewBytes(record.Key)), max(0, innerW-5)))
	}
	if len(record.Headers) > 0 {
		for key, value := range record.Headers {
			lines = append(lines, mutedStyle.Render("header ")+sanitizeTerminal(key)+": "+truncate(sanitizeTerminal(string(value)), max(0, innerW-8-len(key))))
		}
	}
	if result.Err != nil {
		lines = append(lines, errorStyle.Render(sanitizeTerminal("Decode error: "+result.Err.Error())))
	}
	lines = append(lines, borderStyle.Render(strings.Repeat("─", innerW)))
	if session.DetailLoading {
		lines = append(lines, mutedStyle.Render("Decoding message…"))
	} else {
		for _, line := range splitLines(result.Text) {
			lines = append(lines, sanitizeTerminal(line))
		}
	}
	return renderPanel(title, sliceLines(lines, session.DetailScroll, max(1, innerH), innerW), width, height, borderStyle)
}

func (m *Model) renderModal(width, height int) string {
	switch m.mode {
	case modePicker:
		return m.renderPicker(width, height)
	case modeForm:
		return m.renderForm(width, height)
	case modeConfirmEdit:
		return m.renderConfirmEdit(width, height)
	case modeDelete:
		return m.renderDelete(width, height)
	case modePrompt:
		return m.renderPrompt(width, height)
	case modeHelp:
		return m.renderHelp(width, height)
	default:
		return ""
	}
}

func (m *Model) renderPicker(width, height int) string {
	names := m.filteredContexts()
	modalW := max(4, min(64, width-2))
	modalInnerW := modalW - 2
	maxRows := max(1, height-8)
	start, end := visibleWindow(m.pickerCursor, len(names), maxRows)
	lines := []string{mutedStyle.Render("filter: ") + withCaret(m.pickerFilter), ""}
	for i := start; i < end; i++ {
		if i == m.pickerCursor {
			lines = append(lines, selectedRow("> "+names[i], modalInnerW))
		} else {
			lines = append(lines, "  "+names[i])
		}
	}
	if len(names) == 0 {
		lines = append(lines, mutedStyle.Render("No matching contexts"))
	}
	lines = append(lines, "", mutedStyle.Render("type to filter · enter open · esc clear/close"))
	return renderPanel("Open context in a new tab", lines, modalW, min(height, len(lines)+2), activeBorderStyle)
}

func (m *Model) renderForm(width, height int) string {
	if m.form == nil {
		return ""
	}
	title := "Create topic"
	switch m.form.kind {
	case formEditTopic:
		title = "Edit topic"
	case formProduce:
		title = "Produce messages"
	}
	modalW := max(4, min(80, width-2))
	var lines []string
	for i, field := range m.form.fields {
		prefix := "  "
		value := field.value
		if i == m.form.cursor {
			prefix = "> "
			value = withCaret(value)
		}
		lines = append(lines, prefix+field.label+": "+value)
	}
	lines = append(lines, "", mutedStyle.Render("tab next · enter submit · esc cancel"))
	lines = limitLines(lines, max(1, height-2))
	return renderPanel(title, lines, modalW, min(height, len(lines)+2), activeBorderStyle)
}

func (m *Model) renderConfirmEdit(width, height int) string {
	if m.pendingEdit == nil {
		return ""
	}
	modalW := max(4, min(80, width-2))
	lines := splitLines(m.pendingEdit.diff)
	lines = append(lines, "", mutedStyle.Render("y apply · n/esc cancel"))
	lines = limitLines(lines, max(1, height-2))
	return renderPanel("Apply topic changes?", lines, modalW, min(height, len(lines)+2), activeBorderStyle)
}

func (m *Model) renderDelete(width, height int) string {
	modalW := max(4, min(64, width-2))
	lines := []string{
		errorStyle.Render("Delete topic ") + m.deleteTopic + "?",
		"",
		"Type the exact name:",
		withCaret("> " + m.input),
		"",
		mutedStyle.Render("enter confirm · esc cancel"),
	}
	lines = limitLines(lines, max(1, height-2))
	return renderPanel("Confirm deletion", lines, modalW, min(height, len(lines)+2), activeBorderStyle)
}

func (m *Model) renderPrompt(width, height int) string {
	modalW := max(4, min(72, width-2))
	title := "Jump to offset"
	label := "Offset or <partition>:<offset> (500 around it):"
	if m.prompt == promptTimestamp {
		title = "Jump to timestamp"
		label = "Unix ms/seconds, RFC3339 or 2006-01-02 15:04:05:"
	}
	lines := []string{
		mutedStyle.Render(label),
		withCaret("> " + m.input),
		"",
		mutedStyle.Render("enter jump · esc cancel"),
	}
	return renderPanel(title, lines, modalW, min(height, len(lines)+2), activeBorderStyle)
}

func (m *Model) renderHelp(width, height int) string {
	modalW := max(4, min(88, width-2))
	lines := limitLines(splitLines(helpText), max(1, height-2))
	return renderPanel("Help — keybindings", lines, modalW, min(height, len(lines)+2), activeBorderStyle)
}

const helpText = `Global
  :                 command mode (:context, :ctx, :new, :close, :refresh, :schemas, :acls, :tail, :q)
                    :tail [recent|latest|earliest|timestamp <unix_ms>|offset <N>]
  ctrl+n            open context in a new tab
  ctrl+w            close active tab
  ctrl+← / ctrl+→   switch tabs ([ and ] also work)
  ?                 help
  q                 quit

Topics
  j/k, ↑/↓          navigate
  enter             browse messages (history, live off)
  /                 filter topics
  n                 create topic
  e                 edit partitions/config with diff
  d                 delete topic with exact-name confirmation
  i                 topic details and effective configs (j/k scroll)
  s                 Schema Registry subjects
  a                 cluster ACLs (read-only, j/k navigate, / filter)
  p                 produce test messages into the topic
  r                 refresh

Produce (form)
  count             1..10000 messages
  partition         empty = auto by key hash, or a partition number
  key/value         templates; {{i}} = number from 1, {{ts}} = unix ms, {{uuid}} = random hex
  headers           k=v pairs, comma separated
  interval ms       pause between messages (0 = send as fast as possible)

Messages (newest at top; opens in history mode with last 500)
  space / l         toggle live tail (resumes after loaded window)
  PgDn / ctrl+d     load 500 older messages (or scroll in live/filter)
  PgUp / ctrl+u     load 500 newer messages at top / scroll up
  j at bottom       load 500 older messages
  o                 jump to offset (<N> or <partition>:<N>)
  t                 jump to timestamp (Unix ms/s, RFC3339, local)
  b / g             newest 500 / earliest 500 (r reloads newest 500)
  G                 bottom of loaded messages
  /                 filter loaded key/value
  p                 produce test messages into this topic
  enter / d         message detail
  y                 copy raw value

Message detail
  f                 cycle auto/raw/json/yaml/xml/base64/hex/schema
  y / Y / x         copy formatted value / raw value / raw key
  w                 save rendered value to a 0600 file
  j/k, PgUp/PgDn    scroll

ACLs
  read-only list of cluster ACLs; brokers without an authorizer
  answer with an error that is shown as-is`

func previewBytes(payload []byte) string {
	if json.Valid(payload) {
		var compact bytes.Buffer
		if err := json.Compact(&compact, payload); err == nil {
			return sanitizeTerminal(compact.String())
		}
	}
	if utf8.Valid(payload) {
		return sanitizeTerminal(decodePreviewString(string(payload)))
	}
	return base64.StdEncoding.EncodeToString(payload)
}

func decodePreviewString(text string) string {
	return strings.Join(strings.Fields(text), " ")
}

func sanitizeTerminal(text string) string {
	if !utf8.ValidString(text) {
		text = strings.ToValidUTF8(text, "�")
	}
	if !strings.ContainsFunc(text, func(r rune) bool {
		return (r < 0x20 && r != '\n') || (r >= 0x7f && r < 0xa0)
	}) {
		return text
	}
	var b strings.Builder
	b.Grow(len(text))
	for _, r := range text {
		if (r < 0x20 && r != '\n') || (r >= 0x7f && r < 0xa0) {
			fmt.Fprintf(&b, "\\x%02x", r)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}
