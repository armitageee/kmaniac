package app

import (
	"strings"

	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
)

func renderPanel(title string, lines []string, width, height int, border lipgloss.Style) string {
	lines = splitLineSlice(lines)
	if width < 2 || height < 2 {
		return strings.Join(sliceLines(lines, 0, max(0, height), max(0, width)), "\n")
	}
	innerW := width - 2
	innerH := height - 2

	top := "╭" + strings.Repeat("─", innerW) + "╮"
	if title != "" && innerW >= 5 {
		title = truncate(title, innerW-4)
		gap := innerW - 3 - ansi.StringWidth(title)
		top = "╭─ " + title + " " + strings.Repeat("─", gap) + "╮"
	}

	var b strings.Builder
	b.Grow((width + 1) * height)
	b.WriteString(border.Render(top))
	blank := strings.Repeat(" ", innerW)
	for i := 0; i < innerH; i++ {
		b.WriteByte('\n')
		b.WriteString(border.Render("│"))
		if i < len(lines) {
			b.WriteString(padRight(truncate(lines[i], innerW), innerW))
		} else {
			b.WriteString(blank)
		}
		b.WriteString(border.Render("│"))
	}
	b.WriteByte('\n')
	b.WriteString(border.Render("╰" + strings.Repeat("─", innerW) + "╯"))
	return b.String()
}

func overlayCenter(base, modal string, width, height int) string {
	if width <= 0 || height <= 0 || modal == "" {
		return base
	}
	modalW := min(lipgloss.Width(modal), width)
	modalH := min(lipgloss.Height(modal), height)
	x := max(0, (width-modalW)/2)
	y := max(0, (height-modalH)/2)
	compositor := lipgloss.NewCompositor(
		lipgloss.NewLayer(base),
		lipgloss.NewLayer(modal).X(x).Y(y),
	)
	canvas := lipgloss.NewCanvas(width, height)
	canvas.Compose(compositor)
	return canvas.Render()
}

func splitLines(text string) []string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	text = strings.ReplaceAll(text, "\r", "\n")
	return strings.Split(text, "\n")
}

func splitLineSlice(lines []string) []string {
	if len(lines) == 0 {
		return nil
	}
	result := make([]string, 0, len(lines))
	for _, line := range lines {
		result = append(result, splitLines(line)...)
	}
	return result
}

func truncate(text string, width int) string {
	if width <= 0 {
		return ""
	}
	return ansi.Truncate(text, width, "…")
}

func padRight(text string, width int) string {
	gap := width - ansi.StringWidth(text)
	if gap <= 0 {
		return text
	}
	return text + strings.Repeat(" ", gap)
}

func selectedRow(text string, width int) string {
	if width <= 0 {
		return ""
	}
	return selectedStyle.Render(padRight(truncate(text, width), width))
}

func visibleWindow(cursor, total, visible int) (int, int) {
	if total <= 0 {
		return 0, 0
	}
	if visible < 1 {
		visible = 1
	}
	start := 0
	if cursor >= visible {
		start = cursor - visible + 1
	}
	if start+visible > total {
		start = max(0, total-visible)
	}
	return start, min(total, start+visible)
}

func sliceLines(lines []string, offset, height, width int) []string {
	if offset < 0 {
		offset = 0
	}
	if offset >= len(lines) {
		offset = max(0, len(lines)-1)
	}
	end := min(len(lines), offset+max(1, height))
	result := make([]string, 0, end-offset)
	for _, line := range lines[offset:end] {
		result = append(result, truncate(line, width))
	}
	return result
}

func limitLines(lines []string, height int) []string {
	if height <= 0 {
		return nil
	}
	if len(lines) <= height {
		return lines
	}
	return lines[:height]
}
