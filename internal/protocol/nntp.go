package protocol

import (
	"fmt"
	"strings"
)

// validStatuses maps status strings to their typed constant for validation.
var validStatuses = map[string]Status{
	string(StatusComplete): StatusComplete,
	string(StatusFailed):   StatusFailed,
}

// FormatArticle formats an Article into an RFC 2822-compliant NNTP article.
// Header values are sanitized to prevent injection. The body is not sanitized
// (it's markdown content that may legitimately contain newlines).
func FormatArticle(a Article) string {
	var b strings.Builder

	// Standard headers.
	writeHeader(&b, "From", a.From)
	writeHeader(&b, "Newsgroups", a.Newsgroups)
	writeHeader(&b, "Subject", a.Subject)
	writeHeader(&b, "Message-ID", a.MessageID)
	writeHeader(&b, "Date", a.Date)

	// Custom headers.
	writeHeader(&b, HeaderStage, string(a.Stage))
	writeHeader(&b, HeaderRun, a.RunID)
	writeHeader(&b, HeaderTicket, a.TicketID)
	writeHeader(&b, HeaderStatus, string(a.Status))
	if a.Parent != "" {
		writeHeader(&b, HeaderParent, a.Parent)
	}
	writeHeader(&b, HeaderRepo, a.Repo)

	// Blank line separates headers from body.
	b.WriteString("\r\n")
	b.WriteString(a.Body)

	return b.String()
}

// writeHeader writes a single sanitized header line.
func writeHeader(b *strings.Builder, name, value string) {
	b.WriteString(name)
	b.WriteString(": ")
	b.WriteString(sanitize(value))
	b.WriteString("\r\n")
}

// ParseArticle parses an RFC 2822-compliant NNTP article into an Article.
func ParseArticle(raw string) (Article, error) {
	// Split on blank line (CRLFCRLF) to separate headers from body.
	parts := strings.SplitN(raw, "\r\n\r\n", 2)
	if len(parts) != 2 {
		return Article{}, fmt.Errorf("parse article: missing header/body separator")
	}

	headerSection, body := parts[0], parts[1]
	headers := make(map[string]string)

	for _, line := range strings.Split(headerSection, "\r\n") {
		if line == "" {
			continue
		}
		name, value, ok := strings.Cut(line, ": ")
		if !ok {
			continue
		}
		headers[name] = value
	}

	// Validate required standard headers.
	for _, required := range []string{"From", "Newsgroups", "Subject", "Message-ID", "Date"} {
		if _, ok := headers[required]; !ok {
			return Article{}, fmt.Errorf("parse article: missing required header %q", required)
		}
	}

	// Validate required custom headers.
	for _, required := range []string{HeaderStage, HeaderRun, HeaderTicket, HeaderStatus, HeaderRepo} {
		if _, ok := headers[required]; !ok {
			return Article{}, fmt.Errorf("parse article: missing required header %q", required)
		}
	}

	// Validate Stage value.
	if _, ok := validStages[headers[HeaderStage]]; !ok {
		return Article{}, fmt.Errorf("parse article: unknown stage %q", headers[HeaderStage])
	}

	// Validate Status value.
	if _, ok := validStatuses[headers[HeaderStatus]]; !ok {
		return Article{}, fmt.Errorf("parse article: unknown status %q", headers[HeaderStatus])
	}

	return Article{
		From:       headers["From"],
		Newsgroups: headers["Newsgroups"],
		Subject:    headers["Subject"],
		MessageID:  headers["Message-ID"],
		Date:       headers["Date"],
		Stage:      validStages[headers[HeaderStage]],
		RunID:      headers[HeaderRun],
		TicketID:   headers[HeaderTicket],
		Status:     validStatuses[headers[HeaderStatus]],
		Parent:     headers[HeaderParent],
		Repo:       headers[HeaderRepo],
		Body:       body,
	}, nil
}
