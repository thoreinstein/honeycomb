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
// Header values are sanitized to prevent injection. The body is canonicalized
// from LF to CRLF line endings for wire compliance. Returns an error if
// required fields are empty.
func FormatArticle(a Article) (string, error) {
	// Validate required fields before emitting.
	for _, check := range []struct {
		name, value string
	}{
		{"From", a.From},
		{"Newsgroups", a.Newsgroups},
		{"Subject", a.Subject},
		{"Message-ID", a.MessageID},
		{"Date", a.Date},
		{HeaderStage, string(a.Stage)},
		{HeaderRun, a.RunID},
		{HeaderTicket, a.TicketID},
		{HeaderStatus, string(a.Status)},
		{HeaderRepo, a.Repo},
	} {
		if strings.TrimSpace(check.value) == "" {
			return "", fmt.Errorf("format article: missing required field %q", check.name)
		}
	}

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

	// Canonicalize body to CRLF for wire compliance.
	// Normalize all line endings (CRLF, lone CR, lone LF) to LF first,
	// then convert all LF to CRLF.
	body := strings.ReplaceAll(a.Body, "\r\n", "\n")
	body = strings.ReplaceAll(body, "\r", "\n")
	body = strings.ReplaceAll(body, "\n", "\r\n")
	b.WriteString(body)

	return b.String(), nil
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
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		headers[name] = strings.TrimLeft(value, " ")
	}

	// Validate required standard headers (present and non-empty).
	for _, required := range []string{"From", "Newsgroups", "Subject", "Message-ID", "Date"} {
		if v, ok := headers[required]; !ok || strings.TrimSpace(v) == "" {
			return Article{}, fmt.Errorf("parse article: missing or empty required header %q", required)
		}
	}

	// Validate required custom headers (present and non-empty).
	for _, required := range []string{HeaderStage, HeaderRun, HeaderTicket, HeaderStatus, HeaderRepo} {
		if v, ok := headers[required]; !ok || strings.TrimSpace(v) == "" {
			return Article{}, fmt.Errorf("parse article: missing or empty required header %q", required)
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
		// Reverse CRLF canonicalization so callers get clean LF markdown.
		Body: strings.ReplaceAll(body, "\r\n", "\n"),
	}, nil
}
