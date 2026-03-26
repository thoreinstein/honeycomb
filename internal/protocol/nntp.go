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

	// Validate that stage and status are known values.
	if _, ok := validStages[string(a.Stage)]; !ok {
		return "", fmt.Errorf("format article: unknown stage %q", a.Stage)
	}
	if _, ok := validStatuses[string(a.Status)]; !ok {
		return "", fmt.Errorf("format article: unknown status %q", a.Status)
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

// canonicalHeaderName normalizes header names for case-insensitive matching.
// Uses strings.ToLower since all our header lookups use lowercase keys.
func canonicalHeaderName(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

// ParseArticle parses an RFC 2822-compliant NNTP article into an Article.
// Header names are matched case-insensitively per RFC 2822/5322.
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
		// Reject RFC 2822 header folding (continuation lines starting with WSP).
		if line[0] == ' ' || line[0] == '\t' {
			return Article{}, fmt.Errorf("parse article: header folding not supported")
		}
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		// Canonicalize header name for case-insensitive lookup (RFC 2822/5322).
		headers[canonicalHeaderName(name)] = strings.TrimLeft(value, " \t")
	}

	// Lowercase keys for all lookups (headers stored with canonicalHeaderName).
	lFrom := canonicalHeaderName("From")
	lNewsgroups := canonicalHeaderName("Newsgroups")
	lSubject := canonicalHeaderName("Subject")
	lMessageID := canonicalHeaderName("Message-ID")
	lDate := canonicalHeaderName("Date")
	lStage := canonicalHeaderName(HeaderStage)
	lRun := canonicalHeaderName(HeaderRun)
	lTicket := canonicalHeaderName(HeaderTicket)
	lStatus := canonicalHeaderName(HeaderStatus)
	lParent := canonicalHeaderName(HeaderParent)
	lRepo := canonicalHeaderName(HeaderRepo)

	// Validate required standard headers (present and non-empty).
	for _, required := range []string{lFrom, lNewsgroups, lSubject, lMessageID, lDate} {
		if v, ok := headers[required]; !ok || strings.TrimSpace(v) == "" {
			return Article{}, fmt.Errorf("parse article: missing or empty required header %q", required)
		}
	}

	// Validate required custom headers (present and non-empty).
	for _, required := range []string{lStage, lRun, lTicket, lStatus, lRepo} {
		if v, ok := headers[required]; !ok || strings.TrimSpace(v) == "" {
			return Article{}, fmt.Errorf("parse article: missing or empty required header %q", required)
		}
	}

	// Validate Stage value.
	if _, ok := validStages[headers[lStage]]; !ok {
		return Article{}, fmt.Errorf("parse article: unknown stage %q", headers[lStage])
	}

	// Validate Status value.
	if _, ok := validStatuses[headers[lStatus]]; !ok {
		return Article{}, fmt.Errorf("parse article: unknown status %q", headers[lStatus])
	}

	return Article{
		From:       headers[lFrom],
		Newsgroups: headers[lNewsgroups],
		Subject:    headers[lSubject],
		MessageID:  headers[lMessageID],
		Date:       headers[lDate],
		Stage:      validStages[headers[lStage]],
		RunID:      headers[lRun],
		TicketID:   headers[lTicket],
		Status:     validStatuses[headers[lStatus]],
		Parent:     headers[lParent],
		Repo:       headers[lRepo],
		// Reverse CRLF canonicalization so callers get clean LF markdown.
		Body: strings.ReplaceAll(body, "\r\n", "\n"),
	}, nil
}
