package protocol

import (
	"fmt"
	"strings"
)

// validStatuses maps status strings to their typed constant for validation.
var validStatuses = map[string]Status{
	string(StatusComplete):  StatusComplete,
	string(StatusFailed):    StatusFailed,
	string(StatusAssigned):  StatusAssigned,
	string(StatusSubmitted): StatusSubmitted,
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
	// Optional RFC 5322 threading headers — only emitted when set so
	// existing articles that don't opt in round-trip unchanged.
	if strings.TrimSpace(a.InReplyTo) != "" {
		writeHeader(&b, "In-Reply-To", a.InReplyTo)
	}
	if strings.TrimSpace(a.References) != "" {
		writeHeader(&b, "References", a.References)
	}

	// Custom headers.
	writeHeader(&b, HeaderStage, string(a.Stage))
	writeHeader(&b, HeaderRun, a.RunID)
	writeHeader(&b, HeaderTicket, a.TicketID)
	writeHeader(&b, HeaderStatus, string(a.Status))
	if strings.TrimSpace(a.Parent) != "" {
		writeHeader(&b, HeaderParent, a.Parent)
	}
	if strings.TrimSpace(a.Prompt) != "" {
		writeHeader(&b, HeaderPrompt, a.Prompt)
	}
	if strings.TrimSpace(a.ResultID) != "" {
		writeHeader(&b, HeaderResultID, a.ResultID)
	}
	if strings.TrimSpace(a.Runner) != "" {
		writeHeader(&b, HeaderRunner, a.Runner)
	}
	if strings.TrimSpace(a.Model) != "" {
		writeHeader(&b, HeaderModel, a.Model)
	}
	if strings.TrimSpace(a.Endpoint) != "" {
		writeHeader(&b, HeaderEndpoint, a.Endpoint)
	}
	if strings.TrimSpace(a.Branch) != "" {
		writeHeader(&b, HeaderBranch, a.Branch)
	}
	if strings.TrimSpace(a.Feedback) != "" {
		writeHeader(&b, HeaderFeedback, a.Feedback)
	}
	if len(a.Categories) > 0 {
		writeHeader(&b, HeaderGateCategories, strings.Join(a.Categories, ","))
	}
	if a.Verbose {
		writeHeader(&b, HeaderVerbose, "true")
	}
	if strings.TrimSpace(a.KnowledgeType) != "" {
		writeHeader(&b, HeaderKnowledgeType, a.KnowledgeType)
	}
	if strings.TrimSpace(a.ControlKind) != "" {
		writeHeader(&b, HeaderControlKind, a.ControlKind)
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
		headers[canonicalHeaderName(name)] = strings.TrimSpace(value)
	}

	// requiredHeader pairs display name (for errors) with canonical lookup key.
	type requiredHeader struct {
		display, key string
	}

	// Validate required standard headers (present and non-empty).
	for _, rh := range []requiredHeader{
		{"From", canonicalHeaderName("From")},
		{"Newsgroups", canonicalHeaderName("Newsgroups")},
		{"Subject", canonicalHeaderName("Subject")},
		{"Message-ID", canonicalHeaderName("Message-ID")},
		{"Date", canonicalHeaderName("Date")},
	} {
		if v, ok := headers[rh.key]; !ok || strings.TrimSpace(v) == "" {
			return Article{}, fmt.Errorf("parse article: missing or empty required header %q", rh.display)
		}
	}

	// Validate required custom headers (present and non-empty).
	for _, rh := range []requiredHeader{
		{HeaderStage, canonicalHeaderName(HeaderStage)},
		{HeaderRun, canonicalHeaderName(HeaderRun)},
		{HeaderTicket, canonicalHeaderName(HeaderTicket)},
		{HeaderStatus, canonicalHeaderName(HeaderStatus)},
		{HeaderRepo, canonicalHeaderName(HeaderRepo)},
	} {
		if v, ok := headers[rh.key]; !ok || strings.TrimSpace(v) == "" {
			return Article{}, fmt.Errorf("parse article: missing or empty required header %q", rh.display)
		}
	}

	// Shorthand for canonical lookups.
	h := func(name string) string { return headers[canonicalHeaderName(name)] }

	// Validate Stage value.
	if _, ok := validStages[h(HeaderStage)]; !ok {
		return Article{}, fmt.Errorf("parse article: unknown stage %q", h(HeaderStage))
	}

	// Validate Status value.
	if _, ok := validStatuses[h(HeaderStatus)]; !ok {
		return Article{}, fmt.Errorf("parse article: unknown status %q", h(HeaderStatus))
	}

	var categories []string
	if catStr := h(HeaderGateCategories); strings.TrimSpace(catStr) != "" {
		for _, c := range strings.Split(catStr, ",") {
			if trimmed := strings.TrimSpace(c); trimmed != "" {
				// Lowercase to match ParseCategoriesFromBody's canonical
				// form. Routing match (gate_category:) is case-sensitive,
				// so any producer that emits mixed-case category tokens
				// in the header would silently miss routing rules
				// written in the prompt's lowercase vocabulary.
				categories = append(categories, strings.ToLower(trimmed))
			}
		}
	}

	return Article{
		From:          h("From"),
		Newsgroups:    h("Newsgroups"),
		Subject:       h("Subject"),
		MessageID:     h("Message-ID"),
		Date:          h("Date"),
		InReplyTo:     h("In-Reply-To"),
		References:    h("References"),
		Stage:         validStages[h(HeaderStage)],
		RunID:         h(HeaderRun),
		TicketID:      h(HeaderTicket),
		Status:        validStatuses[h(HeaderStatus)],
		Parent:        h(HeaderParent),
		Repo:          h(HeaderRepo),
		Categories:    categories,
		Prompt:        h(HeaderPrompt),
		ResultID:      h(HeaderResultID),
		Runner:        h(HeaderRunner),
		Model:         h(HeaderModel),
		Endpoint:      h(HeaderEndpoint),
		Branch:        h(HeaderBranch),
		Feedback:      h(HeaderFeedback),
		Verbose:       h(HeaderVerbose) == "true",
		KnowledgeType: h(HeaderKnowledgeType),
		ControlKind:   h(HeaderControlKind),
		// Reverse CRLF canonicalization so callers get clean LF markdown.
		Body: strings.ReplaceAll(body, "\r\n", "\n"),
	}, nil
}
