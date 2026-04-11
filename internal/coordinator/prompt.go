package coordinator

import (
	"bytes"
	"embed"
	"fmt"
	"os"
	"text/template"

	"github.com/theappiary/honeycomb/internal/protocol"
)

//go:embed prompts/system.prompt
var defaultPromptFS embed.FS

//go:embed prompts/chat.prompt
var chatPromptFS embed.FS

// PromptData holds the values rendered into the coordinator prompt template.
type PromptData struct {
	TaskID      string
	TicketID    string
	FailedStage protocol.Stage
	ExitCode    int
	Stages      []protocol.Stage
	RetryCount  int
}

// DefaultPromptTemplate returns the embedded default system prompt template text.
// Panics if the embedded file is missing (build-time invariant).
func DefaultPromptTemplate() string {
	data, err := defaultPromptFS.ReadFile("prompts/system.prompt")
	if err != nil {
		panic(fmt.Sprintf("coordinator: read embedded prompt: %v", err))
	}
	return string(data)
}

// LoadPrompt returns the prompt template text from path. If path is empty,
// the embedded default template is returned.
func LoadPrompt(path string) (string, error) {
	if path == "" {
		return DefaultPromptTemplate(), nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("load prompt %s: %w", path, err)
	}
	return string(data), nil
}

// RenderPrompt parses tmplText as a Go text/template and executes it with data.
func RenderPrompt(tmplText string, data PromptData) (string, error) {
	tmpl, err := template.New("prompt").Option("missingkey=error").Parse(tmplText)
	if err != nil {
		return "", fmt.Errorf("parse prompt template: %w", err)
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("render prompt: %w", err)
	}
	return buf.String(), nil
}

// DefaultChatPromptTemplate returns the embedded default chat system prompt.
func DefaultChatPromptTemplate() string {
	data, err := chatPromptFS.ReadFile("prompts/chat.prompt")
	if err != nil {
		panic(fmt.Sprintf("coordinator: read embedded chat prompt: %v", err))
	}
	return string(data)
}

// LoadChatPrompt returns the chat prompt text from path. If path is empty,
// the embedded default is returned.
func LoadChatPrompt(path string) (string, error) {
	if path == "" {
		return DefaultChatPromptTemplate(), nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("load chat prompt %s: %w", path, err)
	}
	return string(data), nil
}
